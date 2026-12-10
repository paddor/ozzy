//! Bounded cache of sealed-segment read indexes for cold reads.

use super::{ActiveReadIndex, ReadRange, Source};
use crate::IndexSource;
use ozzy_proto::{Offset, PartitionIncarnation};
use std::{collections::VecDeque, rc::Rc};

/// Remembered spans; each is a few words.
const SPANS: usize = 64;

/// Sealed read indexes within a byte and slot budget. An index above its
/// share of the budget leaves a window instead: its runs of one partition
/// from a read's start. A sequential history read then loads the index once
/// per window rather than once per read.
#[derive(Debug)]
pub(super) struct Cache {
    hot: VecDeque<Cached>,
    spans: VecDeque<Span>,
    bytes: usize,
    budget: usize,
    slots: usize,
}

#[derive(Debug)]
struct Cached {
    index: Rc<ActiveReadIndex>,
    /// Holds only some runs of one partition. It serves record reads that
    /// start inside it, never lookups of whole operations.
    window: bool,
}

/// The records of `partition` in `source` lie at `first..end`, as a loaded
/// index showed. Empty when the source holds none of them.
#[derive(Debug, Clone, Copy)]
struct Span {
    source: IndexSource,
    partition: PartitionIncarnation,
    first: Offset,
    end: Offset,
}

impl Cache {
    pub(super) fn new(budget: usize, slots: usize) -> Self {
        Self {
            hot: VecDeque::new(),
            spans: VecDeque::new(),
            bytes: 0,
            budget,
            slots,
        }
    }

    pub(super) fn remember(&mut self, index: Rc<ActiveReadIndex>) {
        if self.find(index.source()).is_none() {
            self.admit(Cached {
                index,
                window: false,
            });
        }
    }

    /// Keep the window of `index` that `range` starts in, unless the whole
    /// index is kept.
    pub(super) fn remember_window(&mut self, index: &ActiveReadIndex, range: ReadRange) {
        if self.slots == 0 || self.find(index.source()).is_some() {
            return;
        }
        if let Some(window) = index.window(range.partition, range.start, self.budget / self.slots) {
            self.admit(Cached {
                index: Rc::new(window),
                window: true,
            });
        }
    }

    fn admit(&mut self, cached: Cached) {
        let bytes = cached.index.retained_bytes();
        if bytes > self.budget || self.slots == 0 {
            return;
        }
        while (self.hot.len() >= self.slots || bytes > self.budget - self.bytes)
            && let Some(oldest) = self.hot.pop_front()
        {
            self.bytes -= oldest.index.retained_bytes();
        }
        self.bytes += bytes;
        self.hot.push_back(cached);
    }

    /// The whole index of `source`.
    pub(super) fn find(&self, source: IndexSource) -> Option<Rc<ActiveReadIndex>> {
        self.hot
            .iter()
            .find(|cached| !cached.window && cached.index.source() == source)
            .map(|cached| cached.index.clone())
    }

    /// A kept index, whole or window, with the record at `offset`.
    pub(super) fn holding(
        &self,
        partition: PartitionIncarnation,
        offset: Offset,
    ) -> Option<Rc<ActiveReadIndex>> {
        self.hot
            .iter()
            .find(|cached| cached.index.entry(partition, offset).is_ok())
            .map(|cached| cached.index.clone())
    }

    pub(super) fn covering(
        &self,
        sources: &[Source],
        range: ReadRange,
    ) -> Option<(Source, Rc<ActiveReadIndex>)> {
        self.hot.iter().rev().find_map(|cached| {
            if !range.starts_in(&cached.index) {
                return None;
            }
            sources
                .iter()
                .find(|source| {
                    source.index == cached.index.source()
                        && source.index.first_op_number <= range.through
                })
                .map(|source| (*source, cached.index.clone()))
        })
    }

    /// Note where `index` holds the records of `partition`, so a later read
    /// that starts elsewhere skips loading it.
    pub(super) fn note_span(&mut self, index: &ActiveReadIndex, partition: PartitionIncarnation) {
        let source = index.source();
        if self
            .spans
            .iter()
            .any(|span| span.source == source && span.partition == partition)
        {
            return;
        }
        let (first, end) = index
            .first_offset(partition)
            .zip(index.end_offset(partition))
            .unwrap_or((Offset::new(0), Offset::new(0)));
        if self.spans.len() == SPANS {
            self.spans.pop_front();
        }
        self.spans.push_back(Span {
            source,
            partition,
            first,
            end,
        });
    }

    /// Whether a noted span shows that `range` does not start in `source`.
    pub(super) fn excludes(&self, source: &Source, range: ReadRange) -> bool {
        self.spans.iter().any(|span| {
            span.source == source.index
                && span.partition == range.partition
                && !(span.first <= range.start && range.start < span.end)
        })
    }

    /// Drop everything about `segments`.
    pub(super) fn forget(&mut self, segments: &[u64]) {
        self.hot
            .retain(|cached| !segments.contains(&cached.index.source().segment_id));
        self.spans
            .retain(|span| !segments.contains(&span.source.segment_id));
        self.bytes = self
            .hot
            .iter()
            .map(|cached| cached.index.retained_bytes())
            .sum();
    }
}
