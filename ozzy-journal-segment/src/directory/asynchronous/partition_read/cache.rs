//! Bounded cache of sealed-segment read indexes for cold reads.

use super::{ActiveReadIndex, ReadRange, Source};
use crate::{IndexSource, active_read_index::OperationWindow, reader::asynchronous::Run};
use ozzy_proto::{Offset, PartitionIncarnation};
use std::{collections::VecDeque, rc::Rc};

/// Remembered spans; each is a few words.
const SPANS: usize = 64;

/// Sealed read indexes within a byte and slot budget. An index above its
/// share of the budget leaves a window instead: its runs of one partition
/// from a read's start, or its selectors of the operations from one looked
/// up by number. A sequential read or a repeated lookup then loads the index
/// once per window rather than once per call.
#[derive(Debug)]
pub(super) struct Cache {
    hot: VecDeque<Cached>,
    spans: VecDeque<Span>,
    bytes: usize,
    budget: usize,
    slots: usize,
    /// The segment of the last read, and what that read too far. It is beside the
    /// budget: at most as much again, within 64 and 256 KiB.
    run: Option<Run>,
}

#[derive(Debug)]
struct Cached {
    index: Rc<ActiveReadIndex>,
    kept: Kept,
}

#[derive(Debug, Clone, Copy)]
enum Kept {
    Whole,
    /// Only some runs of one partition. It serves record reads that start
    /// inside it, never lookups of whole operations.
    Records,
    /// Only the selectors of operations `first..=through`. It serves lookups
    /// of those operations, never record reads.
    Operations {
        first: u64,
        through: u64,
    },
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
            run: None,
        }
    }

    pub(super) fn keep_run(&mut self, run: Option<Run>) {
        self.run = run;
    }

    pub(super) const fn budget(&self) -> usize {
        self.budget
    }

    pub(super) fn take_run(&mut self) -> Option<Run> {
        self.run.take()
    }

    pub(super) fn remember(&mut self, index: Rc<ActiveReadIndex>) {
        if self.find(index.source()).is_none() {
            self.admit(Cached {
                index,
                kept: Kept::Whole,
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
                kept: Kept::Records,
            });
        }
    }

    /// Keep the selectors of `index` from operation `first` on, unless the
    /// whole index is kept.
    pub(super) fn remember_operations(&mut self, index: &ActiveReadIndex, first: u64) {
        if self.slots == 0 || self.find(index.source()).is_some() {
            return;
        }
        if let Some(window) = OperationWindow::cut(index, first, self.budget / self.slots) {
            self.admit(Cached {
                index: Rc::new(window.index),
                kept: Kept::Operations {
                    first: window.first,
                    through: window.through,
                },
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
            .find(|cached| matches!(cached.kept, Kept::Whole) && cached.index.source() == source)
            .map(|cached| cached.index.clone())
    }

    /// A kept index of `source`, whole or window, with the selector of
    /// operation `number`, and the last operation it holds.
    pub(super) fn operations(
        &self,
        source: IndexSource,
        number: u64,
    ) -> Option<(Rc<ActiveReadIndex>, u64)> {
        self.hot.iter().find_map(|cached| {
            let through = match cached.kept {
                _ if cached.index.source() != source => None,
                Kept::Whole => Some(source.last_op_number),
                Kept::Operations { first, through } if first <= number && number <= through => {
                    Some(through)
                }
                Kept::Records | Kept::Operations { .. } => None,
            }?;
            Some((cached.index.clone(), through))
        })
    }

    /// A kept index, whole or window, with the record at `offset`.
    pub(super) fn holding(
        &self,
        partition: PartitionIncarnation,
        offset: Offset,
    ) -> Option<Rc<ActiveReadIndex>> {
        self.hot
            .iter()
            .filter(|cached| cached.serves_records())
            .find(|cached| cached.index.entry(partition, offset).is_ok())
            .map(|cached| cached.index.clone())
    }

    pub(super) fn covering(
        &self,
        sources: &[Source],
        range: ReadRange,
    ) -> Option<(Source, Rc<ActiveReadIndex>)> {
        self.hot.iter().rev().find_map(|cached| {
            if !cached.serves_records() || !range.starts_in(&cached.index) {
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
        self.run.take_if(|run| segments.contains(&run.segment()));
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

impl Cached {
    const fn serves_records(&self) -> bool {
        !matches!(self.kept, Kept::Operations { .. })
    }
}
