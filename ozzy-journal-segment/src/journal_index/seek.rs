//! Lookup of a message ID or an append time in a captured visible partition
//! range.

use crate::{
    BATCH_INDEX_ENTRY_BYTES, BatchIndexEntry, DecodedOperation, OffsetIndexEntry,
    OperationLocation, record_batches,
};
use ozzy_journal::operation::{OperationCodecError, OperationLimits};
use ozzy_proto::{MessageId, Offset, PartitionIncarnation};
use std::ops::Range;

/// Most bytes one read of a message ID search spans, unless a single operation
/// is larger.
const READ_BYTES: u64 = 256 * 1024;
/// Most unwanted bytes read between two operations to save a read.
const GAP_BYTES: u64 = 32 * 1024;
/// Batch rows compared at a time.
const SCAN_ROWS: usize = 4096;
/// Bytes those rows take.
pub(crate) const SCAN_BYTES: usize = SCAN_ROWS * BATCH_INDEX_ENTRY_BYTES;

/// Owner-captured bounds. A storage lookup supplies no visibility authority.
#[derive(Clone, Copy, Debug)]
pub struct SeekQuery {
    /// Exact selected partition incarnation.
    pub partition: PartitionIncarnation,
    /// Earliest retained record in the committed image.
    pub retained_from: Offset,
    /// Exclusive confirmed partition record end.
    pub confirmed_end: Offset,
    /// Upper visible canonical operation number.
    pub through: u64,
}

impl SeekQuery {
    /// The offsets of `records` from `first` on that this query can see.
    pub(crate) fn visible(self, first: Offset, records: u64) -> Range<u64> {
        first.get().max(self.retained_from.get())
            ..first
                .get()
                .saturating_add(records)
                .min(self.confirmed_end.get())
    }

    /// APPEND timestamps live on batch rows. Payloads remain unopened;
    /// nonmonotonic clocks are resolved in record-offset order. A batch's first
    /// record below the retained floor selects the floor when the floor record,
    /// looked up through `find_offset`, lies in the same batch.
    pub(crate) fn timestamp_offset(
        self,
        timestamp: u64,
        heads: impl IntoIterator<Item = OffsetIndexEntry>,
        find_offset: impl FnOnce(PartitionIncarnation, Offset) -> Option<OffsetIndexEntry>,
    ) -> Option<Offset> {
        let at_floor = find_offset(self.partition, self.retained_from);
        heads
            .into_iter()
            .filter(|entry| {
                entry.partition == self.partition
                    && entry.append_timestamp_millis >= timestamp
                    && entry.location.operation.op_number <= self.through
                    && entry.offset < self.confirmed_end
            })
            .find_map(|head| {
                if head.offset >= self.retained_from {
                    return Some(head.offset);
                }
                at_floor
                    .filter(|entry| {
                        entry.location.operation == head.location.operation
                            && entry.location.batch_index == head.location.batch_index
                    })
                    .map(|_| self.retained_from)
            })
    }
}

/// Which record with a message ID a search wants. It starts at that end of the
/// history and stops at the first match.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeekOrder {
    /// The one at the lowest offset.
    Oldest,
    /// The one at the highest offset.
    Newest,
}

impl SeekOrder {
    /// The next of `items`, which ascend by offset.
    pub(crate) fn next<I: DoubleEndedIterator>(self, items: &mut I) -> Option<I::Item> {
        match self {
            Self::Oldest => items.next(),
            Self::Newest => items.next_back(),
        }
    }
}

/// A search for one message ID. An index holds only the lowest and highest ID
/// of each batch, and a filter if these say little, so the stored records of a
/// batch decide.
#[derive(Clone, Copy, Debug)]
pub(crate) struct IdSearch {
    pub(crate) query: SeekQuery,
    pub(crate) id: MessageId,
    pub(crate) order: SeekOrder,
}

impl IdSearch {
    /// Take from `rows`, the batch rows of one segment not yet compared, up to
    /// the next few operations that may hold the ID. They ascend and lie close
    /// enough for one read. There may be none although rows remain. `None` when
    /// a row or its operation is missing.
    pub(crate) fn candidates<'a>(
        self,
        rows: &mut Range<usize>,
        batch: impl Fn(usize) -> Option<(BatchIndexEntry, &'a [u8])>,
        locate: impl Fn(u64) -> Option<OperationLocation>,
    ) -> Option<Vec<OperationLocation>> {
        let mut run: Vec<OperationLocation> = Vec::new();
        let mut span = None;
        for _ in 0..SCAN_ROWS {
            let mut rest = rows.clone();
            let Some(at) = self.order.next(&mut rest) else {
                break;
            };
            let (batch, filter) = batch(at)?;
            // Another batch of an operation already taken needs no second read.
            let taken = run
                .last()
                .is_some_and(|last| last.op_number == batch.op_number);
            if !taken && self.possible(batch, filter) {
                let location = locate(batch.op_number)?;
                let Some(joined) = join(span, location) else {
                    break;
                };
                span = Some(joined);
                run.push(location);
            }
            *rows = rest;
        }
        if self.order == SeekOrder::Newest {
            run.reverse();
        }
        Some(run)
    }

    /// Whether a visible record of `batch` may have the ID.
    fn possible(self, batch: BatchIndexEntry, filter: &[u8]) -> bool {
        batch.op_number <= self.query.through
            && batch.message_ids.contains(self.id)
            && !self
                .query
                .visible(batch.first_offset, u64::from(batch.records))
                .is_empty()
            && crate::id_filter::may_contain(filter, self.id)
    }

    /// The wanted record with the ID in one stored operation.
    pub(crate) fn matching(
        self,
        operation: &DecodedOperation<'_>,
        limits: OperationLimits,
    ) -> Result<Option<Offset>, OperationCodecError> {
        let batches = record_batches(operation.kind, operation.body.as_ref(), limits)?;
        let mut offsets = batches
            .iter()
            .flatten()
            .filter(|batch| batch.summary.partition == self.query.partition)
            .flat_map(|batch| {
                let first = batch.summary.first_offset;
                let visible = self.query.visible(first, batch.summary.record_count as u64);
                (first.get()..)
                    .zip(batch.descriptors())
                    .filter(move |(offset, record)| {
                        record.message_id == self.id && visible.contains(offset)
                    })
                    .map(|(offset, _)| Offset::new(offset))
            });
        Ok(match self.order {
            SeekOrder::Oldest => offsets.next(),
            SeekOrder::Newest => offsets.last(),
        })
    }
}

/// The file span of a read that covers `span` and also `next`; `None` when
/// `next` needs its own read.
fn join(span: Option<Range<u64>>, next: OperationLocation) -> Option<Range<u64>> {
    let end = next.entry_offset.saturating_add(next.entry_bytes);
    let Some(span) = span else {
        return Some(next.entry_offset..end);
    };
    let joined = span.start.min(next.entry_offset)..span.end.max(end);
    let bytes = joined.end - joined.start;
    let added = bytes - (span.end - span.start);
    (bytes <= READ_BYTES && added <= next.entry_bytes.saturating_add(GAP_BYTES)).then_some(joined)
}
