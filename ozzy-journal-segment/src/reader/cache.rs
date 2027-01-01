//! Validated record selectors shared by pending and resident async reads.

use std::{
    ops::Range,
    sync::{Arc, OnceLock},
};

use bytes::Bytes;
use ozzy_journal::operation::{
    AppendBatchSummary, AppendBatchView, BatchPayload, OperationKind, PreparedAppendPayload,
    ResolvedAppendView, decode_append_batches, decode_release_batch, decode_resolved_append,
};
use ozzy_proto::{MessageId, Offset, ProducerSequence};
use smallvec::SmallVec;

use super::{IndexedReadError, IndexedRecord, shared_range};
use crate::{OffsetIndexEntry, OperationLimits};

mod records;
mod span;
pub use span::RecordSpan;
mod resident;
use records::{CachedRecords, RecordRef};
pub use resident::DEFAULT_RESIDENT_BYTES;
pub(crate) use resident::{COLD_RUNS, ResidentOperations};
mod prepared;
pub use prepared::PreparedOperationRecords;
#[cfg(test)]
mod resolved_tests;

/// One validated operation with records: its body, and where each batch and
/// record lies in it.
#[derive(Debug)]
pub(crate) struct CachedOperation {
    location: crate::OperationLocation,
    body: Bytes,
    /// Size of the allocation behind `body`. While it is `None`, no reader gets
    /// that allocation as its own backing.
    shared_backing_bytes: Option<usize>,
    batches: Arc<[CachedBatch]>,
}

impl CachedOperation {
    pub(crate) fn from_body(
        entry: OffsetIndexEntry,
        kind: OperationKind,
        body: Bytes,
        limits: OperationLimits,
    ) -> Result<Self, IndexedReadError> {
        let batches = match kind {
            OperationKind::Append => decode_append_batches(&body, limits)?
                .iter()
                .map(|batch| cache_batch(&body, batch))
                .collect::<Result<Vec<_>, _>>()?,
            OperationKind::ResolvedAppend => {
                cache_resolved_batch(&body, &decode_resolved_append(&body, limits)?)?
                    .into_iter()
                    .collect()
            }
            OperationKind::Release => {
                vec![cache_batch(&body, &decode_release_batch(&body, limits)?)?]
            }
            _ => return Err(IndexedReadError::NotAppend),
        };
        Ok(Self {
            location: entry.location.operation,
            body,
            shared_backing_bytes: None,
            batches: batches.into(),
        })
    }

    /// Whether `entry` selects a record of this operation.
    pub(crate) fn holds(&self, entry: OffsetIndexEntry) -> bool {
        self.location == entry.location.operation
    }

    /// Let readers share this operation loaded from its file extent. The body
    /// aliases the one exact extent allocation, or owns a decoded copy, so
    /// the larger of the two is charged.
    pub(crate) fn sharing_extent(mut self) -> Self {
        let extent = usize::try_from(self.location.entry_bytes).unwrap_or(usize::MAX);
        self.shared_backing_bytes = Some(extent.max(self.body.len()));
        self
    }

    pub(crate) fn materialize(
        &self,
        entries: &[OffsetIndexEntry],
        copy_payloads: bool,
    ) -> Result<Vec<IndexedRecord>, IndexedReadError> {
        let first = *entries.first().ok_or(IndexedReadError::InvalidSelector)?;
        let mut selected = self.select(first)?;
        let mut records = Vec::with_capacity(entries.len());
        for &entry in entries {
            if selected.location != &entry.location.operation
                || selected.batch_index != entry.location.batch_index
            {
                selected = self.select(entry)?;
            }
            let mut record = selected
                .record(entry)?
                .ok_or(IndexedReadError::InvalidSelector)?
                .materialize();
            if copy_payloads || selected.batch.prepared.is_some() {
                for part in &mut record.parts {
                    *part = Bytes::copy_from_slice(part);
                }
            }
            records.push(record);
        }
        Ok(records)
    }

    pub(crate) fn select(
        &self,
        entry: OffsetIndexEntry,
    ) -> Result<SelectedBatch<'_>, IndexedReadError> {
        if self.location != entry.location.operation {
            return Err(IndexedReadError::InvalidLocation);
        }
        let batch = self
            .batches
            .get(entry.location.batch_index as usize)
            .ok_or(IndexedReadError::InvalidSelector)?;
        Ok(SelectedBatch {
            location: &self.location,
            body: &self.body,
            shared_backing_bytes: self.shared_backing_bytes,
            batch,
            batch_index: entry.location.batch_index,
            decoded: DecodedCell::default(),
        })
    }
    /// Body and selector bytes. Decompressed producer blocks belong to single
    /// reads, never to cached or resident entries.
    pub(crate) fn resident_bytes(&self) -> usize {
        self.shared_backing_bytes.unwrap_or(self.body.len())
            + self.batches.len() * size_of::<CachedBatch>()
            + self
                .batches
                .iter()
                .map(CachedBatch::retained_bytes)
                .sum::<usize>()
    }
}

#[derive(Debug)]
struct CachedBatch {
    summary: AppendBatchSummary,
    timestamp_millis: u64,
    records: CachedRecords,
    prepared: Option<CachedPrepared>,
    sequence_runs: Box<[StoredSequenceRun]>,
}

/// Compressed batches below this decoded size share a message when several
/// wait. A message costs far more than copying so little.
const OWN_MESSAGE_BYTES: usize = 16 * 1024;

impl CachedBatch {
    /// The records from offset `start` on and before `end`, by their place.
    fn between(&self, start: Offset, end: Offset) -> std::ops::Range<usize> {
        let first = self.summary.first_offset.get();
        let count = self.records.len() as u64;
        let place = |offset: Offset| offset.get().saturating_sub(first).min(count) as usize;
        let from = place(start);
        from..place(end).max(from)
    }

    /// Whether readers get this batch as stored, in a message of its own.
    fn goes_alone(&self) -> bool {
        self.prepared
            .as_ref()
            .is_some_and(|prepared| prepared.decoded_bytes >= OWN_MESSAGE_BYTES)
    }
}

/// Stored records with consecutive producer sequences. Duplicates that were not
/// stored leave gaps between such runs.
#[derive(Debug)]
struct StoredSequenceRun {
    first_record: u64,
    first_sequence: u64,
}

impl CachedBatch {
    fn producer_sequence(&self, index: u64) -> ProducerSequence {
        let run = self
            .sequence_runs
            .partition_point(|run| run.first_record <= index);
        let sequence = if run == 0 {
            self.summary.first_sequence.get() + index
        } else {
            let run = &self.sequence_runs[run - 1];
            run.first_sequence + (index - run.first_record)
        };
        ProducerSequence::new(sequence)
    }

    fn retained_bytes(&self) -> usize {
        self.records.retained_bytes() + self.sequence_runs.len() * size_of::<StoredSequenceRun>()
    }
}

/// The stored records of a resolved append, `None` if all were duplicates.
fn cache_resolved_batch(
    body: &Bytes,
    view: &ResolvedAppendView<'_>,
) -> Result<Option<CachedBatch>, IndexedReadError> {
    if view.results.stored() == 0 {
        return Ok(None);
    }
    let mut batch = cache_batch(body, &view.batch)?;
    if view.results.attempts() != view.results.stored() {
        let mut sequence = batch.summary.first_sequence.get();
        let mut stored = 0_u64;
        let mut runs = Vec::new();
        for run in view.results.runs() {
            let first_sequence = sequence;
            sequence = sequence
                .checked_add(u64::from(run.records))
                .ok_or(IndexedReadError::InvalidSelector)?;
            if run.disposition != ozzy_proto::append::AppendDisposition::Stored {
                continue;
            }
            runs.push(StoredSequenceRun {
                first_record: stored,
                first_sequence,
            });
            stored = stored
                .checked_add(u64::from(run.records))
                .ok_or(IndexedReadError::InvalidSelector)?;
        }
        batch.sequence_runs = runs.into_boxed_slice();
    }
    Ok(Some(batch))
}

/// A producer block as it lies in the body. Record ranges of its batch count
/// from the start of the decoded block instead.
#[derive(Debug)]
struct CachedPrepared {
    encoding: ozzy_proto::append::PayloadEncoding,
    descriptors: Range<usize>,
    encoded_payload: Range<usize>,
    decoded_bytes: usize,
}

/// Decompressed producer block of one batch, owned by a single read. Shared
/// resident and pending records keep only the compressed block, so dropping
/// the read releases these bytes.
#[derive(Debug, Default)]
pub(crate) struct DecodedCell(OnceLock<Bytes>);

impl DecodedCell {
    #[expect(
        clippy::expect_used,
        reason = "the leader decoded each prepared payload at admission"
    )]
    fn get<'a>(&'a self, batch: &CachedBatch, body: &'a Bytes) -> &'a Bytes {
        let Some(prepared) = &batch.prepared else {
            return body;
        };
        self.0.get_or_init(|| {
            let mut decoded = Vec::new();
            prepared
                .encoding
                .decode_into(
                    &body[prepared.encoded_payload.clone()],
                    prepared.decoded_bytes,
                    &mut decoded,
                )
                .expect("validated canonical payload");
            Bytes::from(decoded)
        })
    }
}

/// Read-owned decompression cells for every batch of one operation.
#[derive(Debug, Default)]
pub struct DecodedBatches {
    owner: usize,
    cells: Box<[DecodedCell]>,
}

impl DecodedBatches {
    fn for_batches(batches: &Arc<[CachedBatch]>) -> Self {
        Self {
            owner: batches.as_ptr() as usize,
            cells: batches.iter().map(|_| DecodedCell::default()).collect(),
        }
    }

    fn cell(&self, batches: &Arc<[CachedBatch]>, index: usize) -> &DecodedCell {
        assert_eq!(
            self.owner,
            batches.as_ptr() as usize,
            "decoded cells belong to another operation"
        );
        &self.cells[index]
    }
}

/// One validated batch borrowed for consecutive indexed records. Keeping this
/// view avoids repeating source checks and cache lookup for every record.
#[derive(Debug)]
pub(crate) struct SelectedBatch<'a> {
    location: &'a crate::OperationLocation,
    body: &'a Bytes,
    shared_backing_bytes: Option<usize>,
    batch: &'a CachedBatch,
    batch_index: u32,
    decoded: DecodedCell,
}

impl SelectedBatch<'_> {
    pub(crate) fn span(
        &self,
        entry: OffsetIndexEntry,
        count: usize,
    ) -> Result<RecordSpan<'_>, IndexedReadError> {
        self.record(entry)?
            .ok_or(IndexedReadError::InvalidSelector)?;
        let start = entry.location.record_index as usize;
        let end = start
            .checked_add(count)
            .filter(|&end| count != 0 && end <= self.batch.records.len())
            .ok_or(IndexedReadError::InvalidSelector)?;
        Ok(RecordSpan {
            body: self.body,
            shared_backing_bytes: self.shared_backing_bytes,
            batch: self.batch,
            decoded: &self.decoded,
            range: start..end,
        })
    }

    /// A different operation or batch requires selection through the reader.
    /// Exact record bounds, partition and offset remain checked on every visit.
    #[inline]
    pub(crate) fn record(
        &self,
        entry: OffsetIndexEntry,
    ) -> Result<Option<RecordView<'_>>, IndexedReadError> {
        if *self.location != entry.location.operation
            || self.batch_index != entry.location.batch_index
        {
            return Ok(None);
        }
        let record = self
            .batch
            .records
            .get(entry.location.record_index as usize, self.body)
            .ok_or(IndexedReadError::InvalidSelector)?;
        let index = u64::from(entry.location.record_index);
        if self.batch.summary.partition != entry.partition
            || self.batch.summary.first_offset.get() + index != entry.offset.get()
        {
            return Err(IndexedReadError::RecordMismatch);
        }
        Ok(Some(RecordView {
            body: self.body,
            shared_backing_bytes: self.shared_backing_bytes,
            batch: self.batch,
            decoded: &self.decoded,
            record,
            index,
        }))
    }
}

/// Selected metadata and payload ranges borrow the one cached operation. Only
/// materializing or compacting this view creates owning output frame slices.
#[derive(Debug)]
pub struct RecordView<'a> {
    body: &'a Bytes,
    shared_backing_bytes: Option<usize>,
    batch: &'a CachedBatch,
    decoded: &'a DecodedCell,
    record: RecordRef<'a>,
    index: u64,
}

impl RecordView<'_> {
    /// Share only when the complete backing allocation has a known size within
    /// the caller's budget. A small slice does not prove a small allocation.
    pub fn payload_backing(
        &self,
        maximum: usize,
    ) -> Option<(&Bytes, impl ExactSizeIterator<Item = Range<usize>> + Clone)> {
        if let Some(prepared) = &self.batch.prepared {
            if prepared.decoded_bytes > maximum {
                return None;
            }
            return Some((
                self.decoded.get(self.batch, self.body),
                self.record.parts.iter(),
            ));
        }
        (self.shared_backing_bytes? <= maximum).then(|| (self.body, self.record.parts.iter()))
    }

    /// Payload representation, without decoding its bytes.
    pub fn encoding(&self) -> ozzy_proto::data::Encoding {
        self.record.encoding
    }

    /// Stable identity of this validated selected record.
    #[inline]
    pub fn message_id(&self) -> MessageId {
        self.record.message_id
    }

    /// Borrow exact multipart bytes without constructing owning frame slices.
    #[inline]
    pub fn parts(&self) -> impl ExactSizeIterator<Item = &[u8]> + Clone {
        let body = self.decoded.get(self.batch, self.body);
        self.record.parts.iter().map(|range| &body[range.clone()])
    }

    /// Part count from the descriptor, without decompressing the payload.
    #[inline]
    pub fn part_count(&self) -> usize {
        self.record.parts.iter().len()
    }

    /// Opaque bytes in this record, excluding descriptors.
    #[inline]
    pub fn payload_bytes(&self) -> usize {
        self.record.parts.bytes()
    }

    /// Create owning output slices only when a record is actually delivered.
    pub fn materialize(&self) -> IndexedRecord {
        self.materialize_reusing(&mut SmallVec::new())
    }

    /// Partition-global offset of this selected record.
    pub fn offset(&self) -> Offset {
        Offset::new(self.batch.summary.first_offset.get() + self.index)
    }

    pub(crate) fn materialize_reusing(&self, parts: &mut SmallVec<[Bytes; 2]>) -> IndexedRecord {
        debug_assert!(parts.is_empty());
        let body = self.decoded.get(self.batch, self.body);
        parts.extend(
            self.record
                .parts
                .iter()
                .map(|range| body.slice(range.clone())),
        );
        self.with_parts(std::mem::take(parts))
    }

    fn with_parts(&self, parts: SmallVec<[Bytes; 2]>) -> IndexedRecord {
        let summary = self.batch.summary;
        IndexedRecord {
            encoding: self.record.encoding,
            partition: summary.partition,
            owner_epoch: summary.owner_epoch,
            producer_id: summary.producer_id,
            producer_epoch: summary.producer_epoch,
            producer_sequence: self.batch.producer_sequence(self.index),
            offset: Offset::new(summary.first_offset.get() + self.index),
            append_timestamp_millis: self.batch.timestamp_millis,
            message_id: self.record.message_id,
            parts,
        }
    }
}

/// Note where the records of `batch` lie in `body`, without copying payload.
fn cache_batch(body: &Bytes, batch: &AppendBatchView<'_>) -> Result<CachedBatch, IndexedReadError> {
    let summary = batch.summary;
    let last = u64::try_from(summary.record_count.saturating_sub(1))
        .map_err(|_| IndexedReadError::InvalidSelector)?;
    summary
        .first_offset
        .get()
        .checked_add(last)
        .ok_or(IndexedReadError::InvalidSelector)?;
    summary
        .first_sequence
        .get()
        .checked_add(last)
        .ok_or(IndexedReadError::InvalidSelector)?;
    let decoded = match &batch.payload {
        BatchPayload::Prepared(prepared) => return cache_prepared_batch(body, batch, *prepared),
        BatchPayload::Raw(records) => records,
    };
    if let Some(lengths) = decoded.tiny_lengths() {
        let (ids, payload) = decoded.remaining_bytes();
        let mut offsets = Vec::with_capacity(summary.record_count + 1);
        let mut next = shared_range(body, payload)?.start;
        offsets.push(next);
        for &len in lengths {
            next += len as usize;
            offsets.push(next);
        }
        return Ok(CachedBatch {
            summary,
            timestamp_millis: batch.append_timestamp_millis,
            records: CachedRecords::Packed {
                ids: ids
                    .as_chunks::<16>()
                    .0
                    .iter()
                    .copied()
                    .map(MessageId::from_bytes)
                    .collect(),
                offsets,
            },
            prepared: None,
            sequence_runs: Box::default(),
        });
    }
    let (descriptors, payload) = decoded.remaining_bytes();
    let records = CachedRecords::general(
        batch,
        shared_range(body, descriptors)?.start,
        shared_range(body, payload)?.start,
    )?;
    Ok(CachedBatch {
        summary,
        timestamp_millis: batch.append_timestamp_millis,
        records,
        prepared: None,
        sequence_runs: Box::default(),
    })
}

/// As `cache_batch`, for a batch whose payload is one producer block.
fn cache_prepared_batch(
    body: &Bytes,
    batch: &AppendBatchView<'_>,
    prepared: PreparedAppendPayload<'_>,
) -> Result<CachedBatch, IndexedReadError> {
    let (descriptors, lengths) = batch.descriptors().remaining_bytes();
    if lengths.is_some() {
        return Err(IndexedReadError::InvalidSelector);
    }
    let descriptor_range = shared_range(body, descriptors)?;
    let records = CachedRecords::general(batch, descriptor_range.start, 0)?;
    if records.payload_range(0..records.len()).len() != prepared.decoded_bytes {
        return Err(IndexedReadError::InvalidSelector);
    }
    Ok(CachedBatch {
        summary: batch.summary,
        timestamp_millis: batch.append_timestamp_millis,
        records,
        prepared: Some(CachedPrepared {
            encoding: prepared.encoding,
            descriptors: descriptor_range,
            encoded_payload: shared_range(body, prepared.encoded)?,
            decoded_bytes: prepared.decoded_bytes,
        }),
        sequence_runs: Box::default(),
    })
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod uniform_tests;
