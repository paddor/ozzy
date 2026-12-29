//! Exact derived-index entries extracted from validated segment operations.

use ozzy_core::state::PendingSchedule;
use ozzy_journal::operation::{
    AppendBatchView, Digest, OperationBody, OperationCodecError, OperationKind, OperationLimits,
    ReleaseKey, decode_append_batches, decode_operation_body, decode_release_batch,
    decode_resolved_append,
};
use ozzy_proto::{MessageId, Offset, OperationId, PartitionIncarnation};
use smallvec::{SmallVec, smallvec};
use thiserror::Error;

use crate::{DecodedOperation, SegmentHeader};

/// Physical extent and logical identity of one canonical operation. Operations
/// in a shared compressed group use the same extent and distinct numbers/digests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationLocation {
    /// Physical segment identity.
    pub segment_id: u64,
    /// First physical byte offset of this canonical operation entry.
    pub entry_offset: u64,
    /// Encoded physical bytes occupied by this operation extent.
    pub entry_bytes: u64,
    /// Partition-local canonical operation number.
    pub op_number: u64,
    /// Canonical logical digest of the selected operation.
    pub operation_digest: Digest,
}

/// Physical operation plus record selectors within its decoded Append body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordLocation {
    /// Canonical operation selected for replay or indexing.
    pub operation: OperationLocation,
    /// Zero-based addressed batch within the canonical APPEND.
    pub batch_index: u32,
    /// Zero-based record within that APPEND batch.
    pub record_index: u32,
}

/// Lowest and highest message ID of one batch. Generated IDs are ordered by
/// time, so the batches of a partition hardly overlap and few can hold a given
/// ID. IDs an application picks at random leave every batch possible; its filter
/// tells then.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MessageIdRange {
    /// The batch's lowest message ID, compared as bytes.
    pub lowest: MessageId,
    /// The batch's highest message ID.
    pub highest: MessageId,
}

impl MessageIdRange {
    /// The range of `ids`; `None` without any.
    pub(crate) fn of(ids: impl IntoIterator<Item = MessageId>) -> Option<Self> {
        let mut ids = ids.into_iter();
        let first = ids.next()?;
        Some(ids.fold(
            Self {
                lowest: first,
                highest: first,
            },
            |range, id| Self {
                lowest: range.lowest.min(id),
                highest: range.highest.max(id),
            },
        ))
    }

    /// Whether a batch of this range can hold `id`.
    pub(crate) fn contains(self, id: MessageId) -> bool {
        (self.lowest..=self.highest).contains(&id)
    }
}

/// One batch's record range. Its records share everything here, so an index
/// holds one of these per batch, not per record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchIndexEntry {
    /// Offset of the batch's first record.
    pub first_offset: Offset,
    /// Broker append time of the batch.
    pub append_timestamp_millis: u64,
    /// Canonical operation holding the batch.
    pub op_number: u64,
    /// Zero-based addressed batch within the canonical APPEND.
    pub batch_index: u32,
    /// Records in the batch, at least one.
    pub records: u32,
    /// Range of the records' message IDs.
    pub message_ids: MessageIdRange,
    /// Where the filter over these IDs ends among the filters. It starts where
    /// the previous row's ends, and is empty if the range is narrow enough.
    pub filter_end: u32,
}

impl BatchIndexEntry {
    /// This row once `bytes` bytes of other filters come before its own.
    pub(crate) fn with_filters_before(self, bytes: usize) -> Option<Self> {
        let filter_end = u32::try_from(bytes).ok()?.checked_add(self.filter_end)?;
        Some(Self { filter_end, ..self })
    }

    /// The filter of this row among `filters`, given the row before it.
    pub(crate) fn filter(self, previous: Option<Self>, filters: &[u8]) -> Option<&[u8]> {
        let start = previous.map_or(0, |previous| previous.filter_end);
        filters.get(start as usize..self.filter_end as usize)
    }

    /// The zero-based record at `offset`, if this batch holds it.
    pub(crate) fn record_index(self, offset: Offset) -> Option<u32> {
        let delta = offset.get().checked_sub(self.first_offset.get())?;
        u32::try_from(delta)
            .ok()
            .filter(|&index| index < self.records)
    }

    /// One past the batch's last offset.
    pub(crate) fn end_offset(self) -> Option<u64> {
        self.first_offset.get().checked_add(u64::from(self.records))
    }

    /// The offset entry of record `record_index`, which the batch holds, given
    /// where its operation is.
    pub(crate) fn entry(
        self,
        partition: PartitionIncarnation,
        operation: OperationLocation,
        record_index: u32,
    ) -> OffsetIndexEntry {
        OffsetIndexEntry {
            partition,
            offset: Offset::new(self.first_offset.get() + u64::from(record_index)),
            append_timestamp_millis: if record_index == 0 {
                self.append_timestamp_millis
            } else {
                0
            },
            location: RecordLocation {
                operation,
                batch_index: self.batch_index,
                record_index,
            },
        }
    }
}

/// Exact partition-offset lookup result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetIndexEntry {
    /// Exact partition record incarnation.
    pub partition: PartitionIncarnation,
    /// Partition-global record offset.
    pub offset: Offset,
    /// Broker append time on the first record of a batch; zero on other records.
    pub append_timestamp_millis: u64,
    /// Exact physical operation and record coordinates.
    pub location: RecordLocation,
}

/// Exact control-operation retry lookup entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperationIndexEntry {
    /// Exact canonical control-operation retry identity.
    pub operation_id: OperationId,
    /// Exact physical operation and record coordinates.
    pub location: OperationLocation,
}

/// One scheduled record of a `Schedule` operation, by release key. It is
/// held until a `Release` passes its key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScheduleIndexEntry {
    /// Exact partition record incarnation.
    pub partition: PartitionIncarnation,
    /// `(max(due, acceptance), schedule sequence)`.
    pub key: ReleaseKey,
    /// The `Schedule` operation, record index, encoded bytes, and identity.
    pub record: PendingSchedule,
}

/// Entries derived from one canonical operation without retaining its payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DerivedIndexEntries {
    /// Numeric selector for every operation, including payload-free appends.
    pub location: OperationLocation,
    /// Partition of the records below; `None` without records.
    pub partition: Option<PartitionIncarnation>,
    /// One row per batch with records, in batch order.
    pub batches: Vec<BatchIndexEntry>,
    /// The filters of these rows.
    pub filters: Vec<u8>,
    /// Optional canonical control-operation identity selector.
    pub operation: Option<OperationIndexEntry>,
    /// Scheduled records in batch order.
    pub schedules: Vec<ScheduleIndexEntry>,
}

/// Held-record rows of a `Schedule` or `Carry`; `None` for other operations.
fn held_rows(
    op_number: u64,
    body: &OperationBody<'_>,
) -> Result<Option<Vec<ScheduleIndexEntry>>, IndexError> {
    let (partition, entries) = match body {
        OperationBody::Schedule(schedule) => (
            schedule.batch.partition,
            ozzy_core::state::schedule_entries(op_number, schedule),
        ),
        OperationBody::Carry(carry) => (
            carry.batch.partition,
            ozzy_core::state::carry_entries(op_number, carry),
        ),
        _ => return Ok(None),
    };
    Ok(Some(
        entries
            .map_err(|_| IndexError::PositionOverflow)?
            .into_iter()
            .map(|(key, record)| ScheduleIndexEntry {
                partition,
                key,
                record,
            })
            .collect(),
    ))
}

/// Decode one bounded operation and derive exact disposable index entries.
pub fn derive_index_entries(
    segment: &SegmentHeader,
    operation: &DecodedOperation<'_>,
    limits: OperationLimits,
) -> Result<DerivedIndexEntries, IndexError> {
    if segment.group_id() != operation.group_id {
        return Err(IndexError::SourceMismatch);
    }
    let location = OperationLocation {
        segment_id: segment.segment_id(),
        entry_offset: operation.entry_offset,
        entry_bytes: operation.entry_bytes,
        op_number: operation.op_number,
        operation_digest: operation.digest,
    };
    derive_located_entries(operation.kind, operation.body.as_ref(), location, limits)
}

/// Derive the index entries of one operation of `kind`, with body `input`,
/// stored at `location`.
pub(crate) fn derive_located_entries(
    kind: OperationKind,
    input: &[u8],
    location: OperationLocation,
    limits: OperationLimits,
) -> Result<DerivedIndexEntries, IndexError> {
    if let Some(batches) = record_batches(kind, input, limits)? {
        return record_entries(&batches, location);
    }
    let body = decode_operation_body(kind, input, limits)?;
    let operation_entry = operation_id(&body).map(|operation_id| OperationIndexEntry {
        operation_id,
        location,
    });
    // Held records have no offsets; indexes list them by release key.
    let schedules = held_rows(location.op_number, &body)?.unwrap_or_default();
    Ok(DerivedIndexEntries {
        location,
        partition: None,
        batches: Vec::new(),
        filters: Vec::new(),
        operation: operation_entry,
        schedules,
    })
}

/// The record batches of an operation of `kind` with body `input`; `None` for
/// a kind that places no records at offsets. Record identities live in
/// descriptors, and payloads stay encoded, as in `validate_operation_body`: the
/// leader checked them at admission.
pub(crate) fn record_batches(
    kind: OperationKind,
    input: &[u8],
    limits: OperationLimits,
) -> Result<Option<SmallVec<[AppendBatchView<'_>; 4]>>, OperationCodecError> {
    Ok(Some(match kind {
        OperationKind::Append => decode_append_batches(input, limits)?,
        OperationKind::ResolvedAppend => smallvec![decode_resolved_append(input, limits)?.batch],
        OperationKind::Release => smallvec![decode_release_batch(input, limits)?],
        _ => return Ok(None),
    }))
}

/// Entries of one APPEND's batches. An index holds one partition, as a journal
/// does.
fn record_entries(
    batches: &[AppendBatchView<'_>],
    location: OperationLocation,
) -> Result<DerivedIndexEntries, IndexError> {
    let mut partition = None;
    let mut rows = Vec::with_capacity(batches.len());
    let mut filters = Vec::new();
    for (batch_index, batch) in batches.iter().enumerate() {
        let summary = batch.summary;
        let ids = || batch.descriptors().map(|record| record.message_id);
        let Some(message_ids) = MessageIdRange::of(ids()) else {
            continue;
        };
        if *partition.get_or_insert(summary.partition) != summary.partition {
            return Err(IndexError::MixedPartitions);
        }
        let records = summary.record_count;
        crate::id_filter::push(
            &mut filters,
            (message_ids, records),
            batch.append_timestamp_millis,
            ids(),
        );
        rows.push(BatchIndexEntry {
            first_offset: summary.first_offset,
            append_timestamp_millis: batch.append_timestamp_millis,
            op_number: location.op_number,
            batch_index: u32::try_from(batch_index).map_err(|_| IndexError::PositionOverflow)?,
            records: u32::try_from(records).map_err(|_| IndexError::PositionOverflow)?,
            message_ids,
            filter_end: u32::try_from(filters.len()).map_err(|_| IndexError::PositionOverflow)?,
        });
    }
    Ok(DerivedIndexEntries {
        location,
        partition,
        batches: rows,
        filters,
        operation: None,
        schedules: Vec::new(),
    })
}

pub(crate) fn operation_id(body: &OperationBody<'_>) -> Option<OperationId> {
    body.operation_id()
}

/// Derived-index extraction failure.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum IndexError {
    #[error(transparent)]
    /// Canonical operation-body validation failed.
    Operation(#[from] OperationCodecError),
    #[error("decoded operation does not belong to the source segment")]
    /// Decoded operation does not belong to the source segment.
    SourceMismatch,
    #[error("derived index position overflow")]
    /// Derived index position overflow.
    PositionOverflow,
    #[error("one operation holds records of more than one partition")]
    /// One operation holds records of more than one partition.
    MixedPartitions,
}
