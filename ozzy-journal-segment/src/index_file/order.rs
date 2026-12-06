//! Row order: sort keys, comparisons, section searches, and order checks.

use super::{IndexFileError, SCHEDULE_INDEX_ENTRY_BYTES};
use crate::{
    BatchIndexEntry, MessageRow, OperationIndexEntry, OperationLocation, ScheduleIndexEntry,
};
use ozzy_journal::operation::ReleaseKey;
use ozzy_proto::layout::Fixed;
use ozzy_proto::{OperationId, PartitionIncarnation};
use std::cmp::Ordering;

pub(crate) fn compare_locations(left: &OperationLocation, right: &OperationLocation) -> Ordering {
    left.op_number.cmp(&right.op_number)
}

pub(crate) fn compare_batch_entries(left: &BatchIndexEntry, right: &BatchIndexEntry) -> Ordering {
    left.first_offset.cmp(&right.first_offset)
}

pub(crate) fn compare_message_rows(left: &MessageRow, right: &MessageRow) -> Ordering {
    left.message_id
        .as_bytes()
        .cmp(right.message_id.as_bytes())
        .then_with(|| left.offset.cmp(&right.offset))
}

pub(crate) fn compare_operation_entries(
    left: &OperationIndexEntry,
    right: &OperationIndexEntry,
) -> Ordering {
    left.operation_id
        .as_bytes()
        .cmp(right.operation_id.as_bytes())
        .then_with(|| left.location.op_number.cmp(&right.location.op_number))
}

/// The newest of `entries`, sorted by `compare_operation_entries`, that
/// claims `id` at or before operation `through`. An identity retried after
/// the operation floor forgot it appears once per claim.
pub(crate) fn newest_operation(
    entries: &[OperationIndexEntry],
    id: OperationId,
    through: u64,
) -> Option<OperationIndexEntry> {
    let end = entries.partition_point(|entry| {
        (*entry.operation_id.as_bytes(), entry.location.op_number) <= (*id.as_bytes(), through)
    });
    entries
        .get(end.checked_sub(1)?)
        .filter(|entry| entry.operation_id == id)
        .copied()
}

pub(crate) fn compare_schedule_entries(
    left: &ScheduleIndexEntry,
    right: &ScheduleIndexEntry,
) -> Ordering {
    left.partition
        .as_bytes()
        .cmp(right.partition.as_bytes())
        .then_with(|| left.key.cmp(&right.key))
        .then_with(|| {
            (left.record.operation, left.record.index)
                .cmp(&(right.record.operation, right.record.index))
        })
}

/// Order of a schedule row against a partition and release key.
pub(super) fn compare_schedule_key(
    entry: &[u8; SCHEDULE_INDEX_ENTRY_BYTES],
    partition: PartitionIncarnation,
    key: ReleaseKey,
) -> Ordering {
    entry
        .array::<0, 16>()
        .cmp(partition.as_bytes())
        .then_with(|| entry.u64_at::<16>().cmp(&key.millis))
        .then_with(|| entry.u64_at::<24>().cmp(&key.schedule))
}

pub(super) fn lower_bound_section<const W: usize>(
    section: &[u8],
    is_less: impl Fn(&[u8; W]) -> bool,
) -> Option<&[u8; W]> {
    let rows = section.as_chunks::<W>().0;
    rows.get(rows.partition_point(|row| is_less(row)))
}

pub(super) fn sorted_entry_checks<'a, T>(
    entries: &'a [T],
    compare: fn(&T, &T) -> Ordering,
    kind: &'static str,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + 'a {
    entries.windows(2).map(move |pair| match pair {
        [first, second] if compare(first, second) == Ordering::Less => Ok(size_of::<T>()),
        _ => Err(IndexFileError::UnsortedOrDuplicate(kind)),
    })
}

pub(super) fn raw_order_checks<'a, const W: usize>(
    section: &'a [u8],
    key_bytes: usize,
    kind: &'static str,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + 'a {
    let rows = section.as_chunks::<W>().0;
    let key_bytes = key_bytes.min(W);
    rows.iter()
        .zip(rows.iter().skip(1))
        .map(move |(previous, entry)| {
            // Slices compare with memcmp; byte iterators compare one at a time.
            if previous[..key_bytes] < entry[..key_bytes] {
                Ok(W)
            } else {
                Err(IndexFileError::UnsortedOrDuplicate(kind))
            }
        })
}
