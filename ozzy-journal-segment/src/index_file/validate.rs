//! Index image validation: header, source, sections, rows, and operation
//! locations.

use super::{
    BATCH_INDEX_ENTRY_BYTES, IndexFileError, IndexSource, MESSAGE_INDEX_ENTRY_BYTES,
    OPERATION_INDEX_ENTRY_BYTES, OPERATION_LOCATION_BYTES, SCHEDULE_INDEX_ENTRY_BYTES,
    SegmentIndexImage, SegmentIndexView, compare_batch_entries, compare_message_rows,
    compare_operation_entries, compare_schedule_entries,
    order::{raw_order_checks, sorted_entry_checks},
    require_zero,
    rows::{
        decode_batch_entry, decode_message_row, decode_operation_entry, decode_operation_location,
        decode_schedule_entry,
    },
};
use crate::{BatchIndexEntry, ENTRY_HEADER_BYTES, OperationLocation, SEGMENT_HEADER_BYTES};
use ozzy_journal::operation::Digest;
use std::{
    ops::Range,
    sync::{Arc, OnceLock},
};

pub(super) fn validate_image(image: &SegmentIndexImage) -> Result<(), IndexFileError> {
    validate_image_header(image)?;
    for check in image_checks(image) {
        check?;
    }
    Ok(())
}

pub(super) fn validate_image_header(image: &SegmentIndexImage) -> Result<(), IndexFileError> {
    validate_source(image.source)?;
    validate_location_count(image.source, image.locations().len())?;
    if image.partition().is_some() == image.batches().is_empty() {
        return Err(IndexFileError::InvalidRecordRange);
    }
    let records = image.batches().iter().try_fold(0_usize, |total, batch| {
        total.checked_add(batch.records as usize)
    });
    if records != Some(image.messages().len()) {
        return Err(IndexFileError::RecordIndexCountMismatch);
    }
    Ok(())
}

pub(super) fn image_checks(
    image: &SegmentIndexImage,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + '_ {
    let first_offset = image.base().first_offset;
    sorted_entry_checks(image.batches(), compare_batch_entries, "batch")
        .chain(sorted_entry_checks(
            image.messages(),
            compare_message_rows,
            "message",
        ))
        .chain(sorted_entry_checks(
            image.operations(),
            compare_operation_entries,
            "operation",
        ))
        .chain(schedule_image_checks(image))
        .chain(image.batches().iter().enumerate().map(|(at, &batch)| {
            let previous = at
                .checked_sub(1)
                .and_then(|at| image.batches().get(at))
                .copied();
            validate_batch(image.source, previous, batch)?;
            Ok(size_of::<BatchIndexEntry>())
        }))
        .chain(image.operations().iter().map(|entry| {
            validate_location(image.source, entry.location)?;
            validate_indexed_location(entry.location, |number| {
                image.find_operation_number(number)
            })?;
            Ok(OPERATION_INDEX_ENTRY_BYTES)
        }))
        .chain(image.locations().iter().enumerate().map(|(at, &location)| {
            validate_numeric_location(image.source, at, location)?;
            if let Some(&previous) = at.checked_sub(1).and_then(|at| image.locations().get(at)) {
                validate_extent_order(previous, location)?;
            }
            Ok(OPERATION_LOCATION_BYTES)
        }))
        .chain(image.messages().iter().map(move |message| {
            if image.batch_holding(message.offset).is_none() {
                return Err(IndexFileError::MissingBatchEntry);
            }
            // Message rows store the offset as a 32-bit delta.
            if u32::try_from(message.offset.get().saturating_sub(first_offset)).is_err() {
                return Err(IndexFileError::LengthOverflow);
            }
            Ok(MESSAGE_INDEX_ENTRY_BYTES)
        }))
}

/// Sorted schedule rows, each of an in-source operation.
fn schedule_image_checks(
    image: &SegmentIndexImage,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + '_ {
    sorted_entry_checks(image.schedules(), compare_schedule_entries, "schedule").chain(
        image.schedules().iter().map(|entry| {
            validate_schedule_operation(image.source, entry.record.operation)?;
            Ok(SCHEDULE_INDEX_ENTRY_BYTES)
        }),
    )
}

pub(super) fn validate_source(source: IndexSource) -> Result<(), IndexFileError> {
    if source.group_id.as_bytes().iter().all(|byte| *byte == 0)
        || source.segment_id == 0
        || source.valid_bytes < SEGMENT_HEADER_BYTES as u64
        || source.segment_digest == Digest::ZERO
        || source.first_op_number == 0
        || source.last_op_number < source.first_op_number
        || source.last_operation_digest == Digest::ZERO
    {
        return Err(IndexFileError::InvalidSource);
    }
    Ok(())
}

/// Check ordering first so later binary searches only see validated ordering.
/// The iterator retains no entry allocation and each step checks at most one
/// entry (including a logarithmic batch lookup for message entries).
pub(super) fn section_checks(
    view: SegmentIndexView<'_>,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + '_ {
    let span = Arc::new(OnceLock::new());
    raw_order_checks::<BATCH_INDEX_ENTRY_BYTES>(view.batches, 8, "batch")
        .chain(raw_order_checks::<MESSAGE_INDEX_ENTRY_BYTES>(
            view.messages,
            MESSAGE_INDEX_ENTRY_BYTES,
            "message",
        ))
        .chain(raw_order_checks::<OPERATION_INDEX_ENTRY_BYTES>(
            view.operations,
            24,
            "operation",
        ))
        .chain(raw_order_checks::<SCHEDULE_INDEX_ENTRY_BYTES>(
            view.schedules,
            44,
            "schedule",
        ))
        .chain(schedule_row_checks(view))
        .chain(location_row_checks(view))
        .chain(batch_row_checks(view, span.clone()))
        .chain(message_row_checks(view, span))
        .chain(operation_row_checks(view))
}

/// Each batch row against the one before it, then record counts that sum to the
/// message rows. Valid rows that leave no offset gap set `span` to the offsets
/// they hold, so message rows need no search.
fn batch_row_checks(
    view: SegmentIndexView<'_>,
    span: Arc<OnceLock<Range<u64>>>,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + '_ {
    let source = view.source;
    let expected = view.message_count() as u64;
    let rows = view.batches.as_chunks::<BATCH_INDEX_ENTRY_BYTES>().0;
    rows.iter().map(Some).chain(std::iter::once(None)).scan(
        BatchScan::default(),
        move |scan, row| {
            Some(match row {
                Some(row) => {
                    let batch = decode_batch_entry(row, source.first_op_number);
                    let checked = require_zero(row, 28..32)
                        .and_then(|()| validate_batch(source, scan.previous, batch))
                        .map(|()| BATCH_INDEX_ENTRY_BYTES);
                    scan.follow(batch, checked.is_ok());
                    checked
                }
                None if scan.records == expected => {
                    if let Some(gapless) = scan.gapless() {
                        let _ = span.set(gapless);
                    }
                    Ok(0)
                }
                None => Err(IndexFileError::RecordIndexCountMismatch),
            })
        },
    )
}

/// Batch rows checked so far.
#[derive(Default)]
struct BatchScan {
    records: u64,
    previous: Option<BatchIndexEntry>,
    start: Option<u64>,
    gap: bool,
}

impl BatchScan {
    fn follow(&mut self, batch: BatchIndexEntry, valid: bool) {
        self.records = self.records.saturating_add(u64::from(batch.records));
        self.start.get_or_insert(batch.first_offset.get());
        self.gap |= !valid
            || self
                .previous
                .is_some_and(|previous| previous.end_offset() != Some(batch.first_offset.get()));
        self.previous = Some(batch);
    }

    /// The offsets the rows hold, when every row was valid and each began
    /// where the one before it ended.
    fn gapless(&self) -> Option<Range<u64>> {
        if self.gap {
            return None;
        }
        Some(self.start?..self.previous?.end_offset()?)
    }
}

/// A batch row holding each message row's offset. Within a gapless `span`,
/// that is the batch the offset falls in; otherwise a search finds it.
fn message_row_checks(
    view: SegmentIndexView<'_>,
    span: Arc<OnceLock<Range<u64>>>,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + '_ {
    let rows = view.messages.as_chunks::<MESSAGE_INDEX_ENTRY_BYTES>().0;
    rows.iter().map(move |entry| {
        let offset = decode_message_row(entry, view.base.first_offset).offset;
        let held = match span.get() {
            Some(span) => span.contains(&offset.get()),
            None => view.batch_holding(offset).is_some(),
        };
        if !held {
            return Err(IndexFileError::MissingBatchEntry);
        }
        Ok(MESSAGE_INDEX_ENTRY_BYTES)
    })
}

/// Records in an in-source operation, after and in log order with `previous`.
fn validate_batch(
    source: IndexSource,
    previous: Option<BatchIndexEntry>,
    batch: BatchIndexEntry,
) -> Result<(), IndexFileError> {
    if batch.records == 0
        || batch.op_number < source.first_op_number
        || batch.op_number > source.last_op_number
    {
        return Err(IndexFileError::InvalidLocation);
    }
    batch.end_offset().ok_or(IndexFileError::LengthOverflow)?;
    if let Some(previous) = previous
        && (previous
            .end_offset()
            .is_none_or(|end| end > batch.first_offset.get())
            || (previous.op_number, previous.batch_index) >= (batch.op_number, batch.batch_index))
    {
        return Err(IndexFileError::UnsortedOrDuplicate("batch"));
    }
    Ok(())
}

/// Reserved bytes and an indexed, in-source location for each operation row.
fn operation_row_checks(
    view: SegmentIndexView<'_>,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + '_ {
    let source = view.source;
    let rows = view.operations.as_chunks::<OPERATION_INDEX_ENTRY_BYTES>().0;
    rows.iter().map(move |entry| {
        require_zero(entry, 72..80)?;
        let location = decode_operation_entry(entry, source.segment_id).location;
        validate_location(source, location)?;
        validate_indexed_location(location, |number| view.find_operation_number(number))?;
        Ok(OPERATION_INDEX_ENTRY_BYTES)
    })
}

/// An in-source `Schedule` operation for each schedule row.
fn schedule_row_checks(
    view: SegmentIndexView<'_>,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + '_ {
    let source = view.source;
    let rows = view.schedules.as_chunks::<SCHEDULE_INDEX_ENTRY_BYTES>().0;
    rows.iter().map(move |entry| {
        validate_schedule_operation(source, decode_schedule_entry(entry).record.operation)?;
        Ok(SCHEDULE_INDEX_ENTRY_BYTES)
    })
}

fn validate_schedule_operation(source: IndexSource, operation: u64) -> Result<(), IndexFileError> {
    if operation < source.first_op_number || operation > source.last_op_number {
        return Err(IndexFileError::InvalidLocation);
    }
    Ok(())
}

/// Dense numbering and nonoverlapping extents across the location rows.
fn location_row_checks(
    view: SegmentIndexView<'_>,
) -> impl Iterator<Item = Result<usize, IndexFileError>> + '_ {
    let source = view.source;
    let rows = view.locations.as_chunks::<OPERATION_LOCATION_BYTES>().0;
    rows.iter().enumerate().map(move |(at, entry)| {
        validate_numeric_location(
            source,
            at,
            decode_operation_location(entry, source.segment_id),
        )?;
        if let Some(previous) = at.checked_sub(1).and_then(|at| rows.get(at)) {
            validate_extent_order(
                decode_operation_location(previous, source.segment_id),
                decode_operation_location(entry, source.segment_id),
            )?;
        }
        Ok(OPERATION_LOCATION_BYTES)
    })
}

pub(super) fn validate_location_count(
    source: IndexSource,
    count: usize,
) -> Result<(), IndexFileError> {
    if u64::try_from(count).ok()
        != source
            .last_op_number
            .checked_sub(source.first_op_number)
            .and_then(|n| n.checked_add(1))
    {
        return Err(IndexFileError::InvalidLocation);
    }
    Ok(())
}

fn validate_numeric_location(
    source: IndexSource,
    at: usize,
    location: OperationLocation,
) -> Result<(), IndexFileError> {
    if source.first_op_number.checked_add(at as u64) != Some(location.op_number) {
        return Err(IndexFileError::InvalidLocation);
    }
    validate_location(source, location)
}

fn validate_indexed_location(
    location: OperationLocation,
    find: impl FnOnce(u64) -> Option<OperationLocation>,
) -> Result<(), IndexFileError> {
    if find(location.op_number) != Some(location) {
        return Err(IndexFileError::InvalidLocation);
    }
    Ok(())
}

fn validate_extent_order(
    previous: OperationLocation,
    next: OperationLocation,
) -> Result<(), IndexFileError> {
    let shared =
        previous.entry_offset == next.entry_offset && previous.entry_bytes == next.entry_bytes;
    if !shared
        && previous
            .entry_offset
            .checked_add(previous.entry_bytes)
            .is_none_or(|end| end > next.entry_offset)
    {
        return Err(IndexFileError::InvalidLocation);
    }
    Ok(())
}

fn validate_location(
    source: IndexSource,
    location: OperationLocation,
) -> Result<(), IndexFileError> {
    let end = location
        .entry_offset
        .checked_add(location.entry_bytes)
        .ok_or(IndexFileError::LengthOverflow)?;
    if location.segment_id != source.segment_id
        || location.operation_digest == Digest::ZERO
        || location.entry_offset < SEGMENT_HEADER_BYTES as u64
        || !location.entry_offset.is_multiple_of(8)
        || location.entry_bytes < ENTRY_HEADER_BYTES as u64
        || !location.entry_bytes.is_multiple_of(8)
        || end > source.valid_bytes
        || location.op_number < source.first_op_number
        || location.op_number > source.last_op_number
        || (location.op_number == source.last_op_number
            && location.operation_digest != source.last_operation_digest)
    {
        return Err(IndexFileError::InvalidLocation);
    }
    Ok(())
}
