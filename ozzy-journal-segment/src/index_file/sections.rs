//! Index file sections: counts, byte offsets, and total size.

use super::{
    BATCH_INDEX_ENTRY_BYTES, INDEX_HEADER_BYTES, IndexFileError, IndexLimits,
    OPERATION_INDEX_ENTRY_BYTES, OPERATION_LOCATION_BYTES, SCHEDULE_INDEX_ENTRY_BYTES,
    enforce_count, validate_limits,
};

/// Rows of each section.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct IndexCounts {
    pub batches: usize,
    pub operations: usize,
    pub locations: usize,
    pub schedules: usize,
    /// Bytes of all ID filters.
    pub filters: usize,
}

/// Where each section starts in the file. Batches follow the header, and the
/// filters end the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexLayout {
    pub operation_start: usize,
    pub location_start: usize,
    pub schedule_start: usize,
    pub filter_start: usize,
    pub file_bytes: usize,
}

/// An index file's sections after its header, in file order.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Sections<T> {
    pub(super) batches: T,
    pub(super) operations: T,
    pub(super) locations: T,
    pub(super) schedules: T,
    pub(super) filters: T,
}

impl IndexLayout {
    /// Section lengths after the header, in file order.
    pub(crate) fn section_lengths(&self) -> Option<[usize; 5]> {
        Some([
            self.operation_start.checked_sub(INDEX_HEADER_BYTES)?,
            self.location_start.checked_sub(self.operation_start)?,
            self.schedule_start.checked_sub(self.location_start)?,
            self.filter_start.checked_sub(self.schedule_start)?,
            self.file_bytes.checked_sub(self.filter_start)?,
        ])
    }

    /// Split a whole index file into its header and sections. `None` unless
    /// `bytes` has exactly this layout.
    pub(super) fn split<'a>(
        &self,
        bytes: &'a [u8],
    ) -> Option<(&'a [u8; INDEX_HEADER_BYTES], Sections<&'a [u8]>)> {
        let [
            batch_bytes,
            operation_bytes,
            location_bytes,
            schedule_bytes,
            filter_bytes,
        ] = self.section_lengths()?;
        let (header, rest) = bytes.split_first_chunk::<INDEX_HEADER_BYTES>()?;
        let (batches, rest) = rest.split_at_checked(batch_bytes)?;
        let (operations, rest) = rest.split_at_checked(operation_bytes)?;
        let (locations, rest) = rest.split_at_checked(location_bytes)?;
        let (schedules, filters) = rest.split_at_checked(schedule_bytes)?;
        (filters.len() == filter_bytes).then_some((
            header,
            Sections {
                batches,
                operations,
                locations,
                schedules,
                filters,
            },
        ))
    }

    /// Mutable form of [`Self::split`].
    pub(super) fn split_mut<'a>(
        &self,
        bytes: &'a mut [u8],
    ) -> Option<(&'a mut [u8; INDEX_HEADER_BYTES], Sections<&'a mut [u8]>)> {
        let [
            batch_bytes,
            operation_bytes,
            location_bytes,
            schedule_bytes,
            filter_bytes,
        ] = self.section_lengths()?;
        let (header, rest) = bytes.split_first_chunk_mut::<INDEX_HEADER_BYTES>()?;
        let (batches, rest) = rest.split_at_mut_checked(batch_bytes)?;
        let (operations, rest) = rest.split_at_mut_checked(operation_bytes)?;
        let (locations, rest) = rest.split_at_mut_checked(location_bytes)?;
        let (schedules, filters) = rest.split_at_mut_checked(schedule_bytes)?;
        (filters.len() == filter_bytes).then_some((
            header,
            Sections {
                batches,
                operations,
                locations,
                schedules,
                filters,
            },
        ))
    }
}

fn section_bytes(count: usize, width: usize) -> Result<usize, IndexFileError> {
    count
        .checked_mul(width)
        .ok_or(IndexFileError::LengthOverflow)
}

/// The layout of an index file with `counts` rows. Fails if a count or the file
/// size exceeds `limits`.
pub(crate) fn calculate_index_layout(
    counts: IndexCounts,
    limits: IndexLimits,
) -> Result<IndexLayout, IndexFileError> {
    validate_limits(limits)?;
    enforce_count("batch entries", counts.batches, limits.max_batch_entries)?;
    enforce_count(
        "operation entries",
        counts.operations,
        limits.max_operation_entries,
    )?;
    enforce_count(
        "operation locations",
        counts.locations,
        limits.max_operation_entries,
    )?;
    enforce_count(
        "schedule entries",
        counts.schedules,
        limits.max_schedule_entries,
    )?;
    let operation_start = INDEX_HEADER_BYTES
        .checked_add(section_bytes(counts.batches, BATCH_INDEX_ENTRY_BYTES)?)
        .ok_or(IndexFileError::LengthOverflow)?;
    let location_start = operation_start
        .checked_add(section_bytes(
            counts.operations,
            OPERATION_INDEX_ENTRY_BYTES,
        )?)
        .ok_or(IndexFileError::LengthOverflow)?;
    let schedule_start = location_start
        .checked_add(section_bytes(counts.locations, OPERATION_LOCATION_BYTES)?)
        .ok_or(IndexFileError::LengthOverflow)?;
    let filter_start = schedule_start
        .checked_add(section_bytes(counts.schedules, SCHEDULE_INDEX_ENTRY_BYTES)?)
        .ok_or(IndexFileError::LengthOverflow)?;
    let file_bytes = filter_start
        .checked_add(counts.filters)
        .ok_or(IndexFileError::LengthOverflow)?;
    enforce_count("index file bytes", file_bytes, limits.max_file_bytes)?;
    Ok(IndexLayout {
        operation_start,
        location_start,
        schedule_start,
        filter_start,
        file_bytes,
    })
}
