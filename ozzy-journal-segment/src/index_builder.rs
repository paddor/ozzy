//! Bounded construction and crash-safe publication of derived segment indexes.

pub(crate) mod asynchronous;

use std::io;
use std::mem::size_of;
use std::path::PathBuf;

use ozzy_journal::operation::OperationLimits;
use ozzy_proto::{MessageId, Offset, OperationId, PartitionIncarnation};
use thiserror::Error;

use crate::index_file::{
    INDEX_DIGEST_START, INDEX_HASH_CONTEXT, IndexCounts, RowBase, calculate_index_layout,
    encode_index_header,
};
use crate::{
    BATCH_INDEX_ENTRY_BYTES, BatchIndexEntry, INDEX_HEADER_BYTES, IndexError, IndexFileError,
    IndexLimits, IndexSource, MESSAGE_INDEX_ENTRY_BYTES, MessageIndexEntry, MessageRow,
    OPERATION_INDEX_ENTRY_BYTES, OPERATION_LOCATION_BYTES, OffsetIndexEntry, OperationIndexEntry,
    OperationLocation, SCHEDULE_INDEX_ENTRY_BYTES, ScheduleIndexEntry, SegmentIndexView,
    derive_index_entries,
};

/// Resource bounds for one external index build.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexBuildLimits {
    /// Maximum encoded entry bytes retained between staging-run flushes.
    pub max_entry_buffer_bytes: usize,
    /// Maximum input runs opened by one merge.
    pub max_merge_fan_in: usize,
    /// Maximum staging runs one index section holds at once.
    pub max_run_files: usize,
    /// Bounds for final file counts and bytes.
    pub file: IndexLimits,
    /// Bytes of recently written operations an exclusive owner keeps in RAM
    /// for readers: compressed bodies plus record selectors. The oldest
    /// operations are evicted first and then read from their segment file.
    pub max_resident_bytes: usize,
}

impl Default for IndexBuildLimits {
    fn default() -> Self {
        Self {
            max_entry_buffer_bytes: 8 * 1024 * 1024,
            max_merge_fan_in: 16,
            max_run_files: 4096,
            file: IndexLimits::default(),
            max_resident_bytes: crate::reader::DEFAULT_RESIDENT_BYTES,
        }
    }
}

/// Fully validated immutable index loaded into one bounded byte image.
#[derive(Debug, Clone)]
pub struct SegmentIndex {
    bytes: Vec<u8>,
    source: IndexSource,
    build_memory_limit: u64,
    layout: crate::index_file::IndexLayout,
}

impl SegmentIndex {
    pub(crate) async fn from_bytes_async(
        bytes: Vec<u8>,
        expected_source: IndexSource,
        limits: IndexLimits,
    ) -> Result<Self, IndexBuildError> {
        let view = crate::index_file::decode_segment_index_async(&bytes, limits).await?;
        let (build_memory_limit, layout) = Self::checked_layout(view, expected_source, limits)?;
        Ok(Self {
            bytes,
            source: expected_source,
            build_memory_limit,
            layout,
        })
    }

    fn checked_layout(
        view: SegmentIndexView<'_>,
        expected_source: IndexSource,
        limits: IndexLimits,
    ) -> Result<(u64, crate::index_file::IndexLayout), IndexBuildError> {
        if view.source() != expected_source {
            return Err(IndexBuildError::SourceMismatch);
        }
        let counts = IndexCounts {
            batches: view.batch_count(),
            messages: view.message_count(),
            operations: view.operation_count(),
            locations: view.location_count(),
            schedules: view.schedule_count(),
        };
        Ok((
            view.build_memory_limit(),
            calculate_index_layout(counts, limits)?,
        ))
    }

    /// Exact immutable segment prefix from which this index was derived.
    pub fn source(&self) -> IndexSource {
        self.view().source()
    }

    /// Size of the index file.
    pub(crate) const fn file_bytes(&self) -> u64 {
        self.bytes.len() as u64
    }

    /// Number of batch rows.
    pub fn batch_count(&self) -> usize {
        self.view().batch_count()
    }

    /// Number of message rows, one per record.
    pub fn message_count(&self) -> usize {
        self.view().message_count()
    }

    /// Number of canonical operation-identity selectors.
    pub fn operation_count(&self) -> usize {
        self.view().operation_count()
    }

    /// Number of numeric selectors, including data and payload-free appends.
    pub fn location_count(&self) -> usize {
        self.view().location_count()
    }

    /// Number of scheduled-record rows.
    pub fn schedule_count(&self) -> usize {
        self.view().schedule_count()
    }

    /// Locate one canonical operation in constant table work.
    pub fn find_operation_number(&self, number: u64) -> Option<OperationLocation> {
        self.view().find_operation_number(number)
    }

    /// Look up an exact partition incarnation and global record offset.
    pub fn find_offset(
        &self,
        partition: PartitionIncarnation,
        offset: Offset,
    ) -> Option<OffsetIndexEntry> {
        self.view().find_offset(partition, offset)
    }

    /// Look up an exact partition incarnation and record identity.
    pub fn find_message(
        &self,
        partition: PartitionIncarnation,
        message_id: MessageId,
    ) -> Option<MessageIndexEntry> {
        self.view().find_message(partition, message_id)
    }

    /// Look up an exact canonical control-operation identity.
    pub fn find_operation(
        &self,
        operation_id: OperationId,
        through: u64,
    ) -> Option<OperationIndexEntry> {
        self.view().find_operation(operation_id, through)
    }

    /// Borrow the exact encoded physical representation.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn operation_ids(&self) -> impl ExactSizeIterator<Item = OperationId> + '_ {
        self.view().operation_ids()
    }

    pub(crate) fn view(&self) -> SegmentIndexView<'_> {
        SegmentIndexView::from_validated(
            &self.bytes,
            self.source,
            self.build_memory_limit,
            self.layout,
        )
    }
}

/// Content-bound final filename for one sealed source segment.
pub fn segment_index_name(source: IndexSource) -> String {
    format!(
        "{}-{}.idx",
        source.segment_id,
        crate::directory::hex(source.segment_digest.as_bytes())
    )
}

/// One section's staged runs, oldest first, and how many it has written.
#[derive(Debug, Default)]
struct SectionRuns {
    paths: Vec<PathBuf>,
    written: u64,
}

/// A section whose rows arrive in order: one file, extended at each flush.
#[derive(Debug, Default)]
struct OrderedRun {
    path: Option<PathBuf>,
    file: Option<ozzy_io::Handle>,
    written: u64,
    last_key: Vec<u8>,
}

/// Bytes buffered toward the next run, and the point that starts one.
#[derive(Debug, Clone, Copy)]
struct StagedBytes {
    /// Bytes the buffer holds at most.
    max: usize,
    /// Buffered bytes that start a run; at most `max`. One operation
    /// above it still buffers alone.
    flush_at: usize,
    /// Bytes buffered since the last run.
    buffered: usize,
}

impl StagedBytes {
    const fn new(max: usize) -> Self {
        Self {
            max,
            flush_at: max,
            buffered: 0,
        }
    }

    /// Start runs at `share` / 256 below the full buffer, down to three
    /// quarters of it. Under even load every partition fills its buffer at
    /// one rate, so all would write a run, and every `fan_in`th run merge
    /// megabytes, in the same moment on the same workers. Distinct shares
    /// give distinct run periods, which drift apart.
    fn with_share(mut self, share: u8) -> Self {
        self.flush_at = self.max - self.max / 4 * usize::from(share) / 256;
        self
    }

    /// Whether `bytes` more must wait for a run. One operation larger than
    /// the whole buffer fails.
    fn requires_flush(&self, bytes: usize) -> Result<bool, IndexBuildError> {
        if bytes > self.max {
            return Err(IndexBuildError::OperationExceedsBuffer {
                actual: bytes,
                limit: self.max,
            });
        }
        Ok(self.buffered != 0
            && self
                .buffered
                .checked_add(bytes)
                .is_none_or(|total| total > self.flush_at))
    }

    fn add(&mut self, bytes: usize) -> Result<(), IndexBuildError> {
        self.buffered = self
            .buffered
            .checked_add(bytes)
            .ok_or(IndexFileError::LengthOverflow)?;
        Ok(())
    }

    const fn clear(&mut self) {
        self.buffered = 0;
    }
}

/// Rows buffered for the next run of each section, and their bytes.
#[derive(Debug)]
struct StagedRows {
    bytes: StagedBytes,
    batches: Vec<BatchIndexEntry>,
    messages: Vec<MessageRow>,
    operations: Vec<OperationIndexEntry>,
    locations: Vec<OperationLocation>,
    schedules: Vec<ScheduleIndexEntry>,
}

impl StagedRows {
    const fn new(bytes: StagedBytes) -> Self {
        Self {
            bytes,
            batches: Vec::new(),
            messages: Vec::new(),
            operations: Vec::new(),
            locations: Vec::new(),
            schedules: Vec::new(),
        }
    }

    /// Buffer one operation's rows of `bytes`.
    fn push(
        &mut self,
        derived: crate::DerivedIndexEntries,
        bytes: usize,
    ) -> Result<(), IndexBuildError> {
        self.bytes.add(bytes)?;
        self.batches.extend(derived.batches);
        self.messages.extend(derived.messages);
        self.operations.extend(derived.operation);
        self.locations.push(derived.location);
        self.schedules.extend(derived.schedules);
        Ok(())
    }
}

#[derive(Debug)]
struct PendingRuns {
    staged: StagedRows,
    max_runs: usize,
    fan_in: usize,
    file_limits: IndexLimits,
    counts: IndexCounts,
    base: RowBase,
    batch_run: OrderedRun,
    message_runs: SectionRuns,
    operation_runs: SectionRuns,
    location_run: OrderedRun,
    schedule_runs: SectionRuns,
}

impl PendingRuns {
    fn new(
        first_op_number: u64,
        staged: StagedBytes,
        max_runs: usize,
        fan_in: usize,
        file_limits: IndexLimits,
    ) -> Self {
        Self {
            staged: StagedRows::new(staged),
            max_runs,
            fan_in,
            file_limits,
            counts: IndexCounts {
                batches: 0,
                messages: 0,
                operations: 0,
                locations: 0,
                schedules: 0,
            },
            base: RowBase {
                partition: None,
                first_offset: 0,
                first_op_number,
            },
            batch_run: OrderedRun::default(),
            message_runs: SectionRuns::default(),
            operation_runs: SectionRuns::default(),
            location_run: OrderedRun::default(),
            schedule_runs: SectionRuns::default(),
        }
    }

    /// Adopt the first record's partition and offset, and check that `derived`
    /// fits them. Every later row counts from these.
    fn observe_records(
        &mut self,
        derived: &crate::DerivedIndexEntries,
    ) -> Result<(), IndexBuildError> {
        if let Some(partition) = derived.partition {
            if *self.base.partition.get_or_insert(partition) != partition {
                return Err(IndexFileError::MixedPartitions.into());
            }
            if let (0, Some(first)) = (self.counts.batches, derived.batches.first()) {
                self.base.first_offset = first.first_offset.get();
            }
        }
        for message in &derived.messages {
            let delta = message.offset.get().checked_sub(self.base.first_offset);
            if delta.and_then(|delta| u32::try_from(delta).ok()).is_none() {
                return Err(IndexFileError::LengthOverflow.into());
            }
        }
        Ok(())
    }

    fn requires_flush(
        &self,
        derived: &crate::DerivedIndexEntries,
    ) -> Result<bool, IndexBuildError> {
        self.staged
            .bytes
            .requires_flush(derived_entry_bytes(derived)?)
    }

    fn buffer(&mut self, derived: crate::DerivedIndexEntries) -> Result<(), IndexBuildError> {
        let derived_bytes = derived_entry_bytes(&derived)?;
        if self.staged.bytes.requires_flush(derived_bytes)? {
            return Err(IndexBuildError::InvalidBuildLimits);
        }
        self.observe_records(&derived)?;
        let next_counts = IndexCounts {
            locations: checked_add(self.counts.locations, 1)?,
            batches: checked_add(self.counts.batches, derived.batches.len())?,
            messages: checked_add(self.counts.messages, derived.messages.len())?,
            operations: checked_add(
                self.counts.operations,
                usize::from(derived.operation.is_some()),
            )?,
            schedules: checked_add(self.counts.schedules, derived.schedules.len())?,
        };
        calculate_index_layout(next_counts, self.file_limits)?;
        self.counts = next_counts;
        self.staged.push(derived, derived_bytes)
    }
}

#[derive(Debug, Clone, Copy)]
enum RunKind {
    Batch,
    Message,
    Operation,
    Location,
    Schedule,
}

impl RunKind {
    const fn width(self) -> usize {
        match self {
            Self::Batch => BATCH_INDEX_ENTRY_BYTES,
            Self::Message => MESSAGE_INDEX_ENTRY_BYTES,
            Self::Operation => OPERATION_INDEX_ENTRY_BYTES,
            Self::Location => OPERATION_LOCATION_BYTES,
            Self::Schedule => SCHEDULE_INDEX_ENTRY_BYTES,
        }
    }

    const fn key_bytes(self) -> usize {
        match self {
            Self::Batch | Self::Location => 8,
            Self::Message => MESSAGE_INDEX_ENTRY_BYTES,
            // Operation ID, then operation number.
            Self::Operation => 24,
            Self::Schedule => 44,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Batch => "batch",
            Self::Message => "message",
            Self::Operation => "operation",
            Self::Location => "location",
            Self::Schedule => "schedule",
        }
    }
}

fn derived_entry_bytes(entries: &crate::DerivedIndexEntries) -> Result<usize, IndexBuildError> {
    entries
        .batches
        .len()
        .checked_mul(size_of::<BatchIndexEntry>())
        .and_then(|total| {
            entries
                .messages
                .len()
                .checked_mul(size_of::<MessageRow>())
                .and_then(|bytes| total.checked_add(bytes))
        })
        .and_then(|total| {
            total.checked_add(
                usize::from(entries.operation.is_some()) * size_of::<OperationIndexEntry>(),
            )
        })
        .and_then(|total| total.checked_add(size_of::<OperationLocation>()))
        .and_then(|total| {
            entries
                .schedules
                .len()
                .checked_mul(size_of::<ScheduleIndexEntry>())
                .and_then(|bytes| total.checked_add(bytes))
        })
        .ok_or_else(|| IndexFileError::LengthOverflow.into())
}

fn validate_build_limits(limits: IndexBuildLimits) -> Result<(), IndexBuildError> {
    let minimum =
        size_of::<BatchIndexEntry>() + size_of::<MessageRow>() + size_of::<OperationLocation>();
    if limits.max_entry_buffer_bytes < minimum
        || limits.max_merge_fan_in < 2
        || limits.max_run_files == 0
    {
        return Err(IndexBuildError::InvalidBuildLimits);
    }
    calculate_index_layout(
        IndexCounts {
            batches: 0,
            messages: 0,
            operations: 0,
            locations: 0,
            schedules: 0,
        },
        limits.file,
    )?;
    Ok(())
}

fn checked_add(left: usize, right: usize) -> Result<usize, IndexBuildError> {
    left.checked_add(right)
        .ok_or_else(|| IndexFileError::LengthOverflow.into())
}

/// Persistent index build, publication, or open failure.
#[derive(Debug, Error)]
pub enum IndexBuildError {
    #[error(transparent)]
    /// A physical file operation failed.
    Io(#[from] io::Error),
    #[error(transparent)]
    /// The encoded index representation is invalid.
    File(#[from] IndexFileError),
    #[error(transparent)]
    /// Canonical records could not yield a valid derived index.
    Derive(#[from] IndexError),
    #[error("index source does not match validated segment")]
    /// Index source does not match validated segment.
    SourceMismatch,
    #[error("invalid index build resource limits")]
    /// Invalid index build resource limits.
    InvalidBuildLimits,
    #[error("one operation needs {actual} index-buffer bytes; limit is {limit}")]
    /// One operation needs index-buffer bytes; limit is.
    OperationExceedsBuffer {
        #[doc = "Observed size, count, or fenced field value."]
        actual: usize,
        #[doc = "Configured maximum for the reported resource."]
        limit: usize,
    },
    #[error("staging run is empty, truncated, or has the wrong width")]
    /// Staging run is empty, truncated, or has the wrong width.
    InvalidRun,
    #[error("index build exceeded staging run limit {0}")]
    /// Index build exceeded staging run limit.
    RunLimitExceeded(usize),
    #[error("could not allocate a unique index staging workspace")]
    /// Could not allocate a unique index staging workspace.
    WorkspaceExhausted,
}
