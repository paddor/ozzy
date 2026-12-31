//! Index rows of the active segment, derived as its operations are written.
//! Full buffers spill to sorted runs in jobs beside later writes, so the
//! index of a sealed segment merges a few runs instead of reading it again.

use super::{Builder, Workspace};
use crate::index_builder::{
    IndexBuildError, IndexBuildLimits, PendingRuns, StagedBytes, derived_entry_bytes,
};
use crate::{
    DerivedIndexEntries, IndexSource, OperationLocation, PreparedOperationRecords, SealedSegment,
    derive_located_entries,
};
use ozzy_journal::operation::{Digest, OperationLimits};
use ozzy_journal::progress::JournalGeneration;
use std::collections::VecDeque;

/// Rows and run files staged for one segment.
#[derive(Debug)]
pub(crate) struct Runs {
    segment_id: u64,
    pub(super) pending: PendingRuns,
    workspace: Option<Workspace>,
}

impl Runs {
    /// The staging workspace, created by the first flush.
    pub(super) async fn workspace(
        &mut self,
        builder: &Builder,
    ) -> Result<&mut Workspace, IndexBuildError> {
        if self.workspace.is_none() {
            self.workspace = Some(
                Workspace::create(
                    builder.access.clone(),
                    builder.root.join("staging"),
                    self.segment_id,
                    builder.io,
                )
                .await?,
            );
        }
        self.workspace.as_mut().ok_or(IndexBuildError::InvalidRun)
    }

    async fn flush(&mut self, builder: &Builder) -> Result<(), IndexBuildError> {
        self.workspace(builder).await?;
        let Self {
            pending, workspace, ..
        } = self;
        let workspace = workspace.as_mut().ok_or(IndexBuildError::InvalidRun)?;
        pending.flush_async(workspace).await
    }

    /// Close and remove every staged file. A failure leaves them for the
    /// staging cleanup of the next opening.
    async fn discard(self) -> Result<(), IndexBuildError> {
        let Some(workspace) = self.workspace else {
            return Ok(());
        };
        self.pending.batch_run.finish(&workspace.access).await?;
        self.pending.location_run.finish(&workspace.access).await?;
        self.pending.filter_run.finish(&workspace.access).await?;
        workspace.cleanup().await
    }

    pub(super) fn into_parts(self) -> (PendingRuns, Option<Workspace>) {
        (self.pending, self.workspace)
    }
}

/// What the index job of a sealed segment finishes from.
#[derive(Debug)]
pub(crate) struct Staged {
    pub(super) runs: Box<Runs>,
    /// Rows still waiting for buffer room, oldest first.
    pub(super) waiting: VecDeque<DerivedIndexEntries>,
}

/// One segment's staging: which operations it holds, and its rows.
#[derive(Debug)]
struct Stage {
    generation: JournalGeneration,
    segment_id: u64,
    first_op_number: u64,
    next_op_number: u64,
    last_digest: Option<Digest>,
    /// What the manifest recorded when the segment was sealed.
    sealed: Option<SealedSegment>,
    /// `None` while a flush holds them.
    runs: Option<Box<Runs>>,
    /// Rows derived while the buffer was full, oldest first.
    waiting: VecDeque<DerivedIndexEntries>,
    waiting_bytes: usize,
}

impl Stage {
    /// Stage rows of `locations`, which must continue this stage's operations
    /// in this writer incarnation.
    fn write(
        &mut self,
        generation: JournalGeneration,
        written: (&[OperationLocation], &[PreparedOperationRecords]),
        operations: OperationLimits,
        max_waiting: usize,
    ) -> Result<(), IndexBuildError> {
        let (locations, records) = written;
        if generation != self.generation || locations.len() != records.len() {
            return Err(IndexBuildError::SourceMismatch);
        }
        for (location, record) in locations.iter().zip(records) {
            if location.segment_id != self.segment_id || location.op_number != self.next_op_number {
                return Err(IndexBuildError::SourceMismatch);
            }
            let derived =
                derive_located_entries(record.kind(), record.body(), *location, operations)?;
            self.push(derived, max_waiting)?;
            self.next_op_number = self
                .next_op_number
                .checked_add(1)
                .ok_or(IndexBuildError::SourceMismatch)?;
            self.last_digest = Some(location.operation_digest);
        }
        Ok(())
    }

    /// Buffer `derived`, or queue it behind a full or flushing buffer.
    fn push(
        &mut self,
        derived: DerivedIndexEntries,
        max_waiting: usize,
    ) -> Result<(), IndexBuildError> {
        if self.waiting.is_empty()
            && let Some(runs) = self.runs.as_mut()
            && !runs.pending.requires_flush(&derived)?
        {
            return runs.pending.buffer(derived);
        }
        let bytes = derived_entry_bytes(&derived)?;
        let waiting = self
            .waiting_bytes
            .checked_add(bytes)
            .filter(|total| *total <= max_waiting)
            .ok_or(IndexBuildError::StagingBehind { limit: max_waiting })?;
        self.waiting_bytes = waiting;
        self.waiting.push_back(derived);
        Ok(())
    }

    /// Move waiting rows into the buffer while they fit.
    fn refill(&mut self) -> Result<(), IndexBuildError> {
        let Some(runs) = self.runs.as_mut() else {
            return Ok(());
        };
        while let Some(derived) = self.waiting.front() {
            if runs.pending.requires_flush(derived)? {
                break;
            }
            let bytes = derived_entry_bytes(derived)?;
            if let Some(derived) = self.waiting.pop_front() {
                runs.pending.buffer(derived)?;
                self.waiting_bytes -= bytes;
            }
        }
        Ok(())
    }

    /// Whether it holds exactly the operations of sealed `source`.
    fn seals(&self, source: IndexSource) -> bool {
        self.segment_id == source.segment_id
            && self.first_op_number == source.first_op_number
            && source.last_op_number.checked_add(1) == Some(self.next_op_number)
            && self.last_digest == Some(source.last_operation_digest)
            && self.sealed.is_some_and(|sealed| {
                sealed.valid_bytes == source.valid_bytes && sealed.digest == source.segment_digest
            })
    }
}

/// Write-time index staging of one journal owner: the active segment, the
/// newest sealed segment until its index job takes it, and abandoned run
/// files still to remove. One flush or removal job runs at a time.
#[derive(Debug, Default)]
pub struct IndexStages {
    builder: Option<Builder>,
    limits: Option<IndexBuildLimits>,
    active: Option<Stage>,
    sealed: Option<Stage>,
    abandoned: Vec<Runs>,
    running: bool,
}

/// How a sealed segment's index job relates to the staged rows.
#[derive(Debug)]
pub(crate) enum Sealing {
    /// Build from these staged rows.
    Staged(Staged),
    /// Its rows are flushing; ask again after that job.
    Busy,
    /// Nothing staged covers it; read the sealed file.
    Absent,
}

impl IndexStages {
    /// The active segment of `journal` was sealed. Its rows wait for its index
    /// job; an older stage still waiting is abandoned, and its index builds
    /// from the sealed file.
    pub fn rolled(&mut self, journal: &crate::GroupJournal) {
        if let Some(older) = self.sealed.take() {
            self.abandon(older);
        }
        self.sealed = self.active.take().map(|mut stage| {
            stage.sealed = journal
                .manifest()
                .segments
                .iter()
                .find(|reference| reference.segment_id == stage.segment_id)
                .and_then(|reference| reference.sealed);
            stage
        });
    }

    /// Follow the active segment of `journal` to a new writer that continues
    /// it. A stage of other operations is abandoned with the next write.
    pub fn rebind(&mut self, journal: &crate::GroupJournal) {
        let written = journal.writer().written_position();
        if let Some(stage) = &mut self.active
            && stage.segment_id == journal.writer().header().segment_id()
            && stage.next_op_number == written.next_chain().next_op_number()
            && stage.last_digest == Some(written.next_chain().previous_digest())
        {
            stage.generation = written.generation();
        }
    }

    /// Stage rows of operations written to the active segment. A stage starts
    /// with a segment's first operation; operations it cannot stage in order
    /// abandon it. Returns the reason when this call abandoned it.
    pub fn written(
        &mut self,
        journal: &crate::GroupJournal,
        locations: &[OperationLocation],
        records: &[PreparedOperationRecords],
        limits: IndexBuildLimits,
    ) -> Option<IndexBuildError> {
        if self.active.is_none() {
            self.start(journal, locations.first()?, limits);
        }
        let (Some(stage), Some(builder), Some(limits)) =
            (self.active.as_mut(), self.builder.as_ref(), self.limits)
        else {
            return None;
        };
        let generation = journal.writer().written_position().generation();
        let failure = stage
            .write(
                generation,
                (locations, records),
                builder.operations,
                limits.max_entry_buffer_bytes,
            )
            .err()?;
        if let Some(stage) = self.active.take() {
            self.abandon(stage);
        }
        Some(failure)
    }

    /// Stage the active segment of `journal` when `first` is its first
    /// operation.
    fn start(
        &mut self,
        journal: &crate::GroupJournal,
        first: &OperationLocation,
        limits: IndexBuildLimits,
    ) {
        let starts = journal.manifest().segments.last().is_some_and(|active| {
            active.sealed.is_none()
                && active.segment_id == first.segment_id
                && active.first_chain.next_op_number() == first.op_number
        });
        if !starts {
            return;
        }
        let builder = journal.index_builder();
        if builder.check(limits).is_err() {
            return;
        }
        self.active = Some(Stage {
            generation: journal.writer().written_position().generation(),
            segment_id: first.segment_id,
            first_op_number: first.op_number,
            next_op_number: first.op_number,
            last_digest: None,
            sealed: None,
            runs: Some(Box::new(Runs {
                segment_id: first.segment_id,
                pending: PendingRuns::new(
                    first.op_number,
                    StagedBytes::new(limits.max_entry_buffer_bytes)
                        .with_share(journal.manifest().identity.group_id.as_bytes()[14]),
                    limits.max_run_files,
                    limits.max_merge_fan_in,
                    limits.file,
                ),
                workspace: None,
            })),
            waiting: VecDeque::new(),
            waiting_bytes: 0,
        });
        self.builder = Some(builder);
        self.limits = Some(limits);
    }

    /// Abandon every stage, as when the journal's history is replaced.
    pub fn reset(&mut self) {
        for stage in [self.active.take(), self.sealed.take()]
            .into_iter()
            .flatten()
        {
            self.abandon(stage);
        }
    }

    fn abandon(&mut self, stage: Stage) {
        self.abandoned.extend(stage.runs.map(|runs| *runs));
    }

    /// The next flush of a full buffer, or removal of abandoned files.
    pub fn take_work(&mut self) -> Option<StageWork> {
        if self.running {
            return None;
        }
        let builder = self.builder.as_ref()?;
        let work = if let Some(runs) = self.abandoned.pop() {
            Work::Discard(Box::new(runs))
        } else {
            let stage = self.active.as_mut()?;
            if stage.waiting.is_empty() {
                return None;
            }
            Work::Flush(stage.runs.take()?)
        };
        self.running = true;
        Some(StageWork {
            builder: builder.clone(),
            work,
        })
    }

    /// Install a finished job. Returns the reason when a failed flush
    /// abandoned its stage.
    pub fn complete_work(&mut self, done: StagedWork) -> Option<IndexBuildError> {
        self.running = false;
        let (runs, result) = done.flushed?;
        let slot = [&mut self.active, &mut self.sealed]
            .into_iter()
            .find(|slot| {
                slot.as_ref().is_some_and(|stage| {
                    stage.segment_id == runs.segment_id && stage.runs.is_none()
                })
            });
        let Some(slot) = slot else {
            self.abandoned.push(*runs);
            return None;
        };
        let failure = match result {
            Ok(()) => {
                let stage = slot.as_mut()?;
                stage.runs = Some(runs);
                stage.refill().err()?
            }
            Err(failure) => {
                self.abandoned.push(*runs);
                failure
            }
        };
        if let Some(stage) = slot.take() {
            self.abandon(stage);
        }
        Some(failure)
    }

    /// The staged rows of sealed `source`, for its index job.
    pub(crate) fn take_sealed(&mut self, source: IndexSource) -> Sealing {
        let Some(stage) = self.sealed.as_ref() else {
            return Sealing::Absent;
        };
        if stage.segment_id != source.segment_id {
            return Sealing::Absent;
        }
        if stage.runs.is_none() {
            return Sealing::Busy;
        }
        let Some(stage) = self.sealed.take() else {
            return Sealing::Absent;
        };
        if !stage.seals(source) {
            self.abandon(stage);
            return Sealing::Absent;
        }
        match stage.runs {
            Some(runs) => Sealing::Staged(Staged {
                runs,
                waiting: stage.waiting,
            }),
            None => Sealing::Absent,
        }
    }
}

#[derive(Debug)]
enum Work {
    Flush(Box<Runs>),
    Discard(Box<Runs>),
}

/// A detached flush of a full staging buffer, or removal of abandoned files.
/// It touches only staging files, so writes continue beside it.
#[derive(Debug)]
pub struct StageWork {
    builder: Builder,
    work: Work,
}

/// The outcome of a `StageWork`.
#[derive(Debug)]
pub struct StagedWork {
    flushed: Option<(Box<Runs>, Result<(), IndexBuildError>)>,
}

impl StageWork {
    /// Flush or remove. A failed removal leaves files for the next opening.
    pub async fn run(self) -> StagedWork {
        match self.work {
            Work::Flush(mut runs) => {
                let result = Box::pin(runs.flush(&self.builder)).await;
                StagedWork {
                    flushed: Some((runs, result)),
                }
            }
            Work::Discard(runs) => {
                let _ = Box::pin(runs.discard()).await;
                StagedWork { flushed: None }
            }
        }
    }
}
