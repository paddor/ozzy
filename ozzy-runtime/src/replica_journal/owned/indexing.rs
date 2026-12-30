//! Sealed-segment indexes, built beside later writes so view changes,
//! identity lookups, and refreshes find them ready instead of building them
//! while they hold the journal. Rows are staged as segments are written, so
//! the build after a roll merges staged runs instead of reading the segment.

use super::OwnedJournal;
use ozzy_journal_segment::{
    BuiltJournalIndex, GroupJournal, IndexBuildError, IndexBuildLimits, IndexStageWork,
    IndexStages, JournalIndexJob, OperationLocation, PreparedOperationRecords, StagedIndexWork,
};

#[derive(Debug, Default)]
pub(super) struct Indexing {
    running: bool,
    /// The newest selected segment when a job failed. None starts again
    /// until another segment is selected.
    failed_at: Option<u64>,
    /// Rows of the active segment and the newest sealed one.
    stages: IndexStages,
}

/// Detached index work: one sealed segment's build, or a staging flush or
/// file removal. At most one of each runs at a time.
#[derive(Debug)]
pub(in crate::replica_journal) enum IndexWork {
    Build(Box<JournalIndexJob>),
    Stage(IndexStageWork),
}

/// The outcome of an `IndexWork`.
#[derive(Debug)]
pub(in crate::replica_journal) enum IndexDone {
    Built(BuiltJournalIndex),
    Staged(StagedIndexWork),
}

impl IndexWork {
    pub(in crate::replica_journal) async fn run(self) -> IndexDone {
        match self {
            Self::Build(job) => IndexDone::Built(Box::pin(job.run()).await),
            Self::Stage(work) => IndexDone::Staged(Box::pin(work.run()).await),
        }
    }
}

impl Indexing {
    /// Drop staged rows: the journal's history is about to be replaced.
    pub(super) fn reset(&mut self) {
        self.stages.reset();
    }

    /// Stage rows of operations just written to the active segment.
    pub(super) fn written(
        &mut self,
        journal: &GroupJournal,
        locations: &[OperationLocation],
        records: &[PreparedOperationRecords],
        limits: IndexBuildLimits,
    ) {
        abandoned(self.stages.written(journal, locations, records, limits));
    }

    /// A new writer continues the active segment of `journal`.
    pub(super) fn rebind(&mut self, journal: &GroupJournal) {
        self.stages.rebind(journal);
    }

    /// The active segment of `journal` was sealed.
    pub(super) fn rolled(&mut self, journal: &GroupJournal) {
        self.stages.rolled(journal);
    }

    /// Whether a build failed and none starts until `journal` seals another
    /// segment.
    pub(super) fn stopped(&self, journal: &GroupJournal) -> bool {
        let newest = journal.manifest().segments.last();
        self.failed_at.is_some() && self.failed_at == newest.map(|it| it.segment_id)
    }

    /// The next sealed index to build of `journal`, at most one at a time.
    fn take_build(
        &mut self,
        journal: &GroupJournal,
        limits: IndexBuildLimits,
    ) -> Option<JournalIndexJob> {
        if self.running || self.stopped(journal) {
            return None;
        }
        let job = journal.prepare_index_job(limits, &mut self.stages).ok()??;
        self.running = true;
        Some(job)
    }

    /// Record a finished build. A failure publishes nothing and is no fault:
    /// the next snapshot build meets it again and fails there.
    fn built(&mut self, journal: Option<&GroupJournal>, built: &BuiltJournalIndex) {
        self.running = false;
        if let Some(failure) = built.failure() {
            crate::profiling::log(
                crate::profiling::Level::Warn,
                &format!("sealed segment index build failed: {failure}"),
            );
        }
        if !built.valid()
            && let Some(journal) = journal
        {
            self.failed_at = journal
                .manifest()
                .segments
                .last()
                .map(|reference| reference.segment_id);
        }
    }
}

/// Note a stage given up. Its segment's index then reads the sealed file.
fn abandoned(failure: Option<IndexBuildError>) {
    if let Some(failure) = failure {
        crate::profiling::log(
            crate::profiling::Level::Warn,
            &format!("index staging stopped, the sealed segment will be read: {failure}"),
        );
    }
}

impl OwnedJournal {
    /// The next staging job, or else the next sealed index build.
    pub(in crate::replica_journal) fn take_index_work(&mut self) -> Option<IndexWork> {
        if self.faulted {
            return None;
        }
        if let Some(work) = self.indexing.stages.take_work() {
            return Some(IndexWork::Stage(work));
        }
        let journal = self.journal.readable().ok()?;
        self.indexing
            .take_build(journal, self.recovery.index)
            .map(|job| IndexWork::Build(Box::new(job)))
    }

    /// Install finished index work.
    pub(in crate::replica_journal) fn complete_index_work(&mut self, done: IndexDone) {
        match done {
            IndexDone::Built(built) => {
                self.indexing.built(self.journal.readable().ok(), &built);
            }
            IndexDone::Staged(done) => abandoned(self.indexing.stages.complete_work(done)),
        }
    }
}
