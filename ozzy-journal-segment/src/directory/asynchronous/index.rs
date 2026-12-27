use super::{DirectoryError, Journal, SegmentReference};
use crate::index_builder::asynchronous::{self, Builder, IndexStages, Limits, Sealing, Staged};
use crate::room::StepError as _;
use crate::{
    IndexBuildError, IndexBuildLimits, IndexLimits, IndexSource, SegmentIndex, segment_index_name,
};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::rc::Rc;
use std::task::{Poll, Waker};

/// What index builds and snapshots reuse across calls.
#[derive(Debug, Default)]
pub(super) struct Cache {
    pub(super) validated: std::rc::Rc<ValidatedIndexes>,
    /// Validated active-segment prefix reused by the next built snapshot.
    active_prefix: Option<Box<crate::active_index::ActivePrefix>>,
}

impl Cache {
    /// Take the saved active-segment prefix for one snapshot build.
    pub(super) fn take_prefix(&mut self) -> Option<crate::active_index::ActivePrefix> {
        self.active_prefix.take().map(|prefix| *prefix)
    }

    /// Save the prefix the next snapshot build reuses.
    pub(super) fn keep_prefix(&mut self, prefix: Option<crate::active_index::ActivePrefix>) {
        self.active_prefix = prefix.map(Box::new);
    }

    /// The active segment changed, so its saved prefix no longer applies.
    pub(super) fn forget_active(&mut self) {
        self.active_prefix = None;
    }
}

/// Sealed indexes this owner validated, and the detached build running beside
/// it. A build holds these so a snapshot can wait for it and use its result.
#[derive(Debug, Default)]
pub(super) struct ValidatedIndexes {
    validated: RefCell<BTreeMap<u64, IndexSource>>,
    running: Cell<Option<IndexSource>>,
    waiter: RefCell<Option<Waker>>,
}

impl ValidatedIndexes {
    /// Whether this owner validated exactly `source`.
    pub(super) fn holds(&self, source: IndexSource) -> bool {
        self.validated.borrow().get(&source.segment_id) == Some(&source)
    }

    pub(super) fn record(&self, source: IndexSource) {
        self.validated
            .borrow_mut()
            .insert(source.segment_id, source);
    }

    pub(super) fn forget(&self, segment: u64) {
        self.validated.borrow_mut().remove(&segment);
    }

    pub(super) fn retain(&self, mut selected: impl FnMut(u64) -> bool) {
        self.validated.borrow_mut().retain(|&id, _| selected(id));
    }

    /// Wait until no detached build of `source` is running. One snapshot at a
    /// time waits, since it holds the journal.
    pub(super) async fn build_finished(&self, source: IndexSource) {
        std::future::poll_fn(|cx| {
            if self.running.get() == Some(source) {
                self.waiter.replace(Some(cx.waker().clone()));
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
    }
}

/// Marks a prepared build as running until it finishes or is dropped.
#[derive(Debug)]
struct RunningBuild(Rc<ValidatedIndexes>);

impl Drop for RunningBuild {
    fn drop(&mut self) {
        self.0.running.set(None);
        if let Some(waiter) = self.0.waiter.take() {
            waiter.wake();
        }
    }
}

impl Journal {
    pub(super) fn index_source(
        &self,
        id: u64,
    ) -> Result<(SegmentReference, IndexSource), DirectoryError> {
        let at = self
            .manifest
            .segments
            .binary_search_by_key(&id, |reference| reference.segment_id)
            .map_err(|_| DirectoryError::SegmentNotSealed(id))?;
        let reference = self.manifest.segments[at];
        let successor = self
            .manifest
            .segments
            .get(at + 1)
            .ok_or(DirectoryError::SegmentNotSealed(id))?;
        let source = crate::directory::sealed_source(
            self.manifest.identity.group_id,
            &reference,
            successor,
        )?;
        Ok((reference, source))
    }

    /// Open a derived index bound to an exact selected sealed segment.
    pub async fn open_sealed_index(
        &self,
        segment: u64,
        limits: IndexLimits,
    ) -> Result<SegmentIndex, DirectoryError> {
        self.healthy()?;
        let (_, source) = self.index_source(segment)?;
        Ok(asynchronous::open(
            &self.access,
            self.root().join("indexes").join(segment_index_name(source)),
            source,
            limits,
            self.limits.io.chunk_bytes,
        )
        .await?)
    }

    /// Build a source-bound disposable index with bounded sort/merge staging.
    /// Index files are not synced, so a crash can tear one: a corrupt existing
    /// file is replaced as `repair_sealed_index` would, after the segment
    /// validates.
    pub async fn build_sealed_index(
        &mut self,
        segment: u64,
        limits: IndexBuildLimits,
    ) -> Result<SegmentIndex, DirectoryError> {
        self.index_build(segment, limits, false).await
    }

    /// Only a corrupt derived index may be removed. Validate authoritative
    /// segment bytes before touching its index, then rebuild through file jobs.
    pub async fn repair_sealed_index(
        &mut self,
        segment: u64,
        limits: IndexBuildLimits,
    ) -> Result<SegmentIndex, DirectoryError> {
        self.index_build(segment, limits, true).await
    }

    async fn index_build(
        &mut self,
        segment: u64,
        limits: IndexBuildLimits,
        repair: bool,
    ) -> Result<SegmentIndex, DirectoryError> {
        self.healthy()?;
        let (reference, source) = self.index_source(segment)?;
        let scope = self.group_scope(reference)?;
        self.run.interrupted = true;
        let built = Box::pin(build(scope, self.index_builder(), source, limits, repair)).await;
        // A build without room took its files back, and none of it runs.
        self.run.interrupted = matches!(&built, Err(error) if error.no_room().is_none());
        built
    }

    pub(crate) fn index_builder(&self) -> Builder {
        Builder {
            access: self.access.bulk(),
            root: self.root().to_path_buf(),
            io: Limits {
                chunk_bytes: self.limits.io.chunk_bytes,
                directory_entries: self.limits.directory_entries,
                directory_name_bytes: self.limits.directory_name_bytes,
            },
            operations: self.limits.operations,
        }
    }

    /// The oldest sealed segment this owner has not validated, as a detached
    /// index build, which records its result. The caller runs one at a time,
    /// and a snapshot build waits for it, so it must be running beside them.
    /// A segment `stages` staged while this owner wrote it builds from those
    /// rows, and one still flushing waits for that job. Its file counts as
    /// validated: this owner wrote it.
    pub fn prepare_index_job(
        &self,
        limits: IndexBuildLimits,
        stages: &mut IndexStages,
    ) -> Result<Option<IndexJob>, DirectoryError> {
        self.healthy()?;
        for pair in self.manifest.segments.windows(2) {
            let source = crate::directory::sealed_source(
                self.manifest.identity.group_id,
                &pair[0],
                &pair[1],
            )?;
            if self.run.indexes.validated.holds(source) {
                continue;
            }
            let rows = match stages.take_sealed(source) {
                Sealing::Staged(rows) => Some(rows),
                Sealing::Busy => return Ok(None),
                Sealing::Absent => None,
            };
            self.run.indexes.validated.running.set(Some(source));
            return Ok(Some(IndexJob {
                scope: self.group_scope(pair[0])?,
                builder: self.index_builder(),
                source,
                limits,
                running: RunningBuild(self.run.indexes.validated.clone()),
                staged: rows,
            }));
        }
        Ok(None)
    }
}

/// A detached build of one sealed segment's index. It reads only immutable
/// sealed bytes, or rows staged while the segment was written, and writes
/// derived files, so writes continue beside it.
#[derive(Debug)]
pub struct IndexJob {
    scope: super::groups::GroupScope,
    builder: Builder,
    source: IndexSource,
    limits: IndexBuildLimits,
    running: RunningBuild,
    staged: Option<Staged>,
}

/// The outcome of an `IndexJob`.
#[derive(Debug)]
pub struct BuiltIndex {
    failure: Option<crate::DirectoryError>,
}

impl BuiltIndex {
    /// Whether the index was built or validated.
    pub const fn valid(&self) -> bool {
        self.failure.is_none()
    }

    /// Why the build failed.
    pub const fn failure(&self) -> Option<&crate::DirectoryError> {
        self.failure.as_ref()
    }
}

impl IndexJob {
    /// Build, or validate and reuse, the index. A failure publishes nothing.
    pub async fn run(self) -> BuiltIndex {
        let built = match self.staged {
            Some(staged) => {
                Box::pin(self.builder.finish_staged(staged, self.source, self.limits)).await
            }
            None => build(self.scope, self.builder, self.source, self.limits, false).await,
        };
        let failure = built.err();
        if failure.is_none() {
            self.running.0.record(self.source);
        }
        BuiltIndex { failure }
    }
}

/// Validate the immutable segment once: before reuse or repair, or
/// by the build itself, which checks every group and the segment end before
/// it publishes.
pub(super) async fn build(
    scope: super::groups::GroupScope,
    builder: Builder,
    source: IndexSource,
    limits: IndexBuildLimits,
    repair: bool,
) -> Result<SegmentIndex, DirectoryError> {
    let mut repair = repair;
    let reused = if repair {
        None
    } else {
        match builder.reuse_existing(source, limits).await {
            Ok(reused) => reused,
            Err(DirectoryError::Index(
                IndexBuildError::File(_) | IndexBuildError::SourceMismatch,
            )) => {
                // A crash tore the unsynced file: validate the segment, then
                // replace it.
                repair = true;
                None
            }
            Err(error) => return Err(error),
        }
    };
    if repair || reused.is_some() {
        let mut validated = scope.clone().open(None).await?;
        while validated.next().await?.is_some() {}
        validated.finish().await?;
    }
    if let Some(index) = reused {
        return Ok(index);
    }
    // Boxed: index builds run deep inside snapshot and startup futures.
    let groups = scope.open(None).await?;
    Box::pin(builder.build(groups, source, limits, repair)).await
}
