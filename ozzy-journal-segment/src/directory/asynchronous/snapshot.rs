use super::{Journal, spare::discard_spare};

mod sealed;
pub use sealed::SealedSchedules;

use crate::room::room;
use crate::{
    ActiveSegmentIndex, DirectoryError, IndexBuildLimits, IndexLimits, JournalIndexBoundary,
    JournalIndexError, LogPosition, NoRoom, SegmentReference,
    active_index::ActivePrefix,
    index_catalog::asynchronous::Catalog,
    journal_index::asynchronous::{Snapshot, anchor},
};
use ozzy_io::{OpenMode, Operation};

impl Journal {
    /// Capture a deletion-protected read view using already-published indexes,
    /// within explicit bounds for the active index and the cached files. With a
    /// reusable `prefix`, validate and index only groups appended after it.
    /// Returns the new prefix when every active operation is within the
    /// boundary.
    async fn capture_index_snapshot(
        &self,
        boundary: JournalIndexBoundary,
        limits: IndexLimits,
        prefix: Option<ActivePrefix>,
    ) -> Result<(Snapshot, Option<ActivePrefix>), JournalIndexError> {
        self.healthy()?;
        let sealed = sealed_catalog(self, limits).await?;
        let through = match boundary {
            JournalIndexBoundary::Written => self.written_position()?,
            JournalIndexBoundary::Accepted => self.accepted_position()?,
            JournalIndexBoundary::Committed => self.committed_position()?,
        };
        let reference = super::active_segment(&self.manifest.segments)?;
        let active_bytes = self.writer.written_position().end_offset();
        let active_digest = self.writer.state().structural_digest();
        let prefix = prefix.filter(|prefix| prefix.reusable(through.op_number, limits));
        let groups = self
            .segment_groups_from(*reference, prefix.as_ref().map(ActivePrefix::resume))
            .await?;
        let (active, prefix) = ActiveSegmentIndex::build_groups(
            groups,
            prefix,
            through.op_number,
            self.limits.operations,
            limits,
        )
        .await?;
        let snapshot = Snapshot {
            active,
            active_bytes,
            active_digest,
            ..sealed_view(self, sealed, &self.manifest.segments, through)?
        };
        Ok((snapshot, prefix))
    }

    /// Index sources of every sealed segment, oldest first.
    pub(super) fn sealed_sources(&self) -> Result<Vec<crate::IndexSource>, DirectoryError> {
        self.manifest
            .segments
            .windows(2)
            .map(|pair| {
                crate::directory::sealed_source(self.manifest.identity.group_id, &pair[0], &pair[1])
            })
            .collect()
    }

    /// Build missing indexes and replace ones a crash tore, after their
    /// segments validate, then capture the exact requested prefix. No
    /// filesystem calls run here.
    pub async fn build_index_snapshot(
        &mut self,
        boundary: JournalIndexBoundary,
        limits: IndexBuildLimits,
    ) -> Result<Snapshot, JournalIndexError> {
        self.healthy()?;
        index_missing(self, limits).await?;
        // The prefix is taken first: a canceled or failed build rescans next time.
        let prefix = self.run.indexes.take_prefix();
        let (snapshot, prefix) = self
            .capture_index_snapshot(boundary, limits.file, prefix)
            .await?;
        self.run.indexes.keep_prefix(prefix);
        Ok(snapshot)
    }

    pub(super) async fn build_recovery_index_snapshots(
        &mut self,
        limits: IndexBuildLimits,
    ) -> Result<(Snapshot, Snapshot), JournalIndexError> {
        let accepted = self
            .build_index_snapshot(JournalIndexBoundary::Accepted, limits)
            .await?;
        let mut committed = accepted.clone();
        // Both positions belong to the same exclusively borrowed journal.
        // Every lookup filters its result through this exact logical boundary.
        committed.through = self.committed_position()?;
        Ok((committed, accepted))
    }
}

/// The view through `through` of `references`, of which `sealed` holds the
/// sealed ones. Whatever else belongs to the active segment is missing.
fn sealed_view(
    journal: &Journal,
    sealed: Catalog,
    references: &[SegmentReference],
    through: LogPosition,
) -> Result<Snapshot, DirectoryError> {
    let leases = references
        .iter()
        .map(|r| journal.run.pins.protect_prepared_segment(r.segment_id))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Snapshot {
        access: journal.access.clone(),
        root: journal.root().join("segments"),
        references: references.to_vec(),
        identity: journal.manifest.identity,
        sealed,
        active: None,
        active_bytes: 0,
        active_digest: journal.writer.state().structural_digest(),
        through,
        decode: journal.limits.decode,
        operations: journal.limits.operations,
        chunk: journal.limits.io.chunk_bytes,
        leases: leases.into(),
    })
}

async fn sealed_catalog(
    journal: &Journal,
    limits: IndexLimits,
) -> Result<Catalog, JournalIndexError> {
    Ok(Catalog::open(
        journal.access.clone(),
        journal.root().join("indexes"),
        journal.sealed_sources()?,
        limits,
        journal.limits.io.chunk_bytes,
    )
    .await?)
}

/// Build missing indexes, then capture every sealed segment. This reads their
/// indexes and nothing of the active segment.
pub async fn capture_sealed(
    journal: &mut Journal,
    limits: IndexBuildLimits,
) -> Result<Snapshot, JournalIndexError> {
    journal.healthy()?;
    index_missing(journal, limits).await?;
    let sealed = sealed_catalog(journal, limits.file).await?;
    let (active, references) = journal
        .manifest
        .segments
        .split_last()
        .ok_or(DirectoryError::MissingActiveSegment)?;
    let through = anchor(active.first_chain).unwrap_or(LogPosition::GENESIS);
    Ok(sealed_view(journal, sealed, references, through)?)
}

/// Whether every sealed segment has an index that this owner validated, so
/// capturing them builds none.
pub fn sealed_indexed(journal: &Journal) -> bool {
    journal.sealed_sources().is_ok_and(|sources| {
        sources
            .into_iter()
            .all(|source| journal.run.indexes.validated.holds(source))
    })
}

/// Drop what the next build of an index snapshot could continue from: a row for
/// each operation of the active segment. For when no build follows soon.
pub fn forget_index_prefix(journal: &mut Journal) {
    journal.run.indexes.forget_active();
}

/// Build the index of each sealed segment that `journal` selects and that has
/// none, or a torn one. A log that is about to be selected keeps some of these
/// segments and must find them indexed: from then on there is no way back.
/// Without room every segment keeps what it had.
pub async fn index_sealed(
    journal: &mut Journal,
    limits: IndexBuildLimits,
) -> Result<Result<(), NoRoom>, DirectoryError> {
    journal.healthy()?;
    room(index_missing(journal, limits).await)
}

/// As [`index_sealed`], for a journal that just opened: without room the spare
/// goes. Lack of room for all that is an error.
pub async fn index_reopened(
    journal: &mut Journal,
    limits: IndexBuildLimits,
) -> Result<(), DirectoryError> {
    let Err(full) = index_sealed(journal, limits).await? else {
        return Ok(());
    };
    if !discard_spare(journal).await? {
        return Err(full.error.into());
    }
    index_missing(journal, limits).await
}

async fn index_missing(
    journal: &mut Journal,
    limits: IndexBuildLimits,
) -> Result<(), DirectoryError> {
    let validated = journal.run.indexes.validated.clone();
    validated.retain(|id| {
        journal
            .manifest
            .segments
            .binary_search_by_key(&id, |reference| reference.segment_id)
            .is_ok()
    });
    for at in 0..journal.manifest.segments.len() - 1 {
        let id = journal.manifest.segments[at].segment_id;
        let (_, source) = journal.index_source(id)?;
        // A second build beside a running one would only slow both.
        validated.build_finished(source).await;
        if validated.holds(source) {
            // This owner already validated the immutable physical source,
            // and a capture rechecks the published index's checksum
            // and complete source binding. Only a missing index needs a build;
            // explicit repair/scrub still validate physical bytes.
            let path = journal
                .root()
                .join("indexes")
                .join(crate::segment_index_name(source));
            match journal
                .access
                .open(path, OpenMode::Read, false, false)
                .await
            {
                Ok(handle) => {
                    journal
                        .access
                        .done(Operation::Close { handle })
                        .await
                        .map_err(DirectoryError::from)?;
                    continue;
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        validated.forget(id);
        // Opening just validated the segment, so an intact index can stay.
        let opened = journal.run.indexes.take_opened(source);
        if !opened || !journal.index_builder().holds(source, limits).await {
            journal.build_sealed_index(id, limits).await?;
        }
        validated.record(source);
    }
    Ok(())
}
