//! Publishing a staged replacement: everything that needs space first, then
//! the one rename that selects it.

use super::super::index::build;
use super::super::metadata::{Published, successor};
use super::super::opening::{remove_staged_directory, validate_headers};
use super::{CanonicalCheckpointImport, Error, Installer, Journal, State};
use crate::checkpoint::asynchronous::Checkpoint;
use crate::directory::sealed_source;
use crate::metadata::position_before;
use crate::retention::CheckpointLease;
use crate::{
    CheckpointReference, DirectoryError, IndexBuildLimits, Manifest, NoRoom, SegmentReference,
    async_metadata,
};
use std::{io, path::PathBuf};

/// Manifests, a CURRENT temporary, and a checkpoint that nothing selects.
#[derive(Debug, Default)]
pub(in super::super) struct Unselected {
    /// The directory an imported checkpoint is copied into.
    staged: Option<PathBuf>,
}

impl Unselected {
    /// Remove them, once no lease holds the checkpoint any more. Without a
    /// checkpoint a cleanup capture may work beside this.
    pub(in super::super) async fn remove(
        self,
        journal: &mut Journal,
    ) -> Result<(), DirectoryError> {
        journal.begin_exclusive(1).await?;
        if let Some(path) = self.staged {
            let listing = journal.limits.listing();
            match remove_staged_directory(&journal.access, path, listing).await {
                // It already had its name in `checkpoints/`.
                Err(DirectoryError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {}
                removed => removed?,
            }
            let staging = journal.root().join("staging");
            journal.access.sync_removals(staging).await?;
            journal.reclaim().all_checkpoints().await?;
        }
        journal.reclaim().newer().all_metadata(None).await
    }
}

/// A replacement that only its rename is missing for, and the checkpoint it
/// brings.
struct Selection {
    published: Published,
    imported: Option<Imported>,
}

/// A checkpoint nothing selects yet, protected from cleanup until this drops.
struct Imported {
    /// The unselected manifest it was made from.
    source: Manifest,
    checkpoint: Checkpoint,
    _lease: CheckpointLease,
}

/// The sealed ones of `segments` that `journal` does not select, each with the
/// one after it.
pub(super) fn sealed_and_staged<'a>(
    journal: &'a Journal,
    segments: &'a [SegmentReference],
) -> impl Iterator<Item = &'a [SegmentReference]> {
    let selected = &journal.manifest.segments;
    segments
        .windows(2)
        .filter(|pair| !selected.contains(&pair[0]))
}

impl CanonicalCheckpointImport<'_> {
    /// Publish `source` and the received image as its checkpoint.
    async fn publish(
        &self,
        journal: &Journal,
        directory: &mut async_metadata::Directory,
        source: Manifest,
        staged: &mut Option<PathBuf>,
    ) -> Result<Imported, Error> {
        let limits = journal.limits.metadata;
        let (source, digest) = directory
            .publish_manifest(&journal.manifest, source, limits)
            .await?;
        let lease = journal
            .run
            .pins
            .acquire_checkpoint_lease(self.id, source.generation, journal.group_lock()?)
            .map_err(DirectoryError::from)?;
        Ok(Imported {
            checkpoint: self.build(journal, &source, digest, staged).await?,
            source,
            _lease: lease,
        })
    }
}

impl Installer {
    /// Build the indexes of the staged segments, which the new log needs
    /// before anything can read it. An index can take as much space as its
    /// segment, and once the log is selected there is no way back. After lack
    /// of room only [`Self::abort`] is left.
    pub async fn build_indexes(
        &mut self,
        limits: IndexBuildLimits,
    ) -> Result<Result<(), NoRoom>, Error> {
        self.healthy()?;
        self.state = State::Faulted;
        let built = self.index_staged(limits).await;
        self.settle(built)
    }

    async fn index_staged(&mut self, limits: IndexBuildLimits) -> Result<(), Error> {
        let journal = &self.journal;
        let group = journal.manifest.identity.group_id;
        for pair in sealed_and_staged(journal, &self.segments) {
            let source = sealed_source(group, &pair[0], &pair[1])?;
            let before = self.staged_bytes;
            self.staged_bytes = before.saturating_add(source.valid_bytes);
            // Nobody knows its size yet. One index may take from the reserve.
            self.reserve
                .claim(&journal.access, journal.root(), 0)
                .await?;
            let scope = journal
                .sealed_scope(pair[0], &pair[1])?
                .promising(self.request.replacement.promised_view);
            let builder = journal.index_builder();
            let index = Box::pin(build(scope, builder, source, limits, false)).await?;
            self.staged_bytes = before.saturating_add(index.file_bytes());
            journal.run.indexes.validated.record(source);
        }
        Ok(())
    }

    /// Sync all staged files, then publish the exact accepted/committed anchors
    /// and hard state together. Lack of room leaves an installer that can only
    /// be aborted. An uncertain error consumes the ownership.
    pub async fn finish(self) -> Result<Result<Journal, NoRoom<Box<Self>>>, Error> {
        if self.checkpoint_position.is_some() {
            return Err(Error::IncompleteSuffix);
        }
        Box::pin(self.finish_selection(None)).await
    }

    pub(super) async fn finish_selection(
        mut self,
        import: Option<CanonicalCheckpointImport<'_>>,
    ) -> Result<Result<Journal, NoRoom<Box<Self>>>, Error> {
        self.healthy()?;
        if position_before(self.staged_end())? != self.request.accepted || !self.committed_seen {
            return Err(Error::IncompleteSuffix);
        }
        self.journal.validate_authority_files().await?;
        self.state = State::Faulted;
        let published = self.publish(import).await;
        let Selection {
            published,
            imported,
        } = match self.settle(published)? {
            Ok(selection) => selection,
            Err(full) => return Ok(Err(full.leaving(Box::new(self)))),
        };
        published.install(&mut self.journal).await?;
        if let Some(imported) = imported {
            self.journal.checkpoint = Some(imported.checkpoint);
        }
        // The reserve served the staged copy. A writer in service holds none.
        self.writer.release_encode_buffer();
        let old = std::mem::replace(&mut self.journal.writer, self.writer);
        old.close().await?;
        Ok(Ok(self.journal))
    }

    /// Make the staged log durable and publish what selects it, up to the
    /// rename itself.
    async fn publish(
        &mut self,
        import: Option<CanonicalCheckpointImport<'_>>,
    ) -> Result<Selection, Error> {
        self.writer
            .sync_through(self.writer.written_position())
            .await?;
        let journal = &self.journal;
        journal
            .access
            .sync_directory(journal.root().join("segments"))
            .await?;
        let mut next = successor(&journal.manifest)?;
        next.promised_view = self.request.replacement.promised_view;
        next.last_normal_view = self.request.replacement.last_normal_view;
        next.accepted = self.request.accepted;
        next.committed = self.request.replacement.committed;
        next.segments.clone_from(&self.segments);
        // A failure fences this handle, not the one an abort goes on with.
        let mut directory = journal.directory.detached_publication()?;
        let unselected = self.unselected.insert(Unselected::default());
        let limits = journal.limits;
        let imported = match import {
            Some(import) => {
                let bytes = import.image.state_bytes();
                self.reserve
                    .claim(&journal.access, journal.root(), bytes)
                    .await?;
                let source = Manifest {
                    committed: import.position,
                    checkpoint: None,
                    ..next.clone()
                };
                let staged = &mut unselected.staged;
                let imported = import
                    .publish(journal, &mut directory, source, staged)
                    .await?;
                next = successor(&imported.source)?;
                next.committed = self.request.replacement.committed;
                next.checkpoint = Some(CheckpointReference {
                    checkpoint_id: import.id,
                    position: import.position,
                    manifest_digest: imported.checkpoint.digest,
                });
                Some(imported)
            }
            None => None,
        };
        let selected = &journal.manifest;
        validate_headers(
            &journal.access,
            journal.root(),
            &next,
            &selected.segments,
            limits,
        )
        .await?;
        let previous = imported.as_ref().map_or(selected, |found| &found.source);
        let published = Published::new(&mut directory, previous, next, limits.metadata).await?;
        Ok(Selection {
            published,
            imported,
        })
    }
}
