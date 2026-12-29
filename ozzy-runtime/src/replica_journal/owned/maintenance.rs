//! Explicit maintenance turns, with no timer or execution thread of their own.

use super::{JournalError, OwnedJournal, check::Check};
use ozzy_journal_segment::{GroupJournal, HistoryError};
use ozzy_replication::driver::ValidationTicket;

/// One cleanup class per turn. Listing bounds remain part of `OwnedConfig`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageCleanup {
    /// Derived indexes whose source segment is no longer selected or protected.
    Indexes,
    /// Unselected segment generations and their disposable indexes.
    Segments,
    /// Unselected checkpoint directories, excluding protected build results.
    Checkpoints,
    /// Old manifests and recognized temporary publication files.
    Metadata,
}

/// Exact completed cleanup diagnostics, never replication or deletion authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CleanedStorage {
    /// Driver image that authorized the maintenance turn.
    pub ticket: ValidationTicket,
    /// Cleanup class executed.
    pub kind: StorageCleanup,
    /// Source objects removed. A segment or checkpoint can include several files.
    pub removed_objects: usize,
    /// All physical bytes removed, including derived child files.
    pub reclaimed_bytes: u64,
    /// Unselected segments kept by live deletion protection, excluding a
    /// prepared successor. A later turn retries them.
    pub pinned_segment_ids: Vec<u64>,
    /// Unselected checkpoints kept by live build or read protection.
    pub pinned_checkpoint_ids: Vec<ozzy_proto::CheckpointId>,
}

impl OwnedJournal {
    /// The storage check, and the journal it reads.
    pub(in crate::replica_journal) fn storage_check(
        &mut self,
    ) -> Result<(&mut Check, &GroupJournal), JournalError> {
        self.healthy()?;
        Ok((&mut self.check, self.journal.readable()?))
    }

    /// Reclaim one explicitly bounded class while holding exclusive journal
    /// mutation ownership. Other actors keep running; captured readers protect
    /// exact generations. Failed/canceled cleanup requires this owner's reopen.
    pub async fn cleanup_storage(
        &mut self,
        ticket: ValidationTicket,
        kind: StorageCleanup,
        max_objects: usize,
    ) -> Result<CleanedStorage, JournalError> {
        self.healthy()?;
        self.active(ticket)?;
        if max_objects == 0 {
            return Err(HistoryError::Capacity.into());
        }
        self.journal.ready()?;
        drop_held_indexes(&mut self.held);
        // A store that wants no spare yet keeps no retired segment as one.
        let discard = !self.spare_due(self.journal.ready()?);
        self.faulted = true;
        let journal = self.journal.ready_mut()?;
        journal.discard_retired(discard);
        let (mut pinned_segment_ids, mut pinned_checkpoint_ids) = (Vec::new(), Vec::new());
        let (removed_objects, reclaimed_bytes) = match kind {
            StorageCleanup::Indexes => {
                let result = journal.reclaim_unreferenced_indexes(max_objects).await?;
                (result.removed_files, result.reclaimed_bytes)
            }
            StorageCleanup::Segments => {
                let result = journal.reclaim_unreferenced_segments(max_objects).await?;
                // A retired segment may have replaced the spare.
                self.space.spare.changed();
                // A prepared successor stays pinned until its roll selects it.
                let active = journal
                    .manifest()
                    .segments
                    .last()
                    .map_or(0, |reference| reference.segment_id);
                pinned_segment_ids = result.pinned_segment_ids;
                pinned_segment_ids.retain(|id| *id < active);
                (result.removed_files, result.reclaimed_bytes)
            }
            StorageCleanup::Checkpoints => {
                let result = journal
                    .reclaim_unreferenced_checkpoints(max_objects)
                    .await?;
                pinned_checkpoint_ids = result.pinned_checkpoint_ids;
                (result.removed_checkpoint_ids.len(), result.reclaimed_bytes)
            }
            StorageCleanup::Metadata => {
                let result = journal.reclaim_unreferenced_metadata(max_objects).await?;
                (
                    result.removed_manifest_generations.len()
                        + result.removed_temporary_files.len(),
                    result.reclaimed_bytes,
                )
            }
        };
        self.faulted = false;
        self.retention.reclaimed.add(reclaimed_bytes);
        Ok(CleanedStorage {
            ticket,
            kind,
            removed_objects,
            reclaimed_bytes,
            pinned_segment_ids,
            pinned_checkpoint_ids,
        })
    }
}

/// Drop the cached release and load indexes of held records: they pin the
/// segments they were built from, which a cleanup may free. The next release
/// that needs one builds it again.
pub(super) fn drop_held_indexes(held: &mut Option<super::held::Held>) {
    if let Some(held) = held {
        held.indexes = super::held::Indexes::default();
    }
}
