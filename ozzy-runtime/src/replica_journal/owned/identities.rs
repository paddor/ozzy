use super::{JournalError, OwnedJournal, prefix};
use ozzy_journal_segment::JournalIndexBoundary;

/// Restore what an opened or installed log has beside its canonical state.
pub(super) async fn restore_windows(owner: &mut OwnedJournal) -> Result<(), JournalError> {
    owner.restore_dedup().await?;
    owner.restore_held().await?;
    // Both continued the index that recovery built. A partition that takes few
    // control operations may never build one again.
    ozzy_journal_segment::forget_index_prefix(owner.journal.ready_mut()?);
    Ok(())
}

impl OwnedJournal {
    /// New control-operation identities held in memory and their fixed capacity.
    /// APPEND retry sequences remain in writer state, outside this index.
    pub fn identity_capacity(&self) -> Result<(usize, usize), JournalError> {
        let overlay = self.images()?.speculative_identities().overlay();
        Ok((overlay.len(), overlay.capacity()))
    }

    /// A refresh rescans the active segment while this partition admits nothing,
    /// so its stop grows with history. Background turns wait until the overlay
    /// is half full; an exhausted overlay drains intake so the refresh can run.
    pub(in crate::replica_journal) fn identity_refresh_due(&self) -> bool {
        self.identity_capacity()
            .is_ok_and(|(used, capacity)| used >= capacity.div_ceil(2))
            && self.identity_refresh_ready()
    }

    pub(in crate::replica_journal) fn identity_refresh_ready(&self) -> bool {
        self.images.is_some()
            && self.identity_capacity().is_ok_and(|(used, _)| used != 0)
            && self.pending.is_empty()
            && self.writeback.require_idle().is_ok()
            && self.journal.ready().is_ok_and(|journal| {
                journal.manifest().promised_view == journal.manifest().last_normal_view
                    && journal
                        .written_position()
                        .is_ok_and(|written| prefix(written) == self.applied)
            })
    }

    /// Called only with exclusive owner access and a fully settled image.
    pub(in crate::replica_journal) async fn refresh_settled_identities(
        &mut self,
    ) -> Result<(), JournalError> {
        self.healthy()?;
        if !self.identity_refresh_ready() {
            return Err(JournalError::CompletionMismatch);
        }
        let identities = self.images()?.committed_identities().clone();
        self.faulted = true;
        let snapshot = self
            .journal
            .ready_mut()?
            .build_index_snapshot(JournalIndexBoundary::Written, self.recovery.index)
            .await?;
        if prefix(snapshot.through()) != self.applied {
            return Err(JournalError::CompletionMismatch);
        }
        let replacement = identities.handoff(snapshot).await?;
        self.images
            .as_mut()
            .ok_or(JournalError::CompletionMismatch)?
            .replace_settled_identity_index(self.applied.op.0, replacement)?;
        self.faulted = false;
        Ok(())
    }
}
