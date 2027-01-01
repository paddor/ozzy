use super::{JournalError, OwnedJournal, prefix};

/// Restore what an opened or installed log has beside its canonical state.
pub(super) async fn restore_windows(owner: &mut OwnedJournal) -> Result<(), JournalError> {
    owner.restore_dedup().await?;
    owner.restore_held().await?;
    // Both continued the index that recovery built. A partition that takes few
    // control operations may never build one again.
    ozzy_journal_segment::forget_index_prefix(owner.journal.ready_mut()?);
    Ok(())
}

/// Control-operation identities that a partition holds in memory. APPEND retry
/// sequences remain in writer state, outside this index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::replica_journal) struct HeldIdentities {
    pub(in crate::replica_journal) count: usize,
    /// How many to hold once a sealed index could answer for some of them.
    limit: usize,
    /// Whether a segment was sealed since the last refresh.
    pub(super) sealed: bool,
}

impl HeldIdentities {
    /// How many more control operations to admit before a refresh. One lets go
    /// of the identities in sealed segments only, so those of the active
    /// segment never wait: the segment's size bounds them.
    pub(in crate::replica_journal) const fn room(self) -> usize {
        if self.sealed {
            self.limit.saturating_sub(self.count)
        } else {
            usize::MAX
        }
    }

    const fn need_refresh(self) -> bool {
        self.sealed && self.count >= self.limit.div_ceil(2)
    }
}

impl OwnedJournal {
    pub(in crate::replica_journal) fn held_identities(
        &self,
    ) -> Result<HeldIdentities, JournalError> {
        let images = self.images()?;
        let identities = images.committed_identities();
        let covered = identities.snapshot().through().op_number;
        let active = self.journal.readable()?.manifest().segments.last();
        Ok(HeldIdentities {
            count: identities.overlay().len() + images.pending_identities().len(),
            limit: self.recovery.retained_identities,
            sealed: active.is_some_and(|it| covered + 1 < it.first_chain.next_op_number()),
        })
    }

    /// A refresh stops this partition while it reads the indexes of sealed
    /// segments, so it waits until enough identities are held and background
    /// jobs built the indexes, or gave up. Exhausted room drains intake, so
    /// the refresh can run.
    pub(in crate::replica_journal) fn identity_refresh_due(&self) -> bool {
        self.held_identities()
            .is_ok_and(HeldIdentities::need_refresh)
            && self.identity_refresh_ready()
            && self.journal.ready().is_ok_and(|journal| {
                ozzy_journal_segment::sealed_indexed(journal) || self.indexing.stopped(journal)
            })
    }

    pub(in crate::replica_journal) fn identity_refresh_ready(&self) -> bool {
        self.standing.serving().is_some()
            && self.tail.is_settled()
            && self.writeback.require_idle().is_ok()
            && self.journal.ready().is_ok_and(|journal| {
                journal.manifest().promised_view == journal.manifest().last_normal_view
                    && journal
                        .written_position()
                        .is_ok_and(|written| prefix(written) == self.tail.applied())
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
        self.faulted = true;
        let images = self
            .standing
            .images_mut()
            .ok_or(JournalError::CompletionMismatch)?;
        let identities = images.committed_identities();
        let sealed = ozzy_journal_segment::capture_sealed(
            self.journal.ready_mut()?,
            identities.snapshot(),
            self.recovery.index,
        )
        .await?;
        let replacement = identities.handoff(sealed).await?;
        images.replace_settled_identity_index(self.tail.applied().op.0, replacement)?;
        self.faulted = false;
        Ok(())
    }
}
