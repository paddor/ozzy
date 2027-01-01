//! What the held index needs of the journal: the segments it lies in, and the
//! sealed indexes that loads read.

use super::super::{JournalError, OwnedJournal};
use super::SealedRows;
use ozzy_journal_segment::SealedSchedules;

impl OwnedJournal {
    /// Rebuild the held index before admission. Accepted operations are all
    /// written here.
    pub(in crate::replica_journal) async fn restore_held(&mut self) -> Result<(), JournalError> {
        // Activation holds the owner faulted until it completes.
        let images = self
            .standing
            .images()
            .ok_or(JournalError::InstallationMismatch)?;
        let journal = self.journal.ready_mut()?;
        self.delayed
            .restore(images, journal, self.recovery.index)
            .await
    }

    /// Follow segment rolls and retirement since the last admission.
    pub(in crate::replica_journal::owned) fn observe_held(&mut self) -> Result<(), JournalError> {
        if let Some(held) = self.delayed.held_mut() {
            held.observe(&self.journal.readable()?.manifest().segments);
        }
        Ok(())
    }

    /// Sealed indexes to read held rows from: those this owner validated,
    /// or a snapshot that validates them.
    pub(in crate::replica_journal::owned) async fn sealed_rows(
        &mut self,
    ) -> Result<SealedRows, JournalError> {
        Ok(match self.validated_sealed_rows()? {
            Some(sealed) => SealedRows::Validated(sealed),
            None => SealedRows::Snapshot(Box::new(
                self.journal.retry_snapshot(self.recovery.index).await?,
            )),
        })
    }

    /// The sealed indexes, while this owner validated every one. Later
    /// loads reuse them until a segment seals or retires.
    pub(in crate::replica_journal::owned) fn validated_sealed_rows(
        &mut self,
    ) -> Result<Option<SealedSchedules>, JournalError> {
        let kept = self
            .delayed
            .held()
            .and_then(|held| held.indexes.sealed.as_ref());
        let validated = self
            .journal
            .readable()?
            .capture_sealed_schedules(self.recovery.index.file, kept)?;
        if let Some(held) = self.delayed.held_mut() {
            held.indexes.sealed.clone_from(&validated);
        }
        Ok(validated)
    }
}
