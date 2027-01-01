//! Segment rolls: publish the successor segment outside the journal borrow
//! and install it on this owner.

use super::{JournalError, JournalOwner, Observation, OwnedJournal};
use crate::replica_journal::authority::position;
use ozzy_journal_segment::{CompletedJournalRoll, PreparedJournalRoll};
use std::rc::Rc;

/// Detached segment publication. Other actors and this owner's logical
/// admission may continue, but physical writes await exact installation.
#[derive(Debug)]
#[must_use = "publish and install, or fence and reopen the owner"]
pub struct PreparedRoll {
    work: PreparedJournalRoll,
    observed: Observation,
}

/// Publication result awaiting exact-generation installation by its owner.
#[derive(Debug)]
#[must_use = "install on the originating journal"]
pub struct CompletedRoll {
    completed: CompletedJournalRoll,
    observed: Observation,
}

impl PreparedRoll {
    /// Publish selected segment metadata through the shared async backend.
    pub async fn publish(self) -> CompletedRoll {
        let Self { work, observed } = self;
        CompletedRoll {
            completed: work.publish().await,
            observed,
        }
    }
}

impl OwnedJournal {
    /// Start a roll after physical reservations settle. Accepted queued groups
    /// remain owned and may span the roll without changing retry boundaries.
    pub fn begin_roll(&mut self, max_probes: usize) -> Result<PreparedRoll, JournalError> {
        self.healthy()?;
        if !self.can_roll()? {
            return Err(JournalError::RollCapacity);
        }
        self.journal.finish_writes()?;
        let capacity = self.journal.ready()?.writer().header().capacity();
        self.faulted = true;
        let (pending, work) = self.journal.take_ready()?.begin_owned_roll(
            capacity,
            max_probes,
            position(self.tail.applied()),
        )?;
        self.journal = JournalOwner::Rolling(Box::new(pending));
        self.faulted = false;
        Ok(PreparedRoll {
            work,
            observed: self.writeback.observation(),
        })
    }

    /// Install this owner's exact completed roll, keeping queued canonical
    /// requests and their immutable encoded bodies unchanged. After a roll
    /// without room the owner goes on in its old segment.
    pub fn complete_roll(&mut self, done: CompletedRoll) -> Result<(), JournalError> {
        self.healthy()?;
        self.faulted = true;
        let CompletedRoll {
            completed,
            mut observed,
        } = done;
        if !Rc::ptr_eq(&observed.abandoned, &self.writeback.abandoned) {
            return Err(JournalError::CompletionMismatch);
        }
        match self.journal.take_rolling()?.complete(completed)? {
            Ok(journal) => self.journal = JournalOwner::Ready(Box::new(journal)),
            Err(full) => {
                let error = JournalError::refused(self.journal.go_on(full));
                self.space.spare.returned(&error);
                observed.armed = false;
                self.faulted = false;
                return Err(error);
            }
        }
        // The new segment took the spare's file.
        self.space.spare.rolled();
        let reader = self
            .standing
            .reader_mut()
            .ok_or(JournalError::AppendMismatch)?;
        reader.rolled(self.journal.readable()?)?;
        // The sealed segment's read index already holds its record ends.
        if let Some(proof) = reader.sealed_retirement_proof(self.journal.readable()?)? {
            self.keep_retirement_proof(proof);
        }
        self.indexing.rolled(self.journal.readable()?);
        observed.armed = false;
        self.faulted = false;
        self.release_writes();
        Ok(())
    }
}
