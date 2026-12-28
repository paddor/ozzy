//! Space jobs beside writes: the spare holds the next segment's space, and
//! the active segment's length stays ahead of its appends.

use super::lacked::Lacked;
use super::length::{Length, LengthDone, LengthWork};
use super::spare::{Spare, SpareDone, SpareWork};
use super::{GroupJournal, JournalOwner, OwnedJournal};
use ozzy_journal_segment::DirectoryError;

#[derive(Debug)]
pub(super) struct Space {
    pub(super) spare: Spare,
    pub(super) length: Length,
    /// What the last checkpoint and its log had no room for.
    pub(super) lacked: Option<Lacked>,
}

impl Space {
    pub(super) fn new(lazy_spare: bool) -> Self {
        Self {
            spare: Spare::new(lazy_spare),
            length: Length::default(),
            lacked: None,
        }
    }
}

/// Captured space job.
#[derive(Debug)]
pub(in crate::replica_journal) enum SpaceWork {
    Spare(SpareWork),
    Length(LengthWork),
}

/// Finished space job awaiting its owner.
#[derive(Debug)]
pub(in crate::replica_journal) enum SpaceDone {
    Spare(SpareDone),
    Length(LengthDone),
}

impl SpaceWork {
    pub(in crate::replica_journal) async fn run(self) -> SpaceDone {
        match self {
            Self::Spare(work) => SpaceDone::Spare(work.run().await),
            Self::Length(work) => SpaceDone::Length(work.run().await),
        }
    }
}

impl OwnedJournal {
    /// Capture one space job: the spare's allocation when none is known and
    /// none runs, else growth of the active segment's length. After a full
    /// device the spare waits a while of `now`, which only a due check
    /// reads. Rolls, installations, and cleanup move the spare, so none of
    /// them may run beside its job.
    pub(in crate::replica_journal) fn take_space_work(
        &mut self,
        now: impl FnOnce() -> u64,
    ) -> Option<SpaceWork> {
        if self.is_faulted() {
            return None;
        }
        let journal = match &self.journal {
            JournalOwner::Ready(journal) => journal.as_ref(),
            JournalOwner::Writing(pipeline) => pipeline.journal(),
            _ => return None,
        };
        let wanted = !self.cleaning() && !self.retention.shortage.cleared();
        if self.space.spare.idle() && wanted && self.spare_due(journal) {
            match self.space.spare.take(journal, now) {
                Ok(Some(work)) => return Some(SpaceWork::Spare(work)),
                Ok(None) => {}
                Err(error) => {
                    crate::replica_journal::commands::fault_log(&error.into());
                    self.faulted = true;
                    return None;
                }
            }
        }
        let queued = self.writeback.queued_bytes() as u64;
        (self.space.length)
            .take(journal.writer(), queued)
            .map(SpaceWork::Length)
    }

    /// Whether the store holds a spare now: always, or a lazy one once its
    /// active segment passes the fill mark or a roll waits for the spare.
    /// Below the mark every append still fits the active segment beside the
    /// reserve a missing spare calls for.
    pub(super) fn spare_due(&self, journal: &GroupJournal) -> bool {
        let capacity = journal.writer().header().capacity();
        let written = journal.writer().written_position().end_offset();
        self.space.spare.wanted()
            || self.room.awaiting_spare()
            || written.saturating_add(self.writeback.queued_bytes() as u64) >= capacity / 4
    }

    /// Install a space job. A full device refuses records until a retry
    /// finds room; any other failure fences this owner.
    pub(in crate::replica_journal) fn complete_space(&mut self, done: SpaceDone) {
        let result = match done {
            SpaceDone::Spare(done) => self.space.spare.complete(done),
            SpaceDone::Length(done) => {
                let active = self
                    .journal
                    .readable()
                    .ok()
                    .map(|journal| journal.writer().written_position());
                (self.space.length)
                    .complete(done, active)
                    .map_err(DirectoryError::from)
            }
        };
        if let Err(error) = result {
            crate::replica_journal::commands::fault_log(&error.into());
            self.faulted = true;
        }
    }
}
