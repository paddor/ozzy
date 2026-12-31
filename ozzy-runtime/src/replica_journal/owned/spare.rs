//! The spare holds the next segment's space. A roll takes it and allocates
//! nothing, so a device without room for another segment refuses new records
//! instead of faulting. A preparation job allocates the spare beside writes,
//! once the active segment is a quarter full or a write or retention waits
//! for it, so an empty partition holds one segment.

use crate::profiling::{Level, log};
use crate::replica_journal::{JournalError, error::storage_full};
use ozzy_journal_segment::{DirectoryError, GroupJournal, SparePreparation};

/// Wait after a device had no room before allocating again, unless cleanup
/// changes the spare first.
const RETRY_MILLIS: u64 = 1000;

#[derive(Debug, Default)]
pub(super) struct Spare {
    state: State,
    /// Bumped whenever the spare file may have changed, so a preparation
    /// started before then cannot claim it.
    epoch: u64,
    running: bool,
    /// Retention, or a write that would roll early, waits for the spare while
    /// the active segment holds too little for the fill mark.
    claimed: bool,
    rolls: Rolls,
}

/// How the last roll ended.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum Rolls {
    #[default]
    Done,
    /// There was no room for its manifest.
    Short,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Not known to be allocated.
    #[default]
    Unknown,
    /// Allocated at the active segment's capacity.
    Ready,
    /// The device had no room at this time in milliseconds.
    Full(u64),
    /// A roll just found no room for its manifest. Its segment is the spare.
    Returned,
}

/// Captured spare allocation for a job beside writes.
#[derive(Debug)]
pub(in crate::replica_journal) struct SpareWork {
    epoch: u64,
    started: u64,
    preparation: SparePreparation,
}

/// Finished spare allocation awaiting its owner.
#[derive(Debug)]
pub(in crate::replica_journal) struct SpareDone {
    epoch: u64,
    started: u64,
    result: Result<(), DirectoryError>,
}

impl SpareWork {
    pub(in crate::replica_journal) async fn run(self) -> SpareDone {
        SpareDone {
            epoch: self.epoch,
            started: self.started,
            result: self.preparation.run().await,
        }
    }
}

impl Spare {
    pub(super) fn ready(&self) -> bool {
        self.state == State::Ready
    }

    /// Whether an allocation is due or runs that no full device delays.
    pub(super) fn unknown(&self) -> bool {
        self.state == State::Unknown
    }

    /// Whether an early roll waits for the spare, however little the active
    /// segment holds.
    pub(super) const fn claimed(&self) -> bool {
        self.claimed
    }

    /// Whether an early roll can take the spare now. If not, its allocation
    /// is due, and a later turn or write asks again.
    pub(super) fn claim(&mut self) -> bool {
        self.claimed = !self.ready();
        !self.claimed
    }

    /// Whether its space may go to something that finds no room elsewhere. It
    /// counts as missing then, and no preparation runs.
    pub(super) fn give_up(&mut self) -> bool {
        let gives = matches!(self.state, State::Ready | State::Returned) && !self.running;
        if gives {
            self.changed();
        }
        gives
    }

    /// Whether an allocation may start: none is known and none runs.
    pub(super) fn idle(&self) -> bool {
        self.state != State::Ready && !self.running
    }

    /// A roll, an installation, or cleanup may have taken or replaced the
    /// spare; allocate it again before the next roll.
    pub(super) fn changed(&mut self) {
        self.state = State::Unknown;
        self.claimed = false;
        self.epoch += 1;
    }

    /// A roll took the spare.
    pub(super) fn rolled(&mut self) {
        self.changed();
        if std::mem::take(&mut self.rolls) == Rolls::Short {
            log(Level::Info, "replica journal rolls to new segments again");
        }
    }

    /// A roll gave the spare back, as the device had no room for its manifest.
    /// Until a retry the spare counts as missing, and new records are refused
    /// before they fill the active segment.
    pub(super) fn returned(&mut self, error: &JournalError) {
        self.changed();
        self.state = State::Returned;
        if std::mem::replace(&mut self.rolls, Rolls::Short) == Rolls::Done {
            let message =
                format!("replica journal cannot roll to a new segment: {error}; it tries again");
            log(Level::Warn, &message);
        }
    }

    /// Capture an allocation for `journal` while idle. After a full device
    /// it waits `RETRY_MILLIS` of `now`, which only this check reads.
    pub(super) fn take(
        &mut self,
        journal: &GroupJournal,
        now: impl FnOnce() -> u64,
    ) -> Result<Option<SpareWork>, DirectoryError> {
        if !self.idle() {
            return Ok(None);
        }
        let now = now();
        if self.state == State::Returned {
            self.state = State::Full(now);
        }
        if let State::Full(since) = self.state
            && now.saturating_sub(since) < RETRY_MILLIS
        {
            return Ok(None);
        }
        let preparation = journal.prepare_spare()?;
        self.running = true;
        Ok(Some(SpareWork {
            epoch: self.epoch,
            started: now,
            preparation,
        }))
    }

    /// Install an allocation. A full device refuses records until a retry
    /// finds room; any other failure is returned.
    pub(super) fn complete(&mut self, done: SpareDone) -> Result<(), DirectoryError> {
        self.running = false;
        if done.epoch != self.epoch {
            return Ok(());
        }
        // The spare is no news after a roll that gave it back.
        let full = matches!(self.state, State::Full(_)) && self.rolls == Rolls::Done;
        match done.result {
            Ok(()) => {
                if full {
                    log(
                        Level::Warn,
                        "replica journal device has room for the next segment again",
                    );
                }
                self.state = State::Ready;
            }
            Err(DirectoryError::Io(error)) if storage_full(&error) => {
                if !full {
                    log(
                        Level::Warn,
                        &format!(
                            "replica journal device has no room for the next segment: {error}; refusing new records"
                        ),
                    );
                }
                self.state = State::Full(done.started);
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }
}
