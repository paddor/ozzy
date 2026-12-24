//! The spare holds the next segment's space. A roll takes it and allocates
//! nothing, so a device without room for another segment refuses new records
//! instead of faulting. A preparation job allocates the spare beside writes.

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
    /// Allocate only once the active segment passes its fill mark, or a
    /// write or retention waits for the spare.
    lazy: bool,
    /// Retention waits for the spare to roll an active segment that holds
    /// too little for the fill mark.
    claimed: bool,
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
    pub(super) fn new(lazy: bool) -> Self {
        Self {
            lazy,
            ..Self::default()
        }
    }

    pub(super) const fn lazy(&self) -> bool {
        self.lazy
    }

    pub(super) fn ready(&self) -> bool {
        self.state == State::Ready
    }

    /// Whether the spare is allocated however little the active segment holds.
    pub(super) const fn wanted(&self) -> bool {
        !self.lazy || self.claimed
    }

    /// Whether retention can roll into the spare now. If not, its allocation
    /// is due, and a later turn asks again.
    pub(super) fn claim(&mut self) -> bool {
        self.claimed = !self.ready();
        !self.claimed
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
        let full = matches!(self.state, State::Full(_));
        match done.result {
            Ok(()) => {
                if full {
                    crate::profiling::log(
                        crate::profiling::Level::Warn,
                        "replica journal device has room for the next segment again",
                    );
                }
                self.state = State::Ready;
            }
            Err(DirectoryError::Io(error)) if storage_full(&error) => {
                if !full {
                    crate::profiling::log(
                        crate::profiling::Level::Warn,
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

pub(super) fn storage_full(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded
    )
}
