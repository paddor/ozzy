//! The storage check, as a command of a partition's journal.

use super::commands::Gate;
use super::shard::{jobs, work::Outcome};
use super::{JournalCompletion, ReplicaJournal, SubmitError};

/// What one step of a storage check did.
#[derive(Debug)]
pub enum StorageCheck {
    /// Its turn is over.
    End,
    /// It read this much of a segment. The next step goes on there.
    Part {
        /// Segment bytes read and found intact.
        bytes: u64,
    },
    /// It is done with a segment.
    Segment {
        /// Which one.
        id: u64,
        /// Segment bytes read and found intact in this step.
        bytes: u64,
        /// Why the segment is not what was written, if it is not. The journal
        /// goes on without it until a reader or another copy needs it.
        damage: Option<ozzy_journal_segment::DirectoryError>,
    },
}

impl ReplicaJournal {
    /// Read about `bytes` of the sealed segments from their device and compare
    /// them with their checksums, beside writes. A `new` turn begins with the
    /// oldest one, and ends after the newest of that moment. The active segment
    /// is left out: opening checks it, and it still changes.
    ///
    /// An error says that the step did not count, such as when another log took
    /// the place of this one: ask again. It never faults the journal.
    pub fn check_storage(
        &mut self,
        new: bool,
        bytes: u64,
    ) -> Result<JournalCompletion<StorageCheck>, SubmitError> {
        self.command(Gate::Free, async move |state, done, _| {
            let owner = state.owner.storage_check();
            let ended = match owner.and_then(|(check, journal)| check.begin(journal, new)) {
                Ok(Some(work)) => return Outcome::job(jobs::check(work, bytes, done)),
                Ok(None) => Ok(StorageCheck::End),
                Err(error) => Err(error),
            };
            done.send(ended);
            Outcome::done(false)
        })
    }
}
