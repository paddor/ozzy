//! Whether storage that has work gets any of it done.

use std::time::Duration;

/// When storage last completed something for a partition, or had no work for
/// it. The driver takes a role from storage that has work and stands still.
#[derive(Debug, Default)]
pub(in crate::replica_actor) struct StorageProgress {
    /// From the first round.
    at: Option<Duration>,
    /// The storage lane's completed jobs at the last round.
    jobs: u64,
}

impl StorageProgress {
    /// The journal completed a command.
    pub(super) const fn completed(&mut self, now: Duration) {
        self.at = Some(now);
    }

    /// Since when storage, if `busy`, has completed nothing. The lane has
    /// completed `jobs` so far: a command of many jobs on a slow device is
    /// not a stall while its jobs complete.
    pub(super) fn stands_since(
        &mut self,
        busy: bool,
        jobs: u64,
        now: Duration,
    ) -> Option<Duration> {
        if !busy || jobs != self.jobs {
            self.at = Some(now);
            self.jobs = jobs;
        }
        let since = *self.at.get_or_insert(now);
        busy.then_some(since)
    }

    /// Whether the lane, with `jobs` completed by now, did any since the last
    /// round.
    pub(in crate::replica_actor) const fn moved(&self, jobs: u64) -> bool {
        jobs != self.jobs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_stands_since_its_last_job_or_its_last_idle_round() {
        let at = Duration::from_secs;
        let mut storage = StorageProgress::default();
        assert_eq!(storage.stands_since(true, 0, at(1)), Some(at(1)));
        assert_eq!(storage.stands_since(true, 0, at(2)), Some(at(1)));
        // Another job of the same command completed.
        assert!(storage.moved(1));
        assert_eq!(storage.stands_since(true, 1, at(3)), Some(at(3)));
        assert!(!storage.moved(1));
        storage.completed(at(4));
        assert_eq!(storage.stands_since(true, 1, at(5)), Some(at(4)));
        assert_eq!(storage.stands_since(false, 1, at(6)), None);
        assert_eq!(storage.stands_since(true, 1, at(7)), Some(at(6)));
    }
}
