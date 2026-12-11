//! When the primary tells a backup its commit. Every PREPARE carries the
//! commit, so a COMMIT goes alone only after a backup heard none for a while.

use ozzy_replication::Commit;
use std::time::Duration;

#[cfg(test)]
mod tests;

/// The commit each backup was told, and since when it lags.
#[derive(Debug)]
pub(in crate::replica_actor) struct Announcements {
    /// How long a lagging backup waits for a PREPARE to carry the commit
    /// before it gets a COMMIT alone (`ActorConfig::commit_wait`).
    wait: Duration,
    /// Last COMMIT queued for each backup.
    sent: [Option<Commit>; 3],
    /// Highest commit a PREPARE queued for each backup carries.
    carried: [Option<Commit>; 3],
    /// When each backup started to lag without hearing a commit since.
    since: [Option<Duration>; 3],
}

impl Announcements {
    pub(in crate::replica_actor) const fn new(wait: Duration) -> Self {
        Self {
            wait,
            sent: [None; 3],
            carried: [None; 3],
            since: [None; 3],
        }
    }

    /// Forget everything but the wait, as for a new scope.
    pub(in crate::replica_actor) const fn reset(&mut self) {
        *self = Self::new(self.wait);
    }

    /// Whether `voter` was sent or carried `commit` or a later one.
    pub(in crate::replica_actor) fn knows(&self, voter: usize, commit: Commit) -> bool {
        [self.sent[voter], self.carried[voter]]
            .into_iter()
            .flatten()
            .any(|known| covers(known, commit))
    }

    /// A COMMIT to `voter` was queued.
    pub(in crate::replica_actor) fn sent(&mut self, voter: usize, commit: Commit) {
        self.sent[voter] = Some(commit);
        self.since[voter] = None;
    }

    /// A PREPARE queued for `voter` carries `commit`.
    pub(in crate::replica_actor) fn carry(&mut self, voter: usize, commit: Commit) {
        if !self.carried[voter].is_some_and(|known| covers(known, commit)) {
            self.carried[voter] = Some(commit);
        }
        self.since[voter] = None;
    }

    /// Whether `voter` needs `commit` in a COMMIT of its own now: it lacks
    /// it and heard no commit for the wait.
    pub(in crate::replica_actor) fn due(
        &mut self,
        voter: usize,
        commit: Commit,
        now: Duration,
    ) -> bool {
        if self.knows(voter, commit) {
            return false;
        }
        let since = *self.since[voter].get_or_insert(now);
        now >= since.saturating_add(self.wait)
    }

    /// When each lagging backup's COMMIT falls due. One that came due
    /// but could not be queued, such as for a backup without a link, stays
    /// in the past, so callers must skip past instants one by one.
    pub(in crate::replica_actor) fn deadlines(&self) -> impl Iterator<Item = Duration> + '_ {
        self.since
            .iter()
            .flatten()
            .map(|since| since.saturating_add(self.wait))
    }

    /// The link to `voter` dropped what was queued for it.
    pub(in crate::replica_actor) fn forget(&mut self, voter: usize) {
        self.sent[voter] = None;
        self.carried[voter] = None;
    }
}

fn covers(known: Commit, commit: Commit) -> bool {
    known.scope == commit.scope && known.committed.op >= commit.committed.op
}
