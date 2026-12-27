//! The next instant at which a recovery round acts on time alone.

use super::{Duration, RecoveryActor, RecoveryStorage};
use crate::replica_actor::deadline::Earliest;
use crate::replica_actor::fetching::{CheckpointFetch, Repeated};

impl<J: RecoveryStorage> RecoveryActor<J> {
    /// Request and fetch retries, and the stall that abandons this attempt.
    pub(super) fn next_deadline(&self, now: Duration) -> Option<Duration> {
        // What the journal works on already is asked for no more.
        let idle = self.pending.is_none();
        let begin = self.ticket.filter(|_| idle && self.staged.is_none());
        let checkpoint = self.checkpoint.as_ref().filter(|_| idle);
        Earliest::after(now)
            .each(self.requests.iter().map(Repeated::at))
            .at(self.fetch.as_ref().map(Repeated::at))
            .at(begin.as_ref().map(Repeated::at))
            .at(checkpoint.and_then(CheckpointFetch::at))
            .at(self.progress_at)
            .at(self.progress_at.saturating_add(self.timing.stalled))
            .get()
    }
}
