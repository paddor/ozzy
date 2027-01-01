//! Shared journal observation for external scheduling and controlled simulation.

use super::super::{ActorError, ReplicaActor};
use super::{present, writes::Settled};
use std::time::Duration;

impl ReplicaActor {
    /// Whether any journal command or persistence is outstanding.
    pub(in crate::replica_actor) fn disk_pending(&self) -> bool {
        self.jobs.unsettled() || self.releases.running()
    }

    /// Report outstanding storage work to the driver for this round.
    pub(in crate::replica_actor) fn observe_storage(
        &mut self,
        now: Duration,
    ) -> Result<(), ActorError> {
        // The view waits on this copy's own promise or installation I/O;
        // timing out while it runs would only discard the work.
        if self.jobs.decides_view() {
            self.driver.history_progress(now)?;
        }
        // Storage that has work and completes none of it holds the role as
        // a stalled write does, though no write was admitted. It has no work
        // for a repair or a delay step that only waits for memory.
        let busy = self.jobs.running()
            || self.jobs.reads_replay()
            || self.jobs.writes.unsettled()
            || self.releases.uses_storage();
        let completed = self.journal.completed_jobs();
        let since = self.jobs.progress.stands_since(busy, completed, now);
        self.driver.observe_storage(since, now)?;
        Ok(())
    }

    pub(crate) async fn observe_journal(&mut self, now: Duration) -> Result<(), ActorError> {
        loop {
            let available = self.journal.available_command_slots() != 0;
            tokio::select! {
            biased;
            settled = self.jobs.writes.next(available), if self.jobs.writes.unsettled() => {
                match settled? {
                    Settled::Write(ticket, body_bytes) => {
                        self.complete_persisted(ticket, body_bytes, now)?;
                    }
                    Settled::Sync(event) => self.complete_sync_event(event, now)?,
                }
            }
            // Before the command beside it, whose completion may need the arena
            // that this read holds. The next read starts only after that
            // command, so the command waits for one at most.
            result = present(self.jobs.replay.as_mut().map(super::PendingReplay::wait)), if available && self.jobs.replays() => {
                self.jobs.replay = None;
                self.complete(result?, now)?;
            }
            result = present(self.jobs.command.as_mut().map(super::PendingIo::wait)), if available && self.jobs.running() => {
                self.jobs.command = None;
                self.complete(result?, now)?;
            }
            finished = self.releases.finished(), if available && self.releases.busy() => {
                self.releases.finish(finished, now, &mut self.work.proposals)?;
            }
            changed = self.journal.availability_changed(available) => {
                changed?;
                // `schedule` defers work while no slot is free, such as
                // during a roll. One that frees inside this wait wakes
                // nobody, so let a scheduler schedule again.
                if !available {
                    return Ok(());
                }
                continue;
            }
            () = std::future::poll_fn(|cx| self.catch_up.poll_turn(cx)) => return Ok(()),
            () = std::future::ready(()), if self.more_work => return Ok(()),
            () = self.ingress.ready(), if !self.jobs.running() => return Ok(()),
            }
            self.jobs.progress.completed(now);
            return Ok(());
        }
    }
}
