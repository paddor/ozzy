//! Shared journal observation for external scheduling and controlled simulation.

use super::super::{ActorError, ReplicaActor};
use super::PendingIo;
use std::{task::Poll, time::Duration};

impl ReplicaActor {
    /// Whether any journal command or persistence is outstanding.
    pub(in crate::replica_actor) fn disk_pending(&self) -> bool {
        self.pending.is_some()
            || self.pending_replay.is_some()
            || self.releases.running()
            || self.writes_unsettled()
    }

    /// Whether a sync or a queued write has yet to complete.
    pub(in crate::replica_actor) fn writes_unsettled(&self) -> bool {
        self.pending_sync.is_some() || !self.pending_persistence.is_empty()
    }

    /// Report outstanding storage work to the driver for this round.
    pub(in crate::replica_actor) fn observe_storage(
        &mut self,
        now: Duration,
    ) -> Result<(), ActorError> {
        // The view waits on this copy's own promise or installation I/O;
        // timing out while it runs would only discard the work.
        if matches!(
            self.pending,
            Some(
                PendingIo::Promise(_)
                    | PendingIo::Begin(_)
                    | PendingIo::Range(_)
                    | PendingIo::Chunk(_)
                    | PendingIo::Finish(_)
            )
        ) {
            self.driver.history_progress(now)?;
        }
        // Storage that has work and completes none of it holds the role as
        // a stalled write does, though no write was admitted. It has no work
        // for a repair or a delay step that only waits for memory.
        let replays = self.pending_replay.as_ref();
        let busy = self.pending.is_some()
            || replays.is_some_and(super::PendingReplay::reads)
            || self.releases.uses_storage()
            || self.writes_unsettled();
        // A command of many jobs on a slow device is not a stall while its
        // jobs complete.
        let jobs = self.journal.completed_jobs();
        if !busy || jobs != self.storage_jobs {
            self.storage_progress_at = Some(now);
            self.storage_jobs = jobs;
        }
        let since = *self.storage_progress_at.get_or_insert(now);
        self.driver.observe_storage(busy.then_some(since), now)?;
        Ok(())
    }

    pub(crate) async fn observe_journal(
        &mut self,
        now: Duration,
        wait_for_work: bool,
    ) -> Result<bool, ActorError> {
        if !wait_for_work && !self.disk_pending() {
            // Detached readers/maintenance can have work without core receipts.
            return std::future::poll_fn(|cx| {
                let turn = self.catch_up.poll_turn(cx);
                Poll::Ready(match self.journal.poll_stopped(cx) {
                    Poll::Pending => Ok(turn.is_ready()),
                    Poll::Ready(error) => Err(ActorError::Journal(error)),
                })
            })
            .await;
        }
        loop {
            let available = self.journal.available_command_slots() != 0;
            tokio::select! {
            biased;
            result = present(self.pending_persistence.front_mut().map(|(persisted, _)| persisted)), if !self.pending_persistence.is_empty() => {
                let (_, body_bytes) = self
                    .pending_persistence
                    .pop_front()
                    .ok_or(crate::replica_journal::JournalError::CompletionMismatch)?;
                self.complete_persisted(result?, body_bytes, now)?;
            }
            result = present(self.pending_sync.as_mut().map(super::PendingSync::wait)), if available && self.pending_sync.is_some() => {
                self.pending_sync = None;
                self.complete_sync_event(result?, now)?;
            }
            // Before the command beside it, whose completion may need the arena
            // that this read holds. The next read starts only after that
            // command, so the command waits for one at most.
            result = present(self.pending_replay.as_mut().map(super::PendingReplay::wait)), if available && self.pending_replay.is_some() => {
                self.pending_replay = None;
                self.complete(result?, now)?;
            }
            result = present(self.pending.as_mut().map(super::PendingIo::wait)), if available && self.pending.is_some() => {
                self.pending = None;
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
                if wait_for_work && !available {
                    return Ok(false);
                }
                continue;
            }
            () = std::future::poll_fn(|cx| self.catch_up.poll_turn(cx)) => return Ok(true),
            () = std::future::ready(()), if wait_for_work && self.more_work => return Ok(false),
            () = self.ingress.ready(), if wait_for_work && self.pending.is_none() => return Ok(false),
            }
            self.storage_progress_at = Some(now);
            return Ok(true);
        }
    }
}

/// Await work that is present. Each select branch guards the absent case,
/// which would never resolve.
async fn present<F: std::future::Future>(work: Option<F>) -> F::Output {
    match work {
        Some(work) => work.await,
        None => std::future::pending().await,
    }
}
