//! Bounded maintenance admission after foreground writes settle.

use super::retention_turns::{RetentionDue, RetentionStep};
use super::{ActorError, Duration, PendingIo, ReplicaActor};
use crate::replica_actor::HistoryReason;

/// What a due maintenance turn leaves to the rest of a schedule round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MaintenanceTurn {
    /// Nothing is due, or the turn yields to writers.
    Continue,
    /// A due retention turn waits for the accepted suffix to settle. Work
    /// that extends the suffix waits with it. Replay, repair, and donor work
    /// still run: the suffix may commit only through a lagging or recovering
    /// backup.
    Hold,
    /// A command started, or the turn waits for I/O; the round stops here.
    Stop,
}

/// When the actor's maintenance is due.
#[derive(Debug)]
pub(super) struct Turns {
    /// A maintenance step just finished; the next command goes to writers.
    pub(super) foreground_due: bool,
    pub(super) retention: RetentionDue,
}

impl Turns {
    pub(super) fn new(retention_interval: Option<Duration>) -> Self {
        Self {
            foreground_due: false,
            retention: RetentionDue::new(retention_interval),
        }
    }

    /// Whether a maintenance turn is due at `now`.
    pub(super) fn due(&self, now: Duration) -> bool {
        self.retention.due(now)
    }
}

impl ReplicaActor {
    /// Whether a maintenance turn may start by its time.
    pub(super) fn maintenance_due(&self, now: Duration) -> bool {
        self.retention_at().is_some_and(|at| now >= at)
    }

    /// When the next retention turn may start. A retirement's file work runs
    /// beside writes; the next turn waits for its installation instead of
    /// draining for nothing. A turn's proposal must also leave validation
    /// first.
    fn retention_at(&self) -> Option<Duration> {
        self.maintenance.retention.at().filter(|_| {
            !self.journal.retention_busy()
                && !self.work.proposals.holds_maintenance()
                && !self.releases.running()
        })
    }

    pub(super) fn complete_retention(
        &mut self,
        turn: crate::replica_journal::RetentionTurn,
        now: Duration,
    ) {
        if let Some(source) = turn.released {
            self.pin.forget(source);
        }
        self.maintenance.foreground_due = true;
        self.maintenance
            .retention
            .complete_turn(turn, now, &mut self.work.proposals);
    }

    pub(super) fn complete_identity_retention(
        &mut self,
        turn: crate::replica_journal::IdentityRetention,
        now: Duration,
    ) {
        self.maintenance.foreground_due = true;
        self.maintenance
            .retention
            .complete_identities(turn, now, &mut self.work.proposals);
    }

    /// When the leader's next release step is due.
    pub(super) fn release_deadline(&self, now: Duration) -> Option<Duration> {
        self.releasing()
            .then(|| self.releases.at(&self.journal, now))
            .flatten()
    }

    /// Start a due release step. Its reads run beside writes, so it waits
    /// for no settled journal. A due retention turn goes first, so steady
    /// releases cannot starve it. `true` when it started.
    pub(super) fn schedule_release(&mut self, now: Duration) -> Result<bool, ActorError> {
        if !self.releasing()
            || (self.application_ready() && self.retention_at().is_some_and(|at| now >= at))
            || !self.releases.due(
                &self.journal,
                &self.work.proposals,
                self.work.committing_maintenance(),
                now,
            )
        {
            return Ok(false);
        }
        let ticket = self.driver.begin_validation()?;
        self.releases.start(self.journal.release_turn(ticket)?);
        Ok(true)
    }

    /// Only a normal leader releases held records.
    fn releasing(&self) -> bool {
        self.driver.normal().is_some_and(|normal| {
            self.configuration.primary(normal.snapshot().scope.view) == self.local
        })
    }

    /// When this normal copy's next held-row load may start.
    pub(super) fn held_load_deadline(&self, now: Duration) -> Option<Duration> {
        self.driver
            .normal()
            .is_some()
            .then(|| self.releases.loads.at(&self.journal, now))
            .flatten()
    }

    /// Start a held-row load beside writes on a normal copy, the leader or
    /// a follower. `true` when it started.
    pub(super) fn schedule_held_load(&mut self, now: Duration) -> Result<bool, ActorError> {
        if self.driver.normal().is_none() || !self.releases.loads.due(&self.journal, now) {
            return Ok(false);
        }
        let ticket = self.driver.begin_validation()?;
        self.releases.loads.start(self.journal.load_held(ticket)?);
        Ok(true)
    }

    fn maintenance_ready(&self, now: Duration, next: Duration) -> bool {
        now >= next
            && self.pending.is_none()
            && !self.writes.unsettled()
            && !self.work.sync.needed
            && self.application_ready()
            && self.journal.available_command_slots() != 0
    }
}

impl ReplicaActor {
    pub(super) fn retention_round(&mut self, now: Duration) -> Result<(), ActorError> {
        let Some(next) = self.maintenance.retention.at() else {
            return Ok(());
        };
        if !self.maintenance_ready(now, next) {
            return Ok(());
        }
        let snapshot = self
            .driver
            .normal()
            .ok_or_else(|| ActorError::history(HistoryReason::Retention))?
            .snapshot();
        if snapshot.applied != snapshot.committed {
            self.pending = Some(PendingIo::Apply(
                self.journal
                    .apply_committed(self.driver.begin_validation()?)?,
            ));
            return Ok(());
        }
        if self.work.proposals.blocks_maintenance() {
            self.maintenance.foreground_due = true;
            return Ok(());
        }
        let leader = self.configuration.primary(snapshot.scope.view) == self.local;
        let settled = snapshot.accepted == snapshot.applied && self.pending_replay.is_none();
        let step = self
            .maintenance
            .retention
            .start(now, settled, self.pending_replay.is_none());
        match step {
            // Identity expiry owed by the last turn runs now, between
            // foreground turns, instead of draining the core for a full turn.
            Some(RetentionStep::Identities) => {
                self.maintenance.foreground_due = true;
                crate::profiling::event(crate::profiling::Event::IdentityRetention);
                let ticket = self.driver.begin_validation()?;
                self.pending = Some(PendingIo::IdentityRetention(
                    self.journal.retain_identities(ticket, leader)?,
                ));
            }
            Some(RetentionStep::Turn) => {
                let seed = ozzy_proto::OperationId::from_bytes(*self.ids.request()?.as_bytes());
                crate::profiling::event(crate::profiling::Event::RetentionTurn);
                let ticket = self.driver.begin_validation()?;
                self.pending = Some(PendingIo::Retention(
                    self.journal.retention_turn(ticket, seed, leader)?,
                ));
            }
            None => {}
        }
        Ok(())
    }
}
