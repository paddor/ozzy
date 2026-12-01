//! A backup's vote to its primary: when it goes next, and the last one queued.

use super::{ActorError, ReplicaActor};
use crate::replica_transport::SendClass;
use ozzy_replication::wire::Control;
use std::time::Duration;

/// When the backup's vote goes next, and the last vote it queued.
#[derive(Debug)]
pub(super) struct Vote {
    at: Duration,
    // Last vote queued for the primary, and when.
    last: Option<(Control, Duration)>,
}

impl Vote {
    pub(super) const fn new() -> Self {
        Self {
            at: Duration::ZERO,
            last: None,
        }
    }

    /// Send the current vote at the next turn.
    pub(super) fn request(&mut self, now: Duration) {
        self.at = now;
    }

    /// The primary no longer has the last vote. Send the current one at the
    /// next turn.
    pub(super) fn forget(&mut self, now: Duration) {
        self.last = None;
        self.at = now;
    }

    /// When the vote goes next.
    pub(super) const fn at(&self) -> Duration {
        self.at
    }
}

impl ReplicaActor {
    pub(super) fn ack(&mut self, now: Duration) -> Result<(), ActorError> {
        // A resting backup's vote is covered by its broker's beats.
        if now < self.vote.at || self.resting_backup() {
            return Ok(());
        }
        // A primary has no vote to repeat, so it keeps no timer for one.
        let primary = self.primary();
        if primary == self.local {
            return Ok(());
        }
        let retransmit = self.config.timing.retransmit;
        self.vote.at = now.saturating_add(retransmit);
        let Some(normal) = self.driver.normal() else {
            return Ok(());
        };
        let Ok(ack) = normal.acknowledgment() else {
            return Ok(());
        };
        let control = Control::PrepareOk { ack };
        // An event asks for the current vote. An unchanged one waits for the
        // retransmit timer, which also covers a lost packet.
        if let Some((vote, at)) = self.vote.last
            && vote == control
            && now < at.saturating_add(retransmit)
        {
            self.vote.at = at.saturating_add(retransmit);
            return Ok(());
        }
        // A missing session or a full queue drops it; the next call retries.
        let before = self.link.outbox.queued(primary, SendClass::Control);
        self.control(primary, control)?;
        if self.link.outbox.queued(primary, SendClass::Control) != before {
            self.vote.last = Some((control, now));
        }
        Ok(())
    }
}
