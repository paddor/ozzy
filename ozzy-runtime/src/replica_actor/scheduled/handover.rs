//! Handing a partition to another broker while clients use it: new
//! proposals wait, the target catches up, then the leader leaves its view.
//! What waited is refused like in any election, and its producer retries it
//! with the next leader.

use super::ScheduledReplica;
use ozzy_proto::NodeId;
use std::time::Duration;

/// How long proposals wait for the target before the leader keeps the
/// partition.
const WAIT: Duration = Duration::from_secs(1);

/// The target gets the partition once it has everything accepted in `view`.
#[derive(Clone, Copy, Debug)]
pub(super) struct Handover {
    target: NodeId,
    view: u64,
    /// Set by its first turn: a resting partition has had none for long.
    pub(super) deadline: Option<Duration>,
}

/// Why a partition keeps its leader.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum HandoverError {
    /// Another broker leads the partition, or none.
    #[error("this broker does not lead the partition")]
    NotLeader,
    /// The target is this broker or holds no copy of the partition.
    #[error("the target holds no other copy of the partition")]
    Target,
    /// No link to the target.
    #[error("the target is not connected")]
    Disconnected,
    /// This broker is the source of an expansion, and no other one has its
    /// copy of the partition yet.
    #[error("the other brokers still copy the partition from this one")]
    Expanding,
    /// The target misses more than what is on its way to it.
    #[error("the target is {0} operations behind")]
    Behind(u64),
    /// An earlier handover has not ended.
    #[error("the partition is being handed over already")]
    Busy,
}

impl ScheduledReplica {
    /// Start handing the group to `target`. It leads once it installs its
    /// view; if it does not catch up in time, this broker goes on.
    pub(in crate::replica_actor) fn hand_over(
        &mut self,
        target: NodeId,
    ) -> Result<(), HandoverError> {
        let actor = &self.actor;
        if !actor.application_ready() || actor.primary() != actor.local {
            return Err(HandoverError::NotLeader);
        }
        if self.handover.is_some() {
            return Err(HandoverError::Busy);
        }
        if target == actor.local || actor.voter_slot(target).is_none() {
            return Err(HandoverError::Target);
        }
        let connected = |session: ozzy_proto::LinkSessionId| session.as_bytes() != &[0; 16];
        if !actor.session(target).is_some_and(connected) {
            return Err(HandoverError::Disconnected);
        }
        if actor
            .driver
            .normal()
            .is_some_and(|normal| normal.snapshot().expanding)
        {
            return Err(HandoverError::Expanding);
        }
        let missing = self.missing(target).ok_or(HandoverError::NotLeader)?;
        if missing > actor.config.pipeline.max_operations as u64 {
            return Err(HandoverError::Behind(missing));
        }
        self.handover = Some(Handover {
            target,
            view: actor.driver.scope().view,
            deadline: None,
        });
        self.hold(true);
        Ok(())
    }

    /// Leave the view once the target has everything. Runs after each turn.
    pub(super) fn continue_handover(&mut self) {
        let Some(handover) = &mut self.handover else {
            return;
        };
        let deadline = *(handover.deadline).get_or_insert(self.now.saturating_add(WAIT));
        let handover = *handover;
        let leads = self.actor.driver.scope().view == handover.view;
        let missing = self.missing(handover.target).filter(|_| leads);
        let left = match missing {
            // Another election came first.
            None => true,
            // An error means the view is over, or the actor's next turn
            // reports it.
            Some(0) => !matches!(self.step_down(handover.target), Ok(None)),
            Some(_) => false,
        };
        if !left && self.now < deadline {
            return;
        }
        self.handover = None;
        self.hold(false);
        if !left {
            let message = format!(
                "keeps its leader: broker {} did not catch up in time",
                handover.target
            );
            crate::profiling::log(crate::profiling::Level::Warn, &message);
        }
    }

    /// Accepted operations that `backup` has not acknowledged to this leader.
    fn missing(&self, backup: NodeId) -> Option<u64> {
        let snapshot = self.actor.driver.normal()?.snapshot();
        let backups = snapshot.backups?;
        let (_, acknowledged) = backups.iter().find(|(id, _)| *id == backup)?;
        Some(snapshot.accepted.op.0.saturating_sub(acknowledged.0))
    }

    fn hold(&mut self, held: bool) {
        self.actor.work.held = held;
        // The next turn takes what waited, or leaves the view.
        self.actor.more_work = true;
    }
}
