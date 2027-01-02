//! Liveness the adapter covers by other means, and a primary's rest.
//!
//! An idle group repeats heartbeats and votes only to prove its voters
//! alive. An adapter with another proof, such as one beat per broker pair,
//! covers a voter here: a backup then waits for no primary contact, and a
//! primary doubts nothing. A resting primary also sends no heartbeat. The
//! adapter owns that proof and uncovers the voter when it fails. It also knows
//! when a link broke, which is no proof that the voter is gone but a good
//! reason to expect it.

use super::{DriverError, ReplicaDriver, Role, VoterIndex, VoterSet};
use crate::Status;
use ozzy_proto::NodeId;
use std::time::Duration;

/// What one view needs to send and hear no longer. The next view starts anew.
#[derive(Debug, Default)]
pub(super) struct Quiet {
    /// Voters whose liveness the adapter proves by other means.
    pub(super) covered: VoterSet,
    /// This primary sends no heartbeat.
    resting: bool,
}

impl ReplicaDriver {
    /// Whether this normal role has nothing outstanding: every accepted
    /// operation is committed, applied, and durable here, and no installed
    /// tail waits for a backup. Only then may heartbeats and votes stop.
    pub fn settled(&self) -> bool {
        let Role::Normal(normal) = &self.role else {
            return false;
        };
        let snapshot = normal.snapshot();
        snapshot.status == Status::Normal
            && snapshot.ready_for_appends
            && snapshot.accepted == snapshot.committed
            && snapshot.applied == snapshot.committed
            && snapshot.journal.durable >= snapshot.accepted.op
            && snapshot.journal_tail.is_none()
            && !self.commit_pending
            && self.activation_pending.is_empty()
    }

    /// Let the adapter's own proof stand in for `voter`'s traffic in this
    /// view. A view change uncovers every voter.
    ///
    /// # Errors
    ///
    /// `NotNormal` outside a normal role, `UnknownVoter` for a node outside
    /// the configuration, and `WrongRole` for the local voter or, on a
    /// backup, any voter but the primary.
    pub fn cover(&mut self, voter: NodeId) -> Result<(), DriverError> {
        let voter = self.configuration.voter_index(voter)?;
        let view = self.require_normal()?.snapshot().scope.view;
        if voter == self.local || (!self.leads(view) && voter != VoterIndex::primary(view)) {
            return Err(crate::ReplicationError::WrongRole.into());
        }
        self.quiet.covered.insert(voter);
        Ok(())
    }

    /// End the cover of `voter`. `heard` is when the adapter's proof last
    /// held: the contact deadline of a backup and the doubt of a primary
    /// count from it, as if the voter had spoken then, or from what the
    /// voter itself sent later.
    pub fn uncover(&mut self, voter: NodeId, heard: Duration) -> Result<(), DriverError> {
        let voter = self.configuration.voter_index(voter)?;
        if !self.quiet.covered.contains(voter) {
            return Ok(());
        }
        self.quiet.covered.remove(voter);
        let heard = heard.min(self.now);
        let Some(normal) = self.normal() else {
            return Ok(());
        };
        if self.leads(normal.snapshot().scope.view) {
            self.timers.backup_heard_at = self.timers.backup_heard_at.max(heard);
        } else {
            let deadline = heard.saturating_add(self.timing.primary_timeout);
            self.timers.contact_deadline = self.timers.contact_deadline.max(deadline);
        }
        Ok(())
    }

    /// The link to `voter` broke. A primary that still runs has a new one and
    /// speaks within moments, so a backup that lost its primary's waits for a
    /// quarter of the primary timeout from now, not for what is left of a whole
    /// one. No cover outlasts the link.
    pub fn link_lost(&mut self, voter: NodeId, now: Duration) -> Result<(), DriverError> {
        self.observe_time(now)?;
        let voter = self.configuration.voter_index(voter)?;
        let Some(normal) = self.normal() else {
            return Ok(());
        };
        if voter == self.local || voter != VoterIndex::primary(normal.snapshot().scope.view) {
            return Ok(());
        }
        let deadline = now.saturating_add(self.timing.primary_timeout / 4);
        if self.quiet.covered.contains(voter) {
            self.quiet.covered.remove(voter);
            self.timers.contact_deadline = deadline;
        } else {
            self.timers.contact_deadline = self.timers.contact_deadline.min(deadline);
        }
        Ok(())
    }

    /// Whether the adapter covers `voter` in this view.
    pub fn covered(&self, voter: NodeId) -> bool {
        self.configuration
            .voter_index(voter)
            .is_ok_and(|voter| self.quiet.covered.contains(voter))
    }

    /// Stop or resume this primary's heartbeat. A resting primary still
    /// announces commits and answers elections. A view change ends the rest.
    pub fn rest(&mut self, resting: bool) {
        if self.resting() && !resting {
            // The next poll sends the heartbeat the rest held back, unless
            // accepted work ended the rest: its PREPARE speaks for this
            // primary, and the heartbeat keeps its time.
            let wait = if self.settled() {
                Duration::ZERO
            } else {
                self.timing.heartbeat
            };
            self.timers.retry_at = self.now.saturating_add(wait);
        }
        self.quiet.resting = resting;
    }

    /// Whether this primary's heartbeat is stopped.
    pub fn resting(&self) -> bool {
        self.quiet.resting
    }
}
