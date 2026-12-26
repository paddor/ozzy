//! A primary handing its group to another voter by leaving its view.

use super::{DriverError, ReplicaDriver, Role};
use crate::{ReplicationError, ViewChangeError};
use ozzy_proto::NodeId;
use std::time::Duration;

impl ReplicaDriver {
    /// Leave the view this primary leads for the smallest later view that
    /// `target` leads, and return that view. `None` while an accepted
    /// operation is uncommitted: the caller stops admission and asks again.
    ///
    /// The election is the ordinary one. `target` leads only if it installs
    /// the view; a silent target costs one more election.
    ///
    /// A primary that still installs its view may hand over only to the voter
    /// whose log it selected. It does so once that voter told it that it
    /// retired what this copy needs next: a primary has nobody to take a
    /// checkpoint from, a backup of that voter does. This copy keeps its old
    /// log and its old report. The selected log outranks that one, so two
    /// copies cannot hand over to each other.
    ///
    /// # Errors
    ///
    /// `WrongRole` unless this voter is the primary, ready or installing the
    /// log of `target`, and `target` another voter; `UnknownVoter` for a node
    /// outside the configuration. `Expanding` in the expansion view: no other
    /// copy votes yet, and a source that left the view is no longer enough for
    /// the first of them to recover from.
    pub fn step_down(&mut self, target: NodeId, now: Duration) -> Result<Option<u64>, DriverError> {
        self.observe_time(now)?;
        self.require_healthy()?;
        let index = self.configuration.voter_index(target)?;
        let scope = self.scope();
        if index == self.local || !self.leads(scope.view) {
            return Err(ReplicationError::WrongRole.into());
        }
        match &self.role {
            Role::Normal(normal) => {
                let snapshot = normal.snapshot();
                if !snapshot.ready_for_appends {
                    return Err(ReplicationError::WrongRole.into());
                }
                if snapshot.expanding {
                    return Err(ReplicationError::Expanding.into());
                }
                if snapshot.accepted != snapshot.committed {
                    return Ok(None);
                }
            }
            Role::Installing(installing)
                if installing.ticket().scope() == scope
                    && installing.ticket().source().voter == target => {}
            _ => return Err(ReplicationError::WrongRole.into()),
        }
        let view = index
            .next_led(scope.view)
            .ok_or(ViewChangeError::ViewExhausted)?;
        self.change_view(view)?;
        Ok(Some(view))
    }
}
