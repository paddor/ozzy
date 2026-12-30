//! Tells the frontend who leads the shard's partitions, and the broker's log
//! when that moved: one line for all partitions once they settled, since a
//! failover moves many at once.

use crate::StartupError;
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, directory::RouteState};
use ozzy_runtime::{
    frontend::Port,
    profiling::{Level, log},
    replica_actor::{LeaderMoves, PartitionActors, RoutePublisher},
};
use std::{task::Context, time::Duration};

/// How long leaders may move before the log says so.
const SETTLE: Duration = Duration::from_secs(2);
/// Routes one turn publishes.
const TURN: usize = 16;

pub(super) struct Leads {
    routes: RoutePublisher,
    local: NodeId,
    /// When the log says what moved.
    due: Option<Duration>,
}

impl Leads {
    pub(super) fn new(
        actors: &PartitionActors,
        published: &[(GroupId, PartitionIncarnation)],
        local: NodeId,
    ) -> Result<Self, StartupError> {
        Ok(Self {
            routes: RoutePublisher::new(actors, published, TURN).map_err(super::failure)?,
            local,
            due: None,
        })
    }

    /// Follow one more partition, from the state of it the frontend holds.
    pub(super) fn insert(
        &mut self,
        actors: &PartitionActors,
        held: RouteState,
    ) -> Result<(), StartupError> {
        self.routes.insert(actors, held).map_err(super::failure)
    }

    /// Let go of `group` before its actor leaves the shard.
    pub(super) fn remove(&mut self, group: GroupId) {
        self.routes.remove(group);
    }

    /// Publish and log what changed in the partitions that `actors` just
    /// visited.
    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        now: Duration,
        actors: &PartitionActors,
        port: &mut Port,
    ) -> Result<(), StartupError> {
        self.routes
            .observe(actors, &actors.visited().groups)
            .map_err(super::failure)?;
        let _ = self
            .routes
            .poll_progress(cx, port)
            .map_err(super::failure)?;
        if self.routes.leaders_moved() && now >= *self.due.get_or_insert(now.saturating_add(SETTLE))
        {
            self.due = None;
            if let Some(message) = message(self.routes.take_leader_moves(self.local)) {
                log(Level::Info, &message);
            }
        }
        Ok(())
    }

    /// When the log is due without a wakeup.
    pub(super) const fn next_deadline(&self) -> Option<Duration> {
        self.due
    }
}

/// What the log says about `moves`: nothing if they led back, or were between
/// other brokers.
fn message(moves: LeaderMoves) -> Option<String> {
    let LeaderMoves {
        gained,
        lost,
        leads,
        partitions,
    } = moves;
    (gained + lost > 0).then(|| {
        format!("leads {leads} of {partitions} partitions now: took over {gained}, gave up {lost}")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_moves_from_or_to_this_broker_are_logged() {
        let still = LeaderMoves {
            leads: 3,
            partitions: 9,
            ..LeaderMoves::default()
        };
        assert_eq!(message(still), None);
        let over = LeaderMoves {
            gained: 2,
            leads: 5,
            ..still
        };
        assert_eq!(
            message(over).as_deref(),
            Some("leads 5 of 9 partitions now: took over 2, gave up 0")
        );
    }
}
