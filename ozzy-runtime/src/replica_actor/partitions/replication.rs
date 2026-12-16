//! Broker replication input, follower receive windows and link fences,
//! delivered to the owning partition actor.

use super::{PartitionActor, PartitionActors, PartitionError, SessionReplacement};
use omq_tokio::Message;
use ozzy_proto::{GroupId, LinkSessionId, NodeId};
use std::time::Duration;

impl PartitionActors {
    /// Synchronous bounded delivery after shared frontend admission. The actor
    /// validates the complete protocol command and its own current link session.
    /// Local partitions have no broker replication commands.
    pub fn receive(
        &mut self,
        group: GroupId,
        message: &Message,
        now: Duration,
    ) -> Result<(), PartitionError> {
        let slot = *self.index.get(&group).ok_or(PartitionError::Unknown)?;
        self.observe(now)?;
        self.touch(slot);
        match &mut self.slots[slot].actor {
            PartitionActor::Local(_) => Err(PartitionError::Mode),
            PartitionActor::Replicated(actor) => actor
                .receive(message, now)
                .map_err(|source| PartitionError::Replica { group, source }),
            PartitionActor::Recovering(actor) => actor
                .receive(message, now)
                .map_err(|source| PartitionError::Replica { group, source }),
        }
    }

    /// Bounded follower delivery; false leaves one PEER repair with its shard.
    pub fn receive_data(
        &mut self,
        group: GroupId,
        message: &Message,
        now: Duration,
    ) -> Result<bool, PartitionError> {
        let slot = *self.index.get(&group).ok_or(PartitionError::Unknown)?;
        self.observe(now)?;
        let (consumed, changed) = match &mut self.slots[slot].actor {
            PartitionActor::Replicated(actor) => {
                let committed = actor.status().normal.map(|normal| normal.committed);
                let consumed = actor
                    .receive_data(message, now)
                    .map_err(|source| PartitionError::Replica { group, source })?;
                (
                    consumed,
                    committed != actor.status().normal.map(|normal| normal.committed),
                )
            }
            PartitionActor::Local(_) | PartitionActor::Recovering(_) => (true, false),
        };
        if consumed || changed {
            self.touch(slot);
        }
        Ok(consumed)
    }

    /// Apply one independently established link fence to its partition actor.
    pub fn replace_session(
        &mut self,
        group: GroupId,
        peer: NodeId,
        SessionReplacement {
            expected,
            replacement,
        }: SessionReplacement,
        now: Duration,
    ) -> Result<bool, PartitionError> {
        let slot = *self.index.get(&group).ok_or(PartitionError::Unknown)?;
        self.observe(now)?;
        self.touch(slot);
        match &mut self.slots[slot].actor {
            PartitionActor::Local(_) => Err(PartitionError::Mode),
            PartitionActor::Replicated(actor) => actor
                .replace_session(peer, expected, replacement, now)
                .map_err(|source| PartitionError::Replica { group, source }),
            PartitionActor::Recovering(actor) => actor
                .replace_session(peer, expected, replacement, now)
                .map_err(|source| PartitionError::Replica { group, source }),
        }
    }

    /// Fence one independently observed disconnect on its partition actor.
    pub fn disconnect_session(
        &mut self,
        group: GroupId,
        peer: NodeId,
        expected: LinkSessionId,
        now: Duration,
    ) -> Result<bool, PartitionError> {
        let slot = *self.index.get(&group).ok_or(PartitionError::Unknown)?;
        self.observe(now)?;
        self.touch(slot);
        match &mut self.slots[slot].actor {
            PartitionActor::Local(_) => Err(PartitionError::Mode),
            PartitionActor::Replicated(actor) => actor
                .disconnect_session(peer, expected, now)
                .map_err(|source| PartitionError::Replica { group, source }),
            PartitionActor::Recovering(actor) => actor
                .disconnect_session(peer, expected, now)
                .map_err(|source| PartitionError::Replica { group, source }),
        }
    }
}
