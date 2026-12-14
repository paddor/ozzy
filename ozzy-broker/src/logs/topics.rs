//! Topics created while the broker runs. A topic is a set of partitions
//! that clients reach; each partition is recorded, stored, and placed as a
//! runtime log is.

use super::Creation;
use ozzy_config::{LogState, RecordedTopic, TopicDeduplication, TopicDelay, TopicRetention};
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, TopicId};
use uuid::Uuid;

/// A topic to create. Every broker is given the same spec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicSpec {
    /// The topic's ID. Never reused, on any broker. The replication group
    /// and the incarnation of each partition follow from it.
    pub id: TopicId,
    /// The name clients look the topic up by. No other topic that exists
    /// has it; a deleted topic's name is free again.
    pub name: String,
    /// Fixed partition count.
    pub partitions: u32,
    /// Seed shared by SDK keyed partition routing.
    pub partitioner_seed: u64,
    /// Every broker of the deployment. Partition `n` takes this order
    /// rotated by `n`, and its first member leads its first view.
    pub members: Vec<NodeId>,
    /// Bytes per segment file, or the class's `segment_bytes`. Fixed at
    /// creation.
    pub segment_bytes: Option<u64>,
    /// Retention targets per partition.
    pub retention: TopicRetention,
    /// Optional first-wins deduplication. Its `max_entries` is at least
    /// the records one APPEND may carry.
    pub deduplication: Option<TopicDeduplication>,
    /// Optional delayed delivery, not together with deduplication. Its
    /// `max_entries` is at least the records one APPEND may carry.
    pub delay: Option<TopicDelay>,
    /// Seconds an idle producer session is kept, or those of a configured
    /// topic that names none.
    pub producer_idle_secs: Option<u64>,
}

/// A runtime topic on one broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicStatus {
    /// The topic's ID.
    pub id: TopicId,
    /// The topic's name.
    pub name: String,
    /// Fixed partition count.
    pub partitions: u32,
    /// `Ready` once every partition serves on this broker; `Deleted` once
    /// every partition is gone.
    pub state: LogState,
}

impl TopicSpec {
    /// The replication group of partition `number`.
    pub fn group(&self, number: u32) -> GroupId {
        self.creation(number).id
    }

    /// What partition `number` records of its topic.
    fn recorded(&self, number: u32) -> RecordedTopic {
        RecordedTopic {
            id: Uuid::from_bytes(*self.id.as_bytes()),
            name: self.name.clone(),
            partitions: self.partitions,
            number,
            partitioner_seed: self.partitioner_seed,
            producer_idle_secs: self
                .producer_idle_secs
                .unwrap_or_else(|| ozzy_config::Topic::default().producer_idle_secs),
            retention: self.retention,
            deduplication: self.deduplication,
            delay: self.delay,
        }
    }

    /// Partition `number` as its shard creates it.
    pub(crate) fn creation(&self, number: u32) -> Creation {
        let topic = self.recorded(number);
        let (group, incarnation) = ozzy_config::runtime_partition_ids(topic.id, number);
        let mut members = self.members.clone();
        if !members.is_empty() {
            let first = number as usize % members.len();
            members.rotate_left(first);
        }
        Creation {
            id: GroupId::from_bytes(*group.as_bytes()),
            incarnation: PartitionIncarnation::from_bytes(*incarnation.as_bytes()),
            members,
            segment_bytes: self.segment_bytes,
            topic: Some(topic),
        }
    }
}
