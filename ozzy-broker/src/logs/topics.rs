//! Topics created while the broker runs. A topic is a set of partitions
//! that clients reach; each partition is recorded, stored, and placed as a
//! runtime log is.

use super::Creation;
use ozzy_config::{LogState, RecordedTopic, TopicDeduplication, TopicDelay, TopicRetention};
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, TopicId};
use uuid::Uuid;

/// A topic to create. It lives on every broker of the deployment.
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
    /// Seed shared by SDK keyed partition routing, below 2^63.
    pub partitioner_seed: u64,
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
        let id = Uuid::from_bytes(*self.id.as_bytes());
        let (group, _) = ozzy_config::runtime_partition_ids(id, number);
        GroupId::from_bytes(*group.as_bytes())
    }

    /// The catalog topic of deployment `cluster`: one partition that keeps
    /// every entry.
    pub(crate) fn catalog(cluster: Uuid) -> Self {
        let id = ozzy_config::catalog_topic_id(cluster);
        Self {
            id: TopicId::from_bytes(*id.as_bytes()),
            name: ozzy_config::CATALOG_TOPIC.to_owned(),
            partitions: 1,
            partitioner_seed: 0,
            segment_bytes: None,
            retention: TopicRetention::default(),
            deduplication: None,
            delay: None,
            producer_idle_secs: None,
        }
    }

    /// The topic an applied catalog entry creates.
    pub(crate) fn recorded_as(topic: &RecordedTopic, segment_bytes: Option<u64>) -> Self {
        Self {
            id: TopicId::from_bytes(*topic.id.as_bytes()),
            name: topic.name.clone(),
            partitions: topic.partitions,
            partitioner_seed: topic.partitioner_seed,
            segment_bytes,
            retention: topic.retention,
            deduplication: topic.deduplication,
            delay: topic.delay,
            producer_idle_secs: Some(topic.producer_idle_secs),
        }
    }

    /// What partition `number` records of its topic.
    pub(crate) fn recorded(&self, number: u32) -> RecordedTopic {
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

    /// Partition `number` as its shard creates it on the brokers `members`,
    /// which are every broker of the deployment. The partition takes their
    /// order rotated by its number, and its first member leads its first
    /// view.
    pub(crate) fn creation(&self, number: u32, members: &[NodeId]) -> Creation {
        let topic = self.recorded(number);
        let (group, incarnation) = ozzy_config::runtime_partition_ids(topic.id, number);
        let mut members = members.to_vec();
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
