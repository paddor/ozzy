//! Topics created while the broker runs. A topic is a set of partitions
//! that clients reach; each partition is recorded, stored, and placed as a
//! runtime log is.

use super::Creation;
use ozzy_config::{
    LogSizes, LogState, RecordedTopic, TopicDeduplication, TopicDelay, TopicRetention,
};
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, TopicId};
use std::num::NonZeroU64;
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
    /// Partition count. [`crate::Broker::add_partitions`] can raise it later.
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
    /// Partition count that this broker serves, or is about to.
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
}

/// A topic as the catalog decided it, for every broker to hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldTopic {
    /// What partition 0 records of it.
    pub(crate) topic: RecordedTopic,
    /// Bytes per segment file, or the class's `segment_bytes`.
    pub(crate) segment_bytes: Option<u64>,
    /// The sizes the class had when the topic was asked for.
    pub(crate) class: LogSizes,
    /// How many of its partitions, the first ones, start at the source of an
    /// expansion, if this deployment grew from a single broker.
    pub(crate) sourced: u32,
}

impl HeldTopic {
    /// The topic `spec` asks for in a class with the sizes `class`.
    pub(crate) fn new(spec: &TopicSpec, class: LogSizes) -> Self {
        let topic = RecordedTopic {
            id: Uuid::from_bytes(*spec.id.as_bytes()),
            name: spec.name.clone(),
            partitions: spec.partitions,
            first_partitions: None,
            number: 0,
            partitioner_seed: spec.partitioner_seed,
            producer_idle_secs: spec
                .producer_idle_secs
                .unwrap_or_else(|| ozzy_config::Topic::default().producer_idle_secs),
            retention: spec.retention,
            retention_revision: NonZeroU64::MIN,
            deduplication: spec.deduplication,
            delay: spec.delay,
        };
        Self {
            topic,
            segment_bytes: spec.segment_bytes,
            class,
            sourced: 0,
        }
    }

    /// The catalog topic of deployment `cluster`: one partition that keeps
    /// every entry. In a deployment that grew from a single broker it always
    /// starts at the source: a newcomer cannot tell whether the source holds
    /// entries, and two newcomers that vote could elect a leader without them.
    pub(crate) fn catalog(cluster: Uuid) -> Self {
        let id = ozzy_config::catalog_topic_id(cluster);
        let spec = TopicSpec {
            id: TopicId::from_bytes(*id.as_bytes()),
            name: ozzy_config::CATALOG_TOPIC.to_owned(),
            partitions: 1,
            partitioner_seed: 0,
            segment_bytes: None,
            retention: TopicRetention::default(),
            deduplication: None,
            delay: None,
            producer_idle_secs: None,
        };
        Self {
            sourced: 1,
            ..Self::new(&spec, ozzy_config::CATALOG_SIZES)
        }
    }

    /// Whether `other` is the same topic as it was created, by whichever
    /// broker and whatever the class was then.
    pub(crate) fn same_spec(&self, other: &Self) -> bool {
        self.topic == other.topic && self.segment_bytes == other.segment_bytes
    }

    pub(crate) fn id(&self) -> TopicId {
        TopicId::from_bytes(*self.topic.id.as_bytes())
    }

    /// Partition `number` as its shard creates it on the brokers `members`,
    /// which are every broker of the deployment. The partition takes their
    /// order rotated by its number, and its first member leads its first
    /// view.
    pub(crate) fn creation(&self, number: u32, members: &[NodeId]) -> Creation {
        let topic = RecordedTopic {
            number,
            ..self.topic.clone()
        };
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
            class: Some(self.class),
            single: number < self.sourced,
            topic: Some(topic),
        }
    }
}
