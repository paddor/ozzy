use serde::{Deserialize, Serialize};
use std::num::{NonZeroU32, NonZeroU64};
use uuid::Uuid;

use crate::{ConfigError, TopicDeduplication, TopicDelay, TopicRetention};

/// The directory below a device root that holds the records and the stores
/// of runtime logs.
pub const LOG_DIRECTORY: &str = "logs";

/// The name of log `id` on disk: its store directory below
/// [`LOG_DIRECTORY`], and the stem of the files beside it.
pub fn log_label(id: Uuid) -> String {
    id.simple().to_string()
}

/// The sizes of a log. They stay as they were when it was created.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogSizes {
    /// Physical bytes per segment file.
    pub segment_bytes: u64,
    /// Maximum canonical append body.
    pub max_append_bytes: u64,
}

/// One broker's durable record of a log created at run time. It is written
/// before the store is formatted and kept after the log is deleted, so a
/// log ID is formatted at most once on a broker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogRecord {
    /// Persistent cluster namespace.
    pub cluster: Uuid,
    /// Persistent local broker ID.
    pub broker: Uuid,
    /// The log's ID, which is its replication group ID.
    pub log: Uuid,
    /// Record namespace of the log's one partition.
    pub incarnation: Uuid,
    /// One or three member brokers. The first leads the first view.
    pub members: Vec<Uuid>,
    /// Persistent containing volume ID.
    pub volume: Uuid,
    /// Persistent local journal-store ID.
    pub store: Uuid,
    /// Store incarnation fenced against obsolete physical work.
    pub generation: u64,
    /// Bytes per segment file, fixed when the log was created.
    pub segment_bytes: u64,
    /// Maximum append body, fixed when the log was created.
    pub max_append_bytes: u64,
    /// How far creation or deletion got.
    pub state: LogState,
    /// The expansion this log's copies started in. Absent for a log that
    /// started empty on every member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expansion: Option<LogExpansion>,
    /// The topic this log is a partition of. Absent for a log only the
    /// embedder reaches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<RecordedTopic>,
}

/// The part of one broker's copy in the expansion of a single broker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogExpansion {
    /// The member whose history every other copy takes.
    pub source: Uuid,
    /// This copy never held that history, so it never voted: it may take it
    /// on the source's word alone.
    pub newcomer: bool,
}

/// What one partition of a topic created at run time records of its
/// topic. Every partition of the topic, on every broker, holds the same
/// facts beside its own number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordedTopic {
    /// Persistent topic ID. Never reused.
    pub id: Uuid,
    /// Topic name.
    pub name: String,
    /// Partition count of the topic. It only grows.
    pub partitions: u32,
    /// The count the topic was created with, if it has more by now. Its
    /// consumer groups keep their coordinators among these partitions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_partitions: Option<NonZeroU32>,
    /// Zero-based number of this partition.
    pub number: u32,
    /// Seed shared by SDK keyed partition routing.
    pub partitioner_seed: u64,
    /// Idle producer session expiry in seconds.
    pub producer_idle_secs: u64,
    /// Retention targets per partition.
    #[serde(default)]
    pub retention: TopicRetention,
    /// The number of `retention`: 1 as created, then the catalog's for each
    /// change, always a higher one.
    pub retention_revision: NonZeroU64,
    /// Optional first-wins deduplication.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deduplication: Option<TopicDeduplication>,
    /// Optional delayed delivery.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delay: Option<TopicDelay>,
}

/// Separates these IDs from every other use of the hash.
const PARTITION_CONTEXT: &str = "ozzy-config 2026-12 runtime topic partition identity";

/// The replication group and the incarnation of partition `number` of the
/// runtime topic `topic`. Every broker computes the same pair, and a new
/// topic ID gives new ones.
pub fn runtime_partition_ids(topic: Uuid, number: u32) -> (Uuid, Uuid) {
    let derive = |kind: u8| {
        let mut hasher = blake3::Hasher::new_derive_key(PARTITION_CONTEXT);
        hasher.update(topic.as_bytes());
        hasher.update(&[kind]);
        hasher.update(&number.to_le_bytes());
        crate::hashed_id(&hasher)
    };
    (derive(1), derive(2))
}

impl RecordedTopic {
    /// How many partitions coordinate consumer groups: those the topic was
    /// created with.
    pub fn coordinators(&self) -> u32 {
        self.first_partitions
            .map_or(self.partitions, NonZeroU32::get)
    }

    /// This topic with `partitions` partitions, more than it has.
    #[must_use]
    pub fn grown(&self, partitions: u32) -> Self {
        Self {
            partitions,
            first_partitions: NonZeroU32::new(self.coordinators()),
            ..self.clone()
        }
    }

    /// Whether `other` records the same topic, whatever its retention
    /// targets are and however many partitions it has now.
    pub fn same_topic(&self, other: &Self) -> bool {
        self.coordinators() == other.coordinators()
            && *other
                == Self {
                    partitions: other.partitions,
                    first_partitions: other.first_partitions,
                    retention: other.retention,
                    retention_revision: other.retention_revision,
                    ..self.clone()
                }
    }

    /// Whether this record has other targets or more partitions than the
    /// older `other` of the same partition.
    fn newer_than(&self, other: &Self) -> bool {
        self.retention_revision > other.retention_revision || self.partitions > other.partitions
    }

    /// Check the name, the partition count and number, and the policies as
    /// a configured topic with segments of `segment_bytes` is checked. The
    /// catalog topic alone has a name no configured topic may have.
    pub fn validate(&self, segment_bytes: u64) -> Result<(), ConfigError> {
        if self.name != crate::CATALOG_TOPIC {
            crate::validate::safe_name(&self.name, "topic")?;
        }
        crate::validate::require(
            !self.id.is_nil() && self.partitions > 0 && self.number < self.partitions,
            "topic",
            "topic needs an ID, a partition count, and a partition number below it",
        )?;
        crate::validate::require(
            self.coordinators() <= self.partitions,
            "topic.first_partitions",
            "a topic never has fewer partitions than it was created with",
        )?;
        // Records and catalog entries are TOML, whose integers are signed.
        crate::validate::require(
            i64::try_from(self.partitioner_seed).is_ok(),
            "topic.partitioner_seed",
            "partitioner_seed must be below 2^63",
        )?;
        crate::validate::validate_policies(
            &crate::validate::Policies {
                segment_bytes,
                retention: self.retention,
                deduplication: self.deduplication,
                delay: self.delay,
                producer_idle_secs: self.producer_idle_secs,
            },
            "topic",
        )
    }
}

/// Lifecycle of a runtime log on one broker. It only moves forward.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum LogState {
    /// Recorded; the store may be missing or partial. It never served.
    Creating,
    /// Formatted. The broker opens it at every start.
    Ready,
    /// Being removed. It is never opened again.
    Deleting,
    /// Removed. The record stays, so the ID is never formatted again.
    Deleted,
}

impl LogRecord {
    /// The sizes the log was created with.
    pub const fn sizes(&self) -> LogSizes {
        LogSizes {
            segment_bytes: self.segment_bytes,
            max_append_bytes: self.max_append_bytes,
        }
    }

    /// Whether `other` records the same log with the same members and class,
    /// whatever its store, state, retention targets, and the partition count
    /// of its topic, and however far its expansion got.
    pub fn same_log(&self, other: &Self) -> bool {
        (self.cluster, self.broker, self.log, self.incarnation)
            == (other.cluster, other.broker, other.log, other.incarnation)
            && self.members == other.members
            && self.sizes() == other.sizes()
            && self.expansion.map(|expansion| expansion.source)
                == other.expansion.map(|expansion| expansion.source)
            && match (&self.topic, &other.topic) {
                (Some(topic), Some(other)) => topic.same_topic(other),
                (None, None) => true,
                _ => false,
            }
    }

    /// This record with the topic as `other`, the same log, has it, if that
    /// has newer retention targets or more partitions.
    pub fn with_newer_topic(&self, other: &Self) -> Option<Self> {
        let (held, topic) = (self.topic.as_ref()?, other.topic.as_ref()?);
        topic.newer_than(held).then(|| Self {
            topic: Some(topic.clone()),
            ..self.clone()
        })
    }

    /// This record for a copy that may have voted, on this store or on one
    /// it lost: no newcomer to its expansion.
    #[must_use]
    pub fn voter(&self) -> Self {
        let mut record = self.clone();
        if let Some(expansion) = &mut record.expansion {
            expansion.newcomer = false;
        }
        record
    }

    /// This record as its broker alone keeps the log, before an expansion.
    #[must_use]
    pub fn alone(&self) -> Self {
        Self {
            members: vec![self.broker],
            expansion: None,
            ..self.clone()
        }
    }

    /// This record in `state`.
    #[must_use]
    pub fn with_state(&self, state: LogState) -> Self {
        Self {
            state,
            ..self.clone()
        }
    }

    /// Encode a checksummed record.
    pub fn encode(&self) -> Result<String, ConfigError> {
        crate::record::encode("log", self)
    }

    /// Check integrity and parse a record.
    pub fn decode(input: &str) -> Result<Self, ConfigError> {
        crate::record::decode("log", input)
    }
}
