//! Logs and topics created and deleted while the broker runs. The caller
//! orders creation and deletion across brokers; each broker keeps only its
//! own durable record of every log and of every topic partition.

pub(crate) mod registry;
mod setup;
pub(crate) mod stops;
mod table;
mod topics;

pub use ozzy_config::LogState;
pub(crate) use setup::{LogSetup, topology};
pub(crate) use table::{LogTable, TopicRef};
pub use topics::{TopicSpec, TopicStatus};

use ozzy_config::{LogRecord, RecordedTopic};
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation};
use tokio::sync::oneshot;

/// A log to create. Every member broker is given the same spec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogSpec {
    /// The log's ID and replication group. Never reused, on any broker.
    pub id: GroupId,
    /// Record namespace of the log. Never reused.
    pub incarnation: PartitionIncarnation,
    /// One broker for a local log, or all three for a replicated one. The
    /// first leads the first view.
    pub members: Vec<NodeId>,
    /// Bytes per segment file, or the class's `segment_bytes`. An idle log
    /// holds one segment on disk and a log at most 256, so small segments
    /// suit many small logs and large ones a busy or large log. Fixed at
    /// creation.
    pub segment_bytes: Option<u64>,
}

/// One log or topic partition for its shard to create.
#[derive(Debug, Clone)]
pub(crate) struct Creation {
    pub(crate) id: GroupId,
    pub(crate) incarnation: PartitionIncarnation,
    pub(crate) members: Vec<NodeId>,
    pub(crate) segment_bytes: Option<u64>,
    /// The topic this is a partition of, with its number.
    pub(crate) topic: Option<RecordedTopic>,
}

impl From<LogSpec> for Creation {
    fn from(spec: LogSpec) -> Self {
        Self {
            id: spec.id,
            incarnation: spec.incarnation,
            members: spec.members,
            segment_bytes: spec.segment_bytes,
            topic: None,
        }
    }
}

/// Why a broker did not create a log or a topic.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CreateError {
    /// The deployment configures no class for runtime logs, or none for
    /// runtime topics.
    #[error("no runtime class is configured")]
    Disabled,
    /// The spec names no valid member set for this broker, or a topic its
    /// class does not admit.
    #[error("invalid spec: {0}")]
    Invalid(&'static str),
    /// The ID belongs to a log or topic with another spec, or the name to
    /// another topic.
    #[error("the log or topic exists with another spec")]
    Exists,
    /// The ID was deleted here. It is never formatted again.
    #[error("the log or topic was deleted")]
    Deleted,
    /// The broker holds its configured number of logs, topics, or topic
    /// partitions.
    #[error("the broker holds its configured number of logs or topics")]
    Full,
    /// It is being created, the shard's queue is full, or the broker
    /// still reads its records. Try again.
    #[error("the log, topic, or shard is busy")]
    Busy,
    /// Storage or the frontend refused. It is not usable; a restart cleans
    /// it up.
    #[error("creation failed: {0}")]
    Failed(String),
    /// The broker stopped.
    #[error("the broker stopped")]
    Stopped,
}

/// Why a broker did not delete a log or a topic.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DeleteError {
    /// This broker never held it.
    #[error("unknown log or topic")]
    Unknown,
    /// It is being created or deleted, the shard's queue is full, or the
    /// broker still reads its records.
    #[error("the log, topic, or shard is busy")]
    Busy,
    /// Storage refused. It stays deleted; a restart finishes removal.
    #[error("deletion failed: {0}")]
    Failed(String),
    /// The broker stopped.
    #[error("the broker stopped")]
    Stopped,
}

/// The ID and replication group of a recorded log.
pub(crate) fn group(record: &LogRecord) -> GroupId {
    GroupId::from_bytes(*record.log.as_bytes())
}

/// One request from the broker handle to the shard that owns the log.
#[derive(Debug)]
pub(crate) enum Command {
    Create {
        creation: Box<Creation>,
        reply: oneshot::Sender<Result<(), CreateError>>,
    },
    Delete {
        id: GroupId,
        reply: oneshot::Sender<Result<(), DeleteError>>,
    },
}

/// Commands one shard may have queued.
pub(crate) const COMMANDS: usize = 64;
