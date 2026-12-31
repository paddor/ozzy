//! Logs and topics created and deleted while the broker runs. The caller
//! orders creation and deletion across brokers; each broker keeps only its
//! own durable record of every log and of every topic partition.

pub(crate) mod registry;
pub(crate) mod room;
mod setup;
pub(crate) mod stops;
mod table;
mod topics;

pub use ozzy_config::LogState;
pub(crate) use setup::{LogSetup, topology};
pub(crate) use table::{LogTable, TopicRef};
pub(crate) use topics::HeldTopic;
pub use topics::{TopicSpec, TopicStatus};

use ozzy_config::{LogRecord, LogSizes, RecordedTopic};
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, admin::RefusalKind};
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
    /// suit many small logs and large ones a busy or large log. A copy that
    /// was away can take twice that until it caught up. Fixed at creation.
    pub segment_bytes: Option<u64>,
}

/// One log or topic partition for its shard to create.
#[derive(Debug, Clone)]
pub(crate) struct Creation {
    pub(crate) id: GroupId,
    pub(crate) incarnation: PartitionIncarnation,
    pub(crate) members: Vec<NodeId>,
    /// Bytes per segment file, or those of the class.
    pub(crate) segment_bytes: Option<u64>,
    /// The sizes of the class it is created in, or `None` for those the
    /// broker's class of logs has now.
    pub(crate) class: Option<LogSizes>,
    /// Whether it starts at the source of an expansion, if this deployment
    /// grew from a single broker.
    pub(crate) single: bool,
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
            class: None,
            single: false,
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
    #[error("the configuration has no [runtime_topics] or [logs] for it")]
    Disabled,
    /// The spec names no valid member set for this broker, or a topic its
    /// class does not admit.
    #[error("invalid spec: {0}")]
    Invalid(String),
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
    /// Storage or the frontend refused. The same call may be repeated. It
    /// answers `Busy` until a restart if the store was complete.
    #[error("creation failed: {0}")]
    Failed(String),
    /// The broker stopped.
    #[error("the broker stopped")]
    Stopped,
}

impl CreateError {
    /// What an admin is told that it is.
    pub(crate) const fn kind(&self) -> RefusalKind {
        match self {
            Self::Disabled | Self::Invalid(_) => RefusalKind::Invalid,
            Self::Exists | Self::Deleted => RefusalKind::Exists,
            Self::Full => RefusalKind::Full,
            Self::Busy => RefusalKind::Busy,
            Self::Failed(_) | Self::Stopped => RefusalKind::Failed,
        }
    }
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
    /// Storage refused. It stays deleted: another call or a restart finishes
    /// the removal, and that of a topic the broker itself, a little later.
    #[error("deletion failed: {0}")]
    Failed(String),
    /// The broker stopped.
    #[error("the broker stopped")]
    Stopped,
}

impl DeleteError {
    /// What an admin is told that it is.
    pub(crate) const fn kind(&self) -> RefusalKind {
        match self {
            Self::Unknown => RefusalKind::Unknown,
            Self::Busy => RefusalKind::Busy,
            Self::Failed(_) | Self::Stopped => RefusalKind::Failed,
        }
    }
}

/// Why a broker did not change the retention targets of a topic or give it
/// more partitions.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ChangeError {
    /// No topic created at run time has this ID. The configuration fixes its
    /// own topics.
    #[error("no topic created at run time has this ID")]
    Unknown,
    /// The topic cannot have these targets or this many partitions.
    #[error("invalid change: {0}")]
    Invalid(String),
    /// The brokers have no room for that many partitions.
    #[error("the broker holds its configured number of partitions")]
    Full,
    /// Other requests take all the room. Try again.
    #[error("the broker is busy")]
    Busy,
    /// Storage or the catalog refused. The change may still take effect.
    #[error("the change failed: {0}")]
    Failed(String),
    /// The broker stopped.
    #[error("the broker stopped")]
    Stopped,
}

impl ChangeError {
    /// What an admin is told that it is.
    pub(crate) const fn kind(&self) -> RefusalKind {
        match self {
            Self::Unknown => RefusalKind::Unknown,
            Self::Invalid(_) => RefusalKind::Invalid,
            Self::Full => RefusalKind::Full,
            Self::Busy => RefusalKind::Busy,
            Self::Failed(_) | Self::Stopped => RefusalKind::Failed,
        }
    }
}

impl From<CreateError> for ChangeError {
    /// What kept this broker from holding the topic as it is to be.
    fn from(error: CreateError) -> Self {
        match error {
            CreateError::Invalid(reason) => Self::Invalid(reason),
            CreateError::Full => Self::Full,
            CreateError::Busy => Self::Busy,
            CreateError::Stopped => Self::Stopped,
            CreateError::Failed(reason) => Self::Failed(reason),
            other => Self::Failed(other.to_string()),
        }
    }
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
    /// Where the log ends, once this broker's copy votes and has applied all
    /// it holds. `None` before.
    End {
        id: GroupId,
        reply: oneshot::Sender<Option<u64>>,
    },
}

/// Commands one shard may have queued.
pub(crate) const COMMANDS: usize = 64;
