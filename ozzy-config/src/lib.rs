//! Deployment configuration without runtime, transport or filesystem side effects.
//!
//! Parsing does not provision storage. Explicit initialization supplies an identity
//! source; restart validates its persisted result. Local CPU/shard placement never
//! contributes to partition identity or replicated membership.
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "product code is linted without cfg(test)"
    )
)]

mod broker_identity;
mod catalog;
mod derived;
mod expansion;
mod identity;
mod log_record;
mod lookup;
mod peer_record;
mod placement;
mod record;
mod retention;
mod schema;
mod validate;

pub use broker_identity::{BrokerIdentity, PartitionStore, VolumeIdentity};
pub use catalog::{CATALOG_SIZES, CATALOG_TOPIC, CatalogEntry, TopicRoom, catalog_topic_id};
pub use identity::{DeploymentIdentity, PartitionIdentity, TopicIdentity};
pub use log_record::{
    LOG_DIRECTORY, LogExpansion, LogRecord, LogSizes, LogState, RecordedTopic, log_label,
    runtime_partition_ids,
};
pub use peer_record::PeerRecord;
pub use placement::{BrokerPlan, ControllerPlan, HostResources, PartitionPlacement, ShardPlan};
pub use retention::{RetentionChange, TopicRetention};
pub use schema::{
    Admin, Affinity, Broker, ByteRateLimit, Cluster, DEFAULT_OMQ_IO_THREADS, Deployment,
    DeploymentMode, Device, Endpoints, IoBackend, LocalEndpoints, LogClass, MAX_APPEND_BYTES,
    MAX_CLIENTS, MAX_DELAY_ENTRIES, MAX_PARTITION_SEGMENTS, MAX_STORE_SEGMENTS, MemoryPool, Omq,
    PartitionOverride, QueueBudget, ReadBytes, ResourceLimits, Shard, StorageCheck, StorageWorkers,
    Topic, TopicClass, TopicDeduplication, TopicDelay, Topology, segment_fits,
};
pub use validate::{ValidatedDeployment, check_partitions};

/// Invalid input, unsupported settings, or a mismatch with persisted identity.
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    /// Malformed TOML or an unknown setting.
    #[error("invalid TOML: {0}")]
    Parse(#[from] toml::de::Error),
    /// A value violates a deployment invariant.
    #[error("{path}: {reason}")]
    Invalid {
        /// Dotted configuration location.
        path: String,
        /// Human-readable rejection reason.
        reason: String,
    },
    /// Identity serialization failed.
    #[error("cannot encode deployment identity: {0}")]
    Encode(#[from] toml::ser::Error),
}

/// A version 8 UUID of the first 16 bytes `hasher` yields. The version
/// bits make it nonzero.
pub(crate) fn hashed_id(hasher: &blake3::Hasher) -> uuid::Uuid {
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    uuid::Builder::from_custom_bytes(bytes).into_uuid()
}

pub(crate) fn invalid(path: impl Into<String>, reason: impl Into<String>) -> ConfigError {
    ConfigError::Invalid {
        path: path.into(),
        reason: reason.into(),
    }
}
