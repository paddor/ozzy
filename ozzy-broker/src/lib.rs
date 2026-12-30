//! Broker provisioning, startup checks and shared device execution.
//!
//! Offline filesystem checks run before workers start. Device pools and
//! application shards follow validated placement. Shard factories initialize
//! partition actors and publish readiness on their application threads.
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

mod actors;
mod admin;
mod catalog;
mod checked;
mod devices;
mod expand;
mod files;
mod format;
mod frontend;
mod host;
mod joining;
mod journals;
mod logs;
mod origins;
mod placement;
mod provision;
mod remedy;
mod replacement;
mod serving;
mod shards;
mod volumes;
// Kept as a crate path so the Loom tests can substitute their model.
use ozzy_io::signal;

pub use actors::ActorSettings;
use actors::StartedPartition;
pub use checked::{
    CheckedConfig, check_config, initialize_broker_identity, initialize_identity,
    load_broker_identity, load_deployment,
};
pub use devices::{DevicePools, ShardIo};
pub use expand::{expand, expand_topics};
pub use format::format_partition_journals;
use frontend::{
    BrokerFrontend, ClientFrontend, FollowerRoutes, Frontend, FrontendPlan, PublicationAdmission,
    RemoteBrokers, TransportLimits,
};
pub use host::host_resources;
use journals::StorageCheckPace;
pub use journals::{
    Expansion, JournalConfig, JournalPlan, OpenedPartition, PartitionAuthority, PartitionJournal,
    RecoveryIntent, RecoverySelection, check_partition_limits,
};
pub use logs::{
    CreateError, DeleteError, LogSpec, LogState, RetentionError, TopicSpec, TopicStatus,
};
pub use ozzy_runtime::log;
pub use provision::{provision, provision_replacement};
pub use replacement::replace_broker;
pub use serving::{Broker, ServingContext, ShardStorage, StorageOwner};
pub use shards::{ApplicationShards, ShardContext, ShardMemory};
pub use volumes::{check_mounted, check_volumes, initialize_new_volumes, initialize_volumes};

use std::path::PathBuf;

/// Configuration or offline filesystem failure. Never triggers implicit bootstrap.
#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    #[error(transparent)]
    /// Deployment or persistent identity validation failed.
    Config(#[from] ozzy_config::ConfigError),
    #[error("{path}: {source}")]
    /// An offline filesystem operation failed.
    Io {
        /// Exact affected journal or filesystem path.
        path: PathBuf,
        #[source]
        /// Underlying file, backend, or journal failure.
        source: std::io::Error,
    },
    #[error("cannot discover effective host resources: {0}")]
    /// Effective host resources could not be discovered.
    Host(String),
    #[error("storage controller {controller}: {source}")]
    /// A shared physical storage backend could not start.
    Device {
        /// Configured shared physical backend owner name.
        controller: String,
        #[source]
        /// Underlying file, backend, or journal failure.
        source: std::io::Error,
    },
    #[error("application shard {shard}: {reason}")]
    /// Application owner startup or execution failed.
    Shard {
        /// Broker-local application owner ID.
        shard: u32,
        /// Owner startup or execution failure.
        reason: String,
    },
    #[error("application runtime: {0}")]
    /// The application runtime could not start or complete its work.
    Runtime(String),
    #[error("broker frontend: {0}")]
    /// The transport owner could not bind or start.
    Frontend(String),
    #[error("partition journal {path}: {source}")]
    /// A partition journal could not open or recover.
    Journal {
        /// Exact affected journal or filesystem path.
        path: PathBuf,
        #[source]
        /// Underlying file, backend, or journal failure.
        source: ozzy_runtime::replica_journal::JournalError,
    },
    #[error("{source}. {remedy}")]
    /// This broker cannot start with a store it has, or lacks one.
    Store {
        #[source]
        /// What is wrong with it.
        source: Box<Self>,
        /// What an operator can do about it.
        remedy: String,
    },
}

pub(crate) fn io_error(path: impl Into<PathBuf>, source: std::io::Error) -> StartupError {
    StartupError::Io {
        path: path.into(),
        source,
    }
}

impl StartupError {
    /// Whether a device had no room for a file.
    pub(crate) fn lacks_room(&self) -> bool {
        use std::io::ErrorKind::{QuotaExceeded, StorageFull};
        match self {
            Self::Io { source, .. } => matches!(source.kind(), StorageFull | QuotaExceeded),
            Self::Journal { source, .. } => source.is_full_device(),
            Self::Store { source, .. } => source.lacks_room(),
            _ => false,
        }
    }
}

/// A runtime failure that says `reason`.
pub(crate) fn failure(reason: impl std::fmt::Display) -> StartupError {
    StartupError::Runtime(reason.to_string())
}

/// The directory holding a configured path; a root has none.
pub(crate) fn parent_directory(path: &std::path::Path) -> Result<&std::path::Path, StartupError> {
    path.parent()
        .ok_or_else(|| io_error(path, std::io::ErrorKind::InvalidInput.into()))
}
