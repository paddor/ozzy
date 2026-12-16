//! Outcomes of port commands, and what refuses them.

use super::super::{ReplyError, ServiceError};
use crate::dispatch;
use omq_tokio::Message;

/// Dispatcher reply-queue admission outcome. Full preserves the owning message.
pub type ReplyResult = Result<(), (ReplyError, Message)>;
/// One trusted shard's route publication outcome. Queue admission is not an
/// election result or proof that any SDK has observed the hint.
pub type RouteResult = Result<bool, RouteError>;

/// Route publication was outside the shard or rejected by watch state.
#[derive(Debug, thiserror::Error)]
pub enum RouteError {
    /// Port belongs to another configured partition owner.
    #[error("route publication belongs to another shard")]
    Destination,
    /// Configured route identity or view was refused.
    #[error(transparent)]
    Watch(#[from] ServiceError),
}

/// Outcome of installing or withdrawing one partition on the dispatcher.
pub type InstallResult = Result<(), InstallError>;

/// The dispatcher refused to install or withdraw a partition. A refusal
/// changes nothing there.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum InstallError {
    /// The partition is not this shard's, or no directory serves clients.
    #[error("partition belongs to another shard or to none")]
    Destination,
    /// The topic, partition, or watch bound is reached.
    #[error("directory is full")]
    Full,
    /// The topic or partition identity is malformed or already in use.
    #[error("topic or partition identity conflict")]
    Conflict,
    /// One partition's topic metadata exceeds a control reply.
    #[error("topic metadata exceeds a control reply")]
    Size,
}

/// Outgoing command refused before queue ownership transferred.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum PortError {
    /// No separate publication allowance was reserved for this port.
    #[error("frontend port publications disabled")]
    Publication,
    /// Route or topic identity, or bounded membership, is malformed.
    #[error("invalid frontend route publication")]
    Route,
    /// Replies require one routing frame and exactly three native frames.
    #[error("invalid frontend port reply frames")]
    Frames,
    /// Retained-byte charge undercounts visible frames or overflows.
    #[error("invalid frontend port backing charge")]
    Charge,
    /// Dispatcher ended before reporting this command's outcome.
    #[error("frontend port closed")]
    Closed,
    /// This port incarnation used every request identity.
    #[error("frontend port request identities exhausted")]
    Exhausted,
    /// Independent class capacity is full, revoked, or closed.
    #[error("frontend port admission failed: {0:?}")]
    Admission(dispatch::SendFailure),
}

/// Fatal service progress failure; pending protocol records remain uncertain.
#[derive(Debug, thiserror::Error)]
pub enum ProgressError {
    /// Internal command accounting invariant failed.
    #[error(transparent)]
    Admission(#[from] dispatch::Error),
    /// Routing notice could not fit the configured control reply boundary.
    #[error(transparent)]
    Watch(#[from] super::ServiceError),
    /// OMQ socket failed, independently of application confirmation.
    #[error(transparent)]
    Transport(#[from] omq_tokio::Error),
}
