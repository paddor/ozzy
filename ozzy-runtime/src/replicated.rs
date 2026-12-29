//! Shared native SDK links for topic writers and readers.
//!
//! Writers submit individual records. Partition selection precedes transparent
//! batching and adaptive LZ4. PEER carries APPEND, confirmation, repair, and
//! control; SUB receives live publications from broker PUB. Each partition
//! retains independent retry identity and authority over shared broker links.

mod broker_links;
mod retry;
pub use broker_links::{
    AppendLinkLimits, BrokerAddress, BrokerLinkError, BrokerLinks, BrokerLinksConfig, ClockError,
    ReaderLinkLimits, RouteGeneration, SdkClock, TopicRoutes,
};
mod group_admin;
pub use group_admin::GroupInspection;
mod group_reader;
pub use group_reader::{GroupReader, GroupReaderConfig, GroupReaderError, GroupRecord, GroupStart};
pub(crate) mod payload;
pub(crate) mod processing;
pub use processing::{
    PendingProgress, ProcessingIdentity, ProcessingToken, ProgressError, ProgressReceipt,
};
mod topic_reader;
mod topic_writer;
pub use topic_reader::{
    IdPolicy, PartitionPosition, ReaderStart, RecordPayload, TopicCheckpoint, TopicReader,
    TopicReaderConfig, TopicReaderError, TopicReaderStats, TopicRecord,
};
mod writer;

pub use ozzy_proto::append::{
    Append, AppendDisposition, AppendKey, Authority, DataLimits, Policy, Record,
};
pub use ozzy_proto::nack::AuthorityHint;
use ozzy_proto::nack::RetryClass;
pub use ozzy_proto::reader::Source;
pub use ozzy_replication::Configuration;
pub use retry::RetryPolicy;
pub use topic_writer::{
    ProducerIdentity, SharedTopicPendingRecord, SharedTopicReceipt, SharedTopicWriter,
    SharedTopicWriterConfig, TopicWriterError,
};
pub use writer::{
    MAX_APPEND_RECORDS, MAX_SEQUENCE, PAYLOAD_COMPRESSION_THRESHOLD, PendingRecord, RecordInput,
    RecordReceipt, SharedWriterReservation, Writer, WriterConfig, WriterError, WriterRuntime,
    WriterStats, ZSTD_LEVEL,
};

/// Native connection error. Cancellation, transport loss, and protocol errors
/// after sending leave the append outcome unknown. Preserve its stable identity.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Invalid local bounds or identity configuration.
    #[error("invalid native connection configuration")]
    Configuration,
    /// Socket failed locally; no inference about a previously admitted append.
    #[error(transparent)]
    Transport(#[from] omq_tokio::Error),
    /// Shared broker control or routing failed independently of confirmation.
    #[error(transparent)]
    SharedLink(#[from] BrokerLinkError),
    /// Invalid negotiation, not permission to fall back to weaker guarantees.
    #[error(transparent)]
    Handshake(#[from] ozzy_proto::handshake::HandshakeError),
    /// Local encode or remote receipt schema validation failed.
    #[error(transparent)]
    Append(#[from] ozzy_proto::append::CodecError),
    /// SDK group compression failed before transport admission.
    #[error("APPEND compression failed")]
    AppendCompression,
    /// Remote response does not match the live request/session/policy/record IDs.
    #[error("native response does not match the request")]
    Response,
    /// Explicit rejection of this attempt; previous attempts may still have committed.
    #[error("native append rejected: code {code}, retry {retry:?}")]
    Rejected {
        /// Protocol error code. Unknown values are preserved.
        code: u16,
        /// Machine-readable retry classification.
        retry: RetryClass,
        /// Optional routing hint, not permission to write or claim commit.
        hint: Option<AuthorityHint>,
    },
}
