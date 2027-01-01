//! Why a request over broker links failed.

use ozzy_proto::{group, handshake};

/// Link, bounded control, or typed broker response failed. An uncertain writer
/// open does not authorize a fresh operation ID or weaker confirmation policy.
///
/// After [`Self::Timeout`] and [`Self::Session`], the broker may still have
/// carried out the request. [`Self::Rejected`] says by its retry class whether
/// trying again can help. [`Self::Closed`] and [`Self::Failed`] end the links:
/// connect again.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BrokerLinkError {
    /// Durable processing assignment was fenced or its resume history expired.
    #[error(transparent)]
    Progress(#[from] super::super::ProgressError),
    /// Missing or ambiguous record ID in the broker's retained history.
    #[error(transparent)]
    Seek(#[from] ozzy_core::reader::seek::SeekError),
    /// Requested offset predates the currently retained history.
    #[error("records expired; earliest retained offset is {earliest}")]
    RetentionGap {
        /// First currently retained record offset.
        earliest: ozzy_proto::Offset,
    },
    /// Where a group shall start or go on lies outside the source's confirmed
    /// retained history.
    #[error("{0}")]
    InitialPosition(group::InitialPosition),
    /// Invalid identity, profile, address set, or aggregate bounds. Also a
    /// writer or reader that the links were not configured for, or for which
    /// their `append` or `reader` limits have no room left.
    #[error("invalid SDK broker link configuration")]
    Configuration,
    /// A topic has more partitions than the client has room for.
    #[error(
        "the topic has {partitions} partitions; this client may use {maximum} in all its topics"
    )]
    Partitions {
        /// Partitions of the refused topic.
        partitions: usize,
        /// Most partitions the client was configured for.
        maximum: usize,
    },
    /// Brokers and client do not both have a key, or the client's node ID
    /// does not belong to its key.
    #[error(
        "brokers with a public key need a client with a secret key and a node ID of that key, \
         and other brokers take neither"
    )]
    Key,
    /// SDK owner or selected broker link ended.
    #[error("SDK broker link closed")]
    Closed,
    /// Local admission, negotiation, or response exceeded the observed deadline.
    #[error("SDK broker request timed out")]
    Timeout,
    /// Broker replaced the link fence while a control request was outstanding.
    #[error("SDK broker link session changed")]
    Session,
    /// Response contradicts the request or trusted metadata.
    #[error("SDK broker response does not match request")]
    Response,
    /// Owned link failed during progress or teardown.
    #[error("SDK broker link failed: {0}")]
    Failed(String),
    /// Transport failed independently of canonical confirmation.
    #[error(transparent)]
    Transport(#[from] omq_tokio::Error),
    /// Link negotiation or injected identity generation failed.
    #[error(transparent)]
    Native(#[from] crate::Error),
    /// Invalid negotiated parameters.
    #[error(transparent)]
    Handshake(#[from] handshake::HandshakeError),
    /// Invalid native envelope.
    #[error(transparent)]
    Envelope(#[from] ozzy_proto::EnvelopeError),
    /// Control metadata codec failed.
    #[error(transparent)]
    Codec(#[from] ozzy_proto::data::CodecError),
    /// Negative reply metadata failed validation.
    #[error(transparent)]
    Nack(#[from] ozzy_proto::nack::NackError),
    /// Broker explicitly refused this attempt. Its codes are listed in
    /// [`ozzy_proto::nack::code`].
    #[error("broker refused: {} (code {code}, {retry:?})", ozzy_proto::nack::code::meaning(*code))]
    Rejected {
        /// Protocol code.
        code: u16,
        /// Required retry behavior.
        retry: ozzy_proto::nack::RetryClass,
        /// Scoped routing hint. Validate it against trusted topic metadata.
        hint: Option<ozzy_proto::nack::AuthorityHint>,
    },
    /// The group still has members, so its position is theirs to move.
    #[error("the group has members ({0}); stop them first")]
    GroupMembers(usize),
    /// The topic has no partition with this number.
    #[error("the topic has no partition {0}")]
    Partition(u32),
    /// Topic pages changed identity or left a gap.
    #[error(transparent)]
    Metadata(#[from] crate::topic_metadata::TopicMetadataError),
    /// Invalid identity or conflicting current routing hints.
    #[error(transparent)]
    Routing(#[from] crate::topic_metadata::RouteHintError),
}

impl BrokerLinkError {
    /// A copy of this error. A variant that holds only plain data keeps it;
    /// any other becomes `Failed` with its message.
    pub(in crate::replicated) fn duplicate(&self) -> Self {
        match self {
            Self::Progress(error) => Self::Progress(*error),
            Self::Seek(error) => Self::Seek(*error),
            Self::RetentionGap { earliest } => Self::RetentionGap {
                earliest: *earliest,
            },
            Self::InitialPosition(position) => Self::InitialPosition(*position),
            Self::Configuration => Self::Configuration,
            Self::Closed => Self::Closed,
            Self::Timeout => Self::Timeout,
            Self::Session => Self::Session,
            Self::Response => Self::Response,
            Self::GroupMembers(count) => Self::GroupMembers(*count),
            Self::Partition(number) => Self::Partition(*number),
            Self::Partitions {
                partitions,
                maximum,
            } => Self::Partitions {
                partitions: *partitions,
                maximum: *maximum,
            },
            Self::Rejected { code, retry, hint } => Self::Rejected {
                code: *code,
                retry: *retry,
                hint: *hint,
            },
            Self::Failed(message) => Self::Failed(message.clone()),
            error => Self::Failed(error.to_string()),
        }
    }
}
