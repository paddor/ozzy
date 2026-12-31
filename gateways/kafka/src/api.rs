//! The APIs this gateway answers: their keys and versions, the request
//! header, response framing, and `ApiVersions` itself.

use crate::wire::{Malformed, Reader, Writer};

/// Kafka error codes the gateway sends.
pub mod error {
    /// No error.
    pub const NONE: i16 = 0;
    /// The offset is past the partition's end or before what it keeps.
    pub const OFFSET_OUT_OF_RANGE: i16 = 1;
    /// The topic or partition does not exist.
    pub const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
    /// The gateway failed in a way no other code names.
    pub const UNKNOWN_SERVER_ERROR: i16 = -1;
    /// A record batch failed its checks.
    pub const CORRUPT_MESSAGE: i16 = 2;
    /// No leader is known right now. Clients ask again.
    pub const LEADER_NOT_AVAILABLE: i16 = 5;
    /// The brokers did not confirm in time. The outcome is unknown.
    pub const REQUEST_TIMED_OUT: i16 = 7;
    /// This gateway's broker does not lead the partition. Clients ask
    /// Metadata again.
    pub const NOT_LEADER_OR_FOLLOWER: i16 = 6;
    /// A record is larger than the topic takes.
    pub const MESSAGE_TOO_LARGE: i16 = 10;
    /// The name cannot be a topic's.
    pub const INVALID_TOPIC_EXCEPTION: i16 = 17;
    /// `acks` is not -1, 0, or 1.
    pub const INVALID_REQUIRED_ACKS: i16 = 21;
    /// The request asks for what the gateway does not describe.
    pub const INVALID_REQUEST: i16 = 42;
    /// The request's version is outside the advertised range.
    pub const UNSUPPORTED_VERSION: i16 = 35;
    /// A partition's records are not one batch with a record in it.
    pub const INVALID_RECORD: i16 = 87;
    /// The user has no such right on the topic.
    pub const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
    /// The user may not use the group.
    pub const GROUP_AUTHORIZATION_FAILED: i16 = 30;
    /// The gateway has no such SASL mechanism.
    pub const UNSUPPORTED_SASL_MECHANISM: i16 = 33;
    /// The user name or the password is wrong.
    pub const SASL_AUTHENTICATION_FAILED: i16 = 58;
    /// The gateway has no transactions.
    pub const TRANSACTIONAL_ID_AUTHORIZATION_FAILED: i16 = 53;
    /// An offset's metadata is longer than the gateway keeps.
    pub const OFFSET_METADATA_TOO_LARGE: i16 = 12;
    /// The coordinator is still reading its groups. Clients retry.
    pub const COORDINATOR_LOAD_IN_PROGRESS: i16 = 14;
    /// No coordinator is known for the group right now.
    pub const COORDINATOR_NOT_AVAILABLE: i16 = 15;
    /// This gateway does not coordinate the group. Clients ask
    /// `FindCoordinator` again.
    pub const NOT_COORDINATOR: i16 = 16;
    /// The member is not in the group's current generation.
    pub const ILLEGAL_GENERATION: i16 = 22;
    /// The member's protocols do not fit the group's.
    pub const INCONSISTENT_GROUP_PROTOCOL: i16 = 23;
    /// The group's name is empty.
    pub const INVALID_GROUP_ID: i16 = 24;
    /// The group does not know the member.
    pub const UNKNOWN_MEMBER_ID: i16 = 25;
    /// The session timeout is outside the gateway's range.
    pub const INVALID_SESSION_TIMEOUT: i16 = 26;
    /// The group is rebalancing: the member joins again.
    pub const REBALANCE_IN_PROGRESS: i16 = 27;
    /// A new member joins again with the member ID it was given.
    pub const MEMBER_ID_REQUIRED: i16 = 79;
    /// The group has as many members as it may.
    pub const GROUP_MAX_SIZE_REACHED: i16 = 81;
    /// Another member took the static member's instance ID.
    pub const FENCED_INSTANCE_ID: i16 = 82;
    /// The group has members, so it stays.
    pub const NON_EMPTY_GROUP: i16 = 68;
    /// The coordinator knows no such group.
    pub const GROUP_ID_NOT_FOUND: i16 = 69;
    /// A member reads the topic, so its offset stays.
    pub const GROUP_SUBSCRIBED_TO_TOPIC: i16 = 86;
    /// The request asks for controllers; a gateway is a broker endpoint.
    pub const MISMATCHED_ENDPOINT_TYPE: i16 = 114;
    /// The request names an endpoint type Kafka has not.
    pub const UNSUPPORTED_ENDPOINT_TYPE: i16 = 115;
    /// A topic of that name exists.
    pub const TOPIC_ALREADY_EXISTS: i16 = 36;
    /// The partition count is not one a topic can have.
    pub const INVALID_PARTITIONS: i16 = 37;
    /// The replication factor is not the deployment's.
    pub const INVALID_REPLICATION_FACTOR: i16 = 38;
    /// The request places partitions on brokers itself.
    pub const INVALID_REPLICA_ASSIGNMENT: i16 = 39;
    /// A config is unknown or has a value the gateway cannot honor.
    pub const INVALID_CONFIG: i16 = 40;
    /// The deployment does not allow it.
    pub const POLICY_VIOLATION: i16 = 44;
    /// No topic has that ID.
    pub const UNKNOWN_TOPIC_ID: i16 = 100;
    /// A batch of a record format before version 2.
    pub const UNSUPPORTED_FOR_MESSAGE_FORMAT: i16 = 43;
    /// What a producer asks for does not go with what its transaction is at, or
    /// the gateway has no transactions.
    pub const INVALID_TXN_STATE: i16 = 48;
    /// Another partition of the request was refused.
    pub const OPERATION_NOT_ATTEMPTED: i16 = 55;
    /// A newer producer has the transactional ID, or its transaction timed out.
    pub const INVALID_PRODUCER_EPOCH: i16 = 47;
    /// The transactional ID has another producer ID.
    pub const INVALID_PRODUCER_ID_MAPPING: i16 = 49;
    /// The transaction timeout is not one the gateway allows.
    pub const INVALID_TRANSACTION_TIMEOUT: i16 = 50;
    /// The transactional ID's last request or transaction is not done yet.
    pub const CONCURRENT_TRANSACTIONS: i16 = 51;
    /// A transaction that is not over may change the committed offset.
    pub const UNSTABLE_OFFSET_COMMIT: i16 = 88;
    /// A newer producer has the transactional ID.
    pub const PRODUCER_FENCED: i16 = 90;
    /// A batch compressed with a codec Kafka does not define.
    pub const UNSUPPORTED_COMPRESSION_TYPE: i16 = 76;
}

/// Kafka's field values for none, unknown, or the broker's choice.
pub mod sentinel {
    /// No offset: none committed, none assigned, or none known.
    pub const NO_OFFSET: i64 = -1;
    /// No leader epoch.
    pub const NO_EPOCH: i32 = -1;
    /// No broker: no leader, controller, coordinator, or read replica.
    pub const NO_NODE: i32 = -1;
    /// The port of no broker.
    pub const NO_PORT: i32 = -1;
    /// No timestamp, such as a log append time a topic does not keep.
    pub const NO_TIMESTAMP: i64 = -1;
    /// No idempotent producer.
    pub const NO_PRODUCER_ID: i64 = -1;
    /// The epoch of no producer.
    pub const NO_PRODUCER_EPOCH: i16 = -1;
    /// No sequence number: a batch of no idempotent producer.
    pub const NO_SEQUENCE: i32 = -1;
    /// No group generation: a member not joined, or a commit from
    /// outside any group.
    pub const NO_GENERATION: i32 = -1;
    /// The `ListOffsets` time that asks for the next offset to be written.
    pub const LATEST_TIMESTAMP: i64 = -1;
    /// The `ListOffsets` time that asks for the first offset kept.
    pub const EARLIEST_TIMESTAMP: i64 = -2;
    /// A partition count left to the broker, or that of a refused topic.
    pub const NO_PARTITIONS: i32 = -1;
    /// A replication factor left to the broker, or that of a refused topic.
    pub const NO_REPLICATION: i16 = -1;
    /// `acks` that wait for every in-sync copy.
    pub const ACKS_ALL: i16 = -1;
    /// A retention bound of none, as topic configs give it.
    pub const NO_BOUND: i64 = -1;
    /// The replica ID of a client's fetch, not a broker's.
    pub const CONSUMER_REPLICA_ID: i32 = -1;
    /// A fetch session epoch that asks for no session.
    pub const NO_SESSION_EPOCH: i32 = -1;
    /// An `OffsetCommit` retention time that leaves expiry to the broker.
    pub const DEFAULT_RETENTION_TIME: i64 = -1;
    /// The member epoch of a classic group member.
    pub const NO_MEMBER_EPOCH: i32 = -1;
}

/// One API the gateway answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Api {
    /// Append record batches.
    Produce,
    /// Read record batches.
    Fetch,
    /// A partition's offset for a time, or its first or end offset.
    ListOffsets,
    /// Brokers, topics, and partition leaders.
    Metadata,
    /// Store a group's offsets.
    OffsetCommit,
    /// A group's stored offsets.
    OffsetFetch,
    /// The gateway that coordinates a group.
    FindCoordinator,
    /// Join a group, or join again for a rebalance.
    JoinGroup,
    /// Keep a member alive and learn of rebalances.
    Heartbeat,
    /// Leave a group.
    LeaveGroup,
    /// The leader hands out assignments; members get theirs.
    SyncGroup,
    /// Groups' states and members.
    DescribeGroups,
    /// The groups this gateway coordinates.
    ListGroups,
    /// The SASL mechanism a user signs in with.
    SaslHandshake,
    /// The APIs and versions this gateway answers.
    ApiVersions,
    /// Create topics.
    CreateTopics,
    /// Delete topics created at run time.
    DeleteTopics,
    /// An ID for an idempotent producer.
    InitProducerId,
    /// The partitions a transaction writes to.
    AddPartitionsToTxn,
    /// The group whose offsets a transaction commits.
    AddOffsetsToTxn,
    /// Commit or abort a transaction.
    EndTxn,
    /// Offsets a transaction commits.
    TxnOffsetCommit,
    /// Topics' configs.
    DescribeConfigs,
    /// Set all configs of topics anew.
    AlterConfigs,
    /// A token of that mechanism.
    SaslAuthenticate,
    /// Give topics more partitions.
    CreatePartitions,
    /// Delete groups without members.
    DeleteGroups,
    /// Change some configs of topics.
    IncrementalAlterConfigs,
    /// Delete a group's offsets.
    OffsetDelete,
    /// The cluster's ID and gateways.
    DescribeCluster,
}

impl Api {
    /// Every API, by ascending key.
    pub const ALL: [Self; 30] = [
        Self::Produce,
        Self::Fetch,
        Self::ListOffsets,
        Self::Metadata,
        Self::OffsetCommit,
        Self::OffsetFetch,
        Self::FindCoordinator,
        Self::JoinGroup,
        Self::Heartbeat,
        Self::LeaveGroup,
        Self::SyncGroup,
        Self::DescribeGroups,
        Self::ListGroups,
        Self::SaslHandshake,
        Self::ApiVersions,
        Self::CreateTopics,
        Self::DeleteTopics,
        Self::InitProducerId,
        Self::AddPartitionsToTxn,
        Self::AddOffsetsToTxn,
        Self::EndTxn,
        Self::TxnOffsetCommit,
        Self::DescribeConfigs,
        Self::AlterConfigs,
        Self::SaslAuthenticate,
        Self::CreatePartitions,
        Self::DeleteGroups,
        Self::IncrementalAlterConfigs,
        Self::OffsetDelete,
        Self::DescribeCluster,
    ];

    /// Kafka's key of the API.
    pub const fn key(self) -> i16 {
        match self {
            Self::Produce => 0,
            Self::Fetch => 1,
            Self::ListOffsets => 2,
            Self::Metadata => 3,
            Self::OffsetCommit => 8,
            Self::OffsetFetch => 9,
            Self::FindCoordinator => 10,
            Self::JoinGroup => 11,
            Self::Heartbeat => 12,
            Self::LeaveGroup => 13,
            Self::SyncGroup => 14,
            Self::DescribeGroups => 15,
            Self::ListGroups => 16,
            Self::SaslHandshake => 17,
            Self::ApiVersions => 18,
            Self::CreateTopics => 19,
            Self::DeleteTopics => 20,
            Self::InitProducerId => 22,
            Self::AddPartitionsToTxn => 24,
            Self::AddOffsetsToTxn => 25,
            Self::EndTxn => 26,
            Self::TxnOffsetCommit => 28,
            Self::DescribeConfigs => 32,
            Self::AlterConfigs => 33,
            Self::SaslAuthenticate => 36,
            Self::CreatePartitions => 37,
            Self::DeleteGroups => 42,
            Self::IncrementalAlterConfigs => 44,
            Self::OffsetDelete => 47,
            Self::DescribeCluster => 60,
        }
    }

    /// The first and last version the gateway answers. A version is listed
    /// once a test covers it.
    pub const fn versions(self) -> (i16, i16) {
        match self {
            Self::Produce => (3, 9),
            Self::Fetch => (4, 12),
            Self::ListOffsets => (1, 6),
            Self::Metadata => (4, 9),
            Self::OffsetCommit => (2, 9),
            Self::OffsetFetch => (1, 9),
            Self::FindCoordinator | Self::Heartbeat | Self::DescribeConfigs => (0, 4),
            Self::JoinGroup => (0, 9),
            Self::LeaveGroup | Self::SyncGroup | Self::ListGroups | Self::InitProducerId => (0, 5),
            Self::DescribeGroups | Self::DeleteTopics => (0, 6),
            Self::CreateTopics => (0, 7),
            Self::ApiVersions
            | Self::CreatePartitions
            | Self::AddPartitionsToTxn
            | Self::AddOffsetsToTxn
            | Self::EndTxn
            | Self::TxnOffsetCommit => (0, 3),
            Self::SaslHandshake => (1, 1),
            Self::DeleteGroups
            | Self::DescribeCluster
            | Self::SaslAuthenticate
            | Self::AlterConfigs => (0, 2),
            Self::IncrementalAlterConfigs => (0, 1),
            Self::OffsetDelete => (0, 0),
        }
    }

    /// The first version with compact lengths and tagged fields.
    const fn flexible_from(self) -> i16 {
        match self {
            Self::Produce | Self::Metadata => 9,
            Self::OffsetCommit => 8,
            Self::Fetch => 12,
            Self::ListOffsets | Self::JoinGroup | Self::OffsetFetch => 6,
            Self::DescribeGroups | Self::CreateTopics => 5,
            Self::Heartbeat
            | Self::LeaveGroup
            | Self::SyncGroup
            | Self::DescribeConfigs
            | Self::DeleteTopics => 4,
            Self::FindCoordinator
            | Self::ApiVersions
            | Self::ListGroups
            | Self::AddPartitionsToTxn
            | Self::AddOffsetsToTxn
            | Self::EndTxn
            | Self::TxnOffsetCommit => 3,
            Self::InitProducerId
            | Self::DeleteGroups
            | Self::SaslAuthenticate
            | Self::CreatePartitions
            | Self::AlterConfigs => 2,
            Self::IncrementalAlterConfigs => 1,
            Self::DescribeCluster => 0,
            // They have no flexible version.
            Self::OffsetDelete | Self::SaslHandshake => i16::MAX,
        }
    }

    /// Whether the API serves consumer groups, which a gateway without a
    /// groups topic does not offer.
    pub const fn grouped(self) -> bool {
        matches!(
            self,
            Self::OffsetCommit
                | Self::OffsetFetch
                | Self::FindCoordinator
                | Self::JoinGroup
                | Self::Heartbeat
                | Self::LeaveGroup
                | Self::SyncGroup
                | Self::DescribeGroups
                | Self::ListGroups
                | Self::DeleteGroups
                | Self::OffsetDelete
        )
    }

    /// Whether the API serves transactions, which a gateway without a
    /// transactions topic does not offer.
    pub const fn transactional(self) -> bool {
        matches!(
            self,
            Self::AddPartitionsToTxn | Self::AddOffsetsToTxn | Self::EndTxn | Self::TxnOffsetCommit
        )
    }

    /// Whether the API signs users in, which a gateway on a trusted network
    /// does not offer.
    pub const fn signs_in(self) -> bool {
        matches!(self, Self::SaslHandshake | Self::SaslAuthenticate)
    }

    /// The API of `key`, if the gateway answers it.
    pub fn of(key: i16) -> Option<Self> {
        Self::ALL.into_iter().find(|api| api.key() == key)
    }

    /// Whether the gateway answers `version` of the API.
    pub const fn supports(self, version: i16) -> bool {
        let (first, last) = self.versions();
        first <= version && version <= last
    }

    /// Whether `version` of the API uses compact lengths and tagged fields.
    pub const fn flexible(self, version: i16) -> bool {
        version >= self.flexible_from()
    }
}

/// Why a request gets no ordinary answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// An unknown API, a version outside the advertised range, or bytes
    /// that are not the request they claim to be. Without the request's
    /// layout there is no answer to give: the connection closes.
    Close,
    /// An `ApiVersions` request of an unknown version. Its layout is unknown
    /// too, but every client can read the version 0 answer that tells it
    /// which versions to use.
    Versions {
        /// The request's correlation ID.
        correlation: i32,
    },
}

impl From<Malformed> for Refused {
    fn from(_: Malformed) -> Self {
        Self::Close
    }
}

/// What every request starts with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header<'a> {
    /// The API asked for, in a version the gateway answers.
    pub api: Api,
    /// The version of the request and of its answer.
    pub version: i16,
    /// Echoed in the answer.
    pub correlation: i32,
    /// The client's name for itself.
    pub client: Option<&'a str>,
}

impl<'a> Header<'a> {
    /// Read a request's header. The reader is left at the request's body.
    pub fn read(reader: &mut Reader<'a>) -> Result<Self, Refused> {
        let (key, version, correlation) = (reader.i16()?, reader.i16()?, reader.i32()?);
        let api = Api::of(key).ok_or(Refused::Close)?;
        if !api.supports(version) {
            return Err(match api {
                Api::ApiVersions => Refused::Versions { correlation },
                _ => Refused::Close,
            });
        }
        // The client ID keeps its 16-bit length in every header version.
        let client = reader.nullable_string(false)?;
        reader.tags(api.flexible(version))?;
        Ok(Self {
            api,
            version,
            correlation,
            client,
        })
    }

    /// Whether the answer's header ends with tagged fields. `ApiVersions`
    /// answers never do, so a client can read one before it knows the
    /// gateway's versions.
    pub const fn tagged_answer(&self) -> bool {
        self.api.flexible(self.version) && !matches!(self.api, Api::ApiVersions)
    }
}

/// Start an answer in `out`: room for its size, then the response header.
/// [`seal`] completes it.
pub fn begin(out: &mut Vec<u8>, correlation: i32, tagged: bool) -> Writer<'_> {
    out.clear();
    let mut writer = Writer::new(out);
    writer.i32(0);
    writer.i32(correlation);
    writer.tags(tagged);
    writer
}

/// Write the size of the answer started with [`begin`] in front of it.
pub fn seal(out: &mut [u8]) {
    let size = (out.len().saturating_sub(4)) as u32;
    if let Some(prefix) = out.first_chunk_mut::<4>() {
        *prefix = size.to_be_bytes();
    }
}

/// Read the body of an `ApiVersions` request. Nothing in it changes the
/// answer.
pub fn read_versions(reader: &mut Reader<'_>, version: i16) -> Result<(), Malformed> {
    if Api::ApiVersions.flexible(version) {
        let _software_name = reader.string(true)?;
        let _software_version = reader.string(true)?;
        reader.tags(true)?;
    }
    Ok(())
}

/// The APIs a gateway offers beside those every gateway has.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Offered {
    /// Consumer groups, kept in a groups topic.
    pub groups: bool,
    /// Transactions, kept in a transactions topic.
    pub transactions: bool,
    /// Signing in.
    pub sasl: bool,
}

/// Write the body of an `ApiVersions` answer: the APIs `offered`.
pub fn write_versions(writer: &mut Writer<'_>, version: i16, error: i16, offered: Offered) {
    let flexible = Api::ApiVersions.flexible(version);
    writer.i16(error);
    let listed = Api::ALL.into_iter().filter(|api| {
        (offered.groups || !api.grouped())
            && (offered.transactions || !api.transactional())
            && (offered.sasl || !api.signs_in())
    });
    writer.count(Some(listed.clone().count()), flexible);
    for api in listed {
        let (first, last) = api.versions();
        writer.i16(api.key());
        writer.i16(first);
        writer.i16(last);
        writer.tags(flexible);
    }
    if version >= 1 {
        // Throttle time: the gateway never throttles.
        writer.i32(0);
    }
    writer.tags(flexible);
}

#[cfg(test)]
pub(crate) mod tests;
