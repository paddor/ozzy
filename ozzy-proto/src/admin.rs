//! Admin console requests and replies on a broker's admin endpoint.
//!
//! A client matches each reply to its request by ID. Replies are observations,
//! never authority. The commands reset or delete a group, create, change, or
//! delete a topic, move a leader, and set or remove a principal. Fields are
//! big-endian; a string is a `u16` byte length plus UTF-8, a list a `u32` count
//! plus its items.

use crate::{
    ConsumerGroupId, GroupId, NodeId, Offset, TopicId, access::Principal, data::CodecError,
    group::Start, layout::Reader,
};
use fields::{flag, optional, read_optional, read_text, text};

mod broker;
mod clients;
mod connections;
mod counters;
mod devices;
mod fields;
mod groups;
mod logs;
mod partitions;
mod principals;
mod refusal;
mod topics;

pub use broker::{Broker, PartitionName};
pub use clients::ClientRow;
pub use connections::Connections;
pub use counters::{Counters, EventKind};
pub use devices::{DeviceRow, Space};
pub use logs::{LogEntry, LogLevel};
pub use partitions::{
    CheckpointWait, GroupCursor, GroupStatus, PartitionLog, PartitionState, PartitionStatus,
    Partitions,
};
pub use principals::PrincipalRow;
pub use refusal::{Refusal, RefusalKind};
pub use topics::{NewTopic, TopicOrigin, TopicPolicy, TopicRow, TopicState, Topics};

const BROKER: u8 = 1;
const COUNTERS: u8 = 2;
const PARTITIONS: u8 = 3;
const CONNECTIONS: u8 = 4;
const DELETE_GROUP: u8 = 5;
const LOGS: u8 = 6;
const TOPICS: u8 = 7;
const CREATE_TOPIC: u8 = 8;
const DELETE_TOPIC: u8 = 9;
const PRINCIPALS: u8 = 10;
const SET_PRINCIPAL: u8 = 11;
const REMOVE_PRINCIPAL: u8 = 12;
const RESET_PRINCIPALS: u8 = 13;
const CLIENTS: u8 = 14;
const DEVICES: u8 = 15;
const MOVE_LEADER: u8 = 16;
const SET_RETENTION: u8 = 17;
const RESET_GROUP: u8 = 18;
const ADD_PARTITIONS: u8 = 19;
const VERSION: u8 = 20;
const REFUSED: u8 = 0xff;

/// What a client asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Static broker facts: names, IDs, partition directory.
    Broker,
    /// Event counters: totals and each thread's values.
    Counters,
    /// Each local partition's replication status and committed state.
    Partitions,
    /// Broker links and connected clients.
    Connections,
    /// Every client with an established session.
    Clients,
    /// The broker's storage devices and their room.
    Devices,
    /// The broker process's recent diagnostics.
    Logs,
    /// Delete consumer group `name` on `topic`: fence its members on every
    /// partition, then free the name.
    DeleteGroup {
        /// Topic the group reads.
        topic: String,
        /// Group name.
        name: String,
    },
    /// Every topic of the deployment and the room for new ones.
    Topics,
    /// Create a topic on every broker.
    CreateTopic(NewTopic),
    /// Delete a topic created at run time, on every broker.
    DeleteTopic(TopicId),
    /// Every principal of the deployment.
    Principals,
    /// Give a principal these keys and rights, in place of all it had.
    SetPrincipal {
        /// The whole principal.
        principal: Principal,
        /// The version it replaces, or `None` for a new one.
        replaces: Option<u64>,
    },
    /// Take a principal's keys and rights away.
    RemovePrincipal {
        /// The principal's name.
        name: String,
        /// The version to remove.
        replaces: u64,
    },
    /// Take the keys and rights of every principal away. This is the way out
    /// of a damaged catalog, and drops what clients put there while the
    /// deployment had no keys.
    ResetPrincipals,
    /// Hand a partition that the asked broker leads to another broker with
    /// a copy. Writes wait up to a second for it to catch up.
    MoveLeader {
        /// The partition's group.
        group: GroupId,
        /// The broker to lead it.
        to: NodeId,
    },
    /// Give a topic created at run time other retention targets, on every
    /// broker. One that is `None` stays as it is. Records beyond the targets
    /// are removed for good.
    SetRetention {
        /// The topic's ID.
        topic: TopicId,
        /// Seconds a record is kept, or 0 for no limit.
        age_secs: Option<u64>,
        /// Stored bytes each partition keeps, or 0 for no limit.
        bytes: Option<u64>,
    },
    /// Have consumer group `name` on `topic` go on from somewhere else. Its
    /// members have to be stopped.
    ResetGroup {
        /// Topic the group reads.
        topic: String,
        /// Group name.
        name: String,
        /// Only this partition, or every one.
        partition: Option<u32>,
        /// Where the group goes on.
        to: Start,
    },
    /// Give a topic created at run time more partitions, on every broker.
    AddPartitions {
        /// The topic's ID.
        topic: TopicId,
        /// How many it has from then on, which is no fewer than it has.
        partitions: u32,
    },
    /// What the broker runs. Anyone may ask. No later protocol version changes
    /// this request or its reply. Releases up to 0.18.0 refuse it.
    Version,
}

impl Request {
    /// The wire kind, shared by the request and its reply.
    const fn kind(&self) -> u8 {
        match self {
            Self::Broker => BROKER,
            Self::Counters => COUNTERS,
            Self::Partitions => PARTITIONS,
            Self::Connections => CONNECTIONS,
            Self::DeleteGroup { .. } => DELETE_GROUP,
            Self::Clients => CLIENTS,
            Self::Devices => DEVICES,
            Self::Logs => LOGS,
            Self::Topics => TOPICS,
            Self::CreateTopic(_) => CREATE_TOPIC,
            Self::DeleteTopic(_) => DELETE_TOPIC,
            Self::Principals => PRINCIPALS,
            Self::SetPrincipal { .. } => SET_PRINCIPAL,
            Self::RemovePrincipal { .. } => REMOVE_PRINCIPAL,
            Self::ResetPrincipals => RESET_PRINCIPALS,
            Self::MoveLeader { .. } => MOVE_LEADER,
            Self::SetRetention { .. } => SET_RETENTION,
            Self::ResetGroup { .. } => RESET_GROUP,
            Self::AddPartitions { .. } => ADD_PARTITIONS,
            Self::Version => VERSION,
        }
    }
}

/// What a broker answers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Reply {
    /// Answers [`Request::Broker`].
    Broker(Broker),
    /// Answers [`Request::Counters`].
    Counters(Counters),
    /// Answers [`Request::Partitions`].
    Partitions(Partitions),
    /// Answers [`Request::Connections`].
    Connections(Connections),
    /// Answers [`Request::Clients`], by ID.
    Clients(Vec<ClientRow>),
    /// Answers [`Request::Devices`], by name.
    Devices(Vec<DeviceRow>),
    /// Answers [`Request::Logs`], oldest first.
    Logs(Vec<LogEntry>),
    /// Answers [`Request::DeleteGroup`]: the deleted group incarnation, or
    /// `None` when no group has that name.
    GroupDeleted(Option<ConsumerGroupId>),
    /// Answers [`Request::Topics`].
    Topics(Topics),
    /// Answers [`Request::CreateTopic`] with the new topic's ID, once the
    /// answering broker serves it.
    TopicCreated(TopicId),
    /// Answers [`Request::DeleteTopic`], once the answering broker removed
    /// its copy.
    TopicDeleted {
        /// Whether the topic was there until this request. Otherwise it was
        /// deleted before, and another topic may have its name now.
        live: bool,
    },
    /// Answers [`Request::Principals`], by name.
    Principals(Vec<PrincipalRow>),
    /// Answers [`Request::SetPrincipal`], once the answering broker applied
    /// it. The other brokers follow.
    PrincipalSet,
    /// Answers [`Request::RemovePrincipal`], once the answering broker
    /// applied it. The other brokers follow.
    PrincipalRemoved,
    /// Answers [`Request::ResetPrincipals`] in the same way.
    PrincipalsReset,
    /// Answers [`Request::MoveLeader`] as the move starts. The partition's
    /// status shows how it ends: the other broker leads, or this one still
    /// does after a second.
    LeaderMoving,
    /// Answers [`Request::SetRetention`], once the answering broker recorded
    /// it. The other brokers follow.
    RetentionSet,
    /// Answers [`Request::ResetGroup`]: each partition with the offset the
    /// group goes on from, or `None` when no group has that name.
    GroupReset(Option<Vec<(u32, Offset)>>),
    /// Answers [`Request::AddPartitions`], once the answering broker serves
    /// them. The other brokers follow.
    PartitionsAdded,
    /// Answers [`Request::Version`].
    Version {
        /// The broker's [`VERSION`](crate::VERSION).
        protocol: u8,
        /// Its Ozzy release, for people.
        release: String,
    },
    /// The broker did not do it, for example because it does not know the
    /// request.
    Refused(Refusal),
}

impl Reply {
    /// The refusal of a request, and why.
    pub fn refused(kind: RefusalKind, why: impl std::fmt::Display) -> Self {
        Self::Refused(Refusal {
            kind,
            message: why.to_string(),
        })
    }

    /// What a broker of this release answers to [`Request::Version`].
    pub fn version() -> Self {
        Self::Version {
            protocol: crate::VERSION,
            release: crate::RELEASE.into(),
        }
    }
}

/// Encode request `id`. Fails when a string exceeds its length field.
pub fn encode_request(id: u64, request: &Request) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::with_capacity(9);
    out.push(request.kind());
    out.extend_from_slice(&id.to_be_bytes());
    match request {
        Request::DeleteGroup { topic, name } => {
            text(&mut out, topic)?;
            text(&mut out, name)?;
        }
        Request::CreateTopic(topic) => topics::encode_new(&mut out, topic)?,
        Request::DeleteTopic(id) => out.extend_from_slice(id.as_bytes()),
        Request::SetPrincipal {
            principal,
            replaces,
        } => {
            optional(&mut out, *replaces);
            principals::encode_one(&mut out, principal)?;
        }
        Request::RemovePrincipal { name, replaces } => {
            out.extend_from_slice(&replaces.to_be_bytes());
            text(&mut out, name)?;
        }
        Request::MoveLeader { group, to } => {
            out.extend_from_slice(group.as_bytes());
            out.extend_from_slice(to.as_bytes());
        }
        Request::SetRetention {
            topic,
            age_secs,
            bytes,
        } => {
            out.extend_from_slice(topic.as_bytes());
            optional(&mut out, *age_secs);
            optional(&mut out, *bytes);
        }
        Request::ResetGroup {
            topic,
            name,
            partition,
            to,
        } => {
            text(&mut out, topic)?;
            text(&mut out, name)?;
            groups::encode_target(&mut out, *partition, *to);
        }
        Request::AddPartitions { topic, partitions } => {
            out.extend_from_slice(topic.as_bytes());
            out.extend_from_slice(&partitions.to_be_bytes());
        }
        _ => {}
    }
    Ok(out)
}

/// Decode a request. An unknown kind fails with [`CodecError::Command`] and
/// still returns the ID through [`request_id`].
pub fn decode_request(input: &[u8]) -> Result<(u64, Request), CodecError> {
    let mut reader = Reader::new(input);
    let kind = reader.u8()?;
    let id = reader.u64()?;
    let request = match kind {
        BROKER => Request::Broker,
        COUNTERS => Request::Counters,
        PARTITIONS => Request::Partitions,
        CONNECTIONS => Request::Connections,
        CLIENTS => Request::Clients,
        DEVICES => Request::Devices,
        LOGS => Request::Logs,
        DELETE_GROUP => Request::DeleteGroup {
            topic: read_text(&mut reader)?,
            name: read_text(&mut reader)?,
        },
        TOPICS => Request::Topics,
        CREATE_TOPIC => Request::CreateTopic(topics::decode_new(&mut reader)?),
        DELETE_TOPIC => Request::DeleteTopic(TopicId::from_bytes(reader.array()?)),
        PRINCIPALS => Request::Principals,
        SET_PRINCIPAL => Request::SetPrincipal {
            replaces: read_optional(&mut reader)?,
            principal: principals::decode_one(&mut reader)?,
        },
        REMOVE_PRINCIPAL => Request::RemovePrincipal {
            replaces: reader.u64()?,
            name: read_text(&mut reader)?,
        },
        RESET_PRINCIPALS => Request::ResetPrincipals,
        MOVE_LEADER => Request::MoveLeader {
            group: GroupId::from_bytes(reader.array()?),
            to: NodeId::from_bytes(reader.array()?),
        },
        SET_RETENTION => Request::SetRetention {
            topic: TopicId::from_bytes(reader.array()?),
            age_secs: read_optional(&mut reader)?,
            bytes: read_optional(&mut reader)?,
        },
        RESET_GROUP => {
            let (topic, name) = (read_text(&mut reader)?, read_text(&mut reader)?);
            let (partition, to) = groups::decode_target(&mut reader)?;
            Request::ResetGroup {
                topic,
                name,
                partition,
                to,
            }
        }
        ADD_PARTITIONS => Request::AddPartitions {
            topic: TopicId::from_bytes(reader.array()?),
            partitions: reader.u32()?,
        },
        VERSION => Request::Version,
        _ => return Err(CodecError::Command),
    };
    reader.finish()?;
    Ok((id, request))
}

/// The ID of a request whose kind may be unknown.
pub fn request_id(input: &[u8]) -> Option<u64> {
    let mut reader = Reader::new(input);
    reader.u8().ok()?;
    reader.u64().ok()
}

/// Encode reply `id`. Fails when a string or list exceeds its length field.
pub fn encode_reply(id: u64, reply: &Reply) -> Result<Vec<u8>, CodecError> {
    let mut out = Vec::new();
    let kind = match reply {
        Reply::Broker(_) => BROKER,
        Reply::Counters(_) => COUNTERS,
        Reply::Partitions(_) => PARTITIONS,
        Reply::Connections(_) => CONNECTIONS,
        Reply::Clients(_) => CLIENTS,
        Reply::Devices(_) => DEVICES,
        Reply::Logs(_) => LOGS,
        Reply::GroupDeleted(_) => DELETE_GROUP,
        Reply::Topics(_) => TOPICS,
        Reply::TopicCreated(_) => CREATE_TOPIC,
        Reply::TopicDeleted { .. } => DELETE_TOPIC,
        Reply::Principals(_) => PRINCIPALS,
        Reply::PrincipalSet => SET_PRINCIPAL,
        Reply::PrincipalRemoved => REMOVE_PRINCIPAL,
        Reply::PrincipalsReset => RESET_PRINCIPALS,
        Reply::LeaderMoving => MOVE_LEADER,
        Reply::RetentionSet => SET_RETENTION,
        Reply::GroupReset(_) => RESET_GROUP,
        Reply::PartitionsAdded => ADD_PARTITIONS,
        Reply::Version { .. } => VERSION,
        Reply::Refused(_) => REFUSED,
    };
    out.push(kind);
    out.extend_from_slice(&id.to_be_bytes());
    match reply {
        Reply::Broker(broker) => broker::encode(&mut out, broker)?,
        Reply::Counters(counters) => counters::encode(&mut out, counters)?,
        Reply::Partitions(partitions) => partitions::encode(&mut out, partitions)?,
        Reply::Connections(connections) => connections::encode(&mut out, connections)?,
        Reply::Clients(rows) => clients::encode(&mut out, rows)?,
        Reply::Devices(rows) => devices::encode(&mut out, rows)?,
        Reply::Logs(entries) => logs::encode(&mut out, entries)?,
        Reply::GroupDeleted(group) => {
            out.push(u8::from(group.is_some()));
            if let Some(group) = group {
                out.extend_from_slice(group.as_bytes());
            }
        }
        Reply::GroupReset(reset) => groups::encode_reset(&mut out, reset.as_deref())?,
        Reply::Topics(topics) => topics::encode(&mut out, topics)?,
        Reply::TopicCreated(id) => out.extend_from_slice(id.as_bytes()),
        Reply::Principals(rows) => principals::encode(&mut out, rows)?,
        Reply::TopicDeleted { live } => out.push(u8::from(*live)),
        Reply::Version { protocol, release } => {
            out.push(*protocol);
            text(&mut out, release)?;
        }
        Reply::PrincipalSet
        | Reply::PrincipalRemoved
        | Reply::PrincipalsReset
        | Reply::LeaderMoving
        | Reply::RetentionSet
        | Reply::PartitionsAdded => {}
        Reply::Refused(refusal) => refusal::encode(&mut out, refusal)?,
    }
    Ok(out)
}

/// Decode a reply and its request ID.
pub fn decode_reply(input: &[u8]) -> Result<(u64, Reply), CodecError> {
    let mut reader = Reader::new(input);
    let kind = reader.u8()?;
    let id = reader.u64()?;
    let reply = match kind {
        BROKER => Reply::Broker(broker::decode(&mut reader)?),
        COUNTERS => Reply::Counters(counters::decode(&mut reader)?),
        PARTITIONS => Reply::Partitions(partitions::decode(&mut reader)?),
        CONNECTIONS => Reply::Connections(connections::decode(&mut reader)?),
        CLIENTS => Reply::Clients(clients::decode(&mut reader)?),
        DEVICES => Reply::Devices(devices::decode(&mut reader)?),
        LOGS => Reply::Logs(logs::decode(&mut reader)?),
        DELETE_GROUP => Reply::GroupDeleted(if flag(&mut reader)? {
            Some(ConsumerGroupId::from_bytes(reader.array()?))
        } else {
            None
        }),
        TOPICS => Reply::Topics(topics::decode(&mut reader)?),
        CREATE_TOPIC => Reply::TopicCreated(TopicId::from_bytes(reader.array()?)),
        DELETE_TOPIC => Reply::TopicDeleted {
            live: flag(&mut reader)?,
        },
        PRINCIPALS => Reply::Principals(principals::decode(&mut reader)?),
        SET_PRINCIPAL => Reply::PrincipalSet,
        REMOVE_PRINCIPAL => Reply::PrincipalRemoved,
        RESET_PRINCIPALS => Reply::PrincipalsReset,
        MOVE_LEADER => Reply::LeaderMoving,
        SET_RETENTION => Reply::RetentionSet,
        RESET_GROUP => Reply::GroupReset(groups::decode_reset(&mut reader)?),
        ADD_PARTITIONS => Reply::PartitionsAdded,
        VERSION => Reply::Version {
            protocol: reader.u8()?,
            release: read_text(&mut reader)?,
        },
        REFUSED => Reply::Refused(refusal::decode(&mut reader)?),
        _ => return Err(CodecError::Command),
    };
    reader.finish()?;
    Ok((id, reply))
}

#[cfg(test)]
mod tests;
