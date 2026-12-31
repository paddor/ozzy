//! Group membership requests and answers: `FindCoordinator` 0 to 4,
//! `JoinGroup` 0 to 9, `SyncGroup` 0 to 5, `Heartbeat` 0 to 4, and
//! `LeaveGroup` 0 to 5. Layouts follow Kafka's message schemas.

use crate::api::{Api, sentinel};
use crate::wire::{Malformed, Reader, Writer};
use bytes::Bytes;

/// Key type of a group in `FindCoordinator`.
pub const GROUP_KEY: i8 = 0;

/// The key type of a transactional ID.
pub const TRANSACTION_KEY: i8 = 1;

/// A `FindCoordinator` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Find<'a> {
    /// 0 for groups, 1 for transactions.
    pub key_type: i8,
    /// The groups asked for: one before version 4.
    pub keys: Vec<&'a str>,
}

impl<'a> Find<'a> {
    /// Read a request body that names at most `most` keys.
    pub fn read(reader: &mut Reader<'a>, version: i16, mut most: usize) -> Result<Self, Malformed> {
        let flexible = Api::FindCoordinator.flexible(version);
        let mut keys = Vec::new();
        if version <= 3 {
            keys.push(reader.string(flexible)?);
        }
        let key_type = if version >= 1 {
            reader.i8()?
        } else {
            GROUP_KEY
        };
        if version >= 4 {
            let count = reader.array_within(flexible, 1, &mut most)?;
            keys.reserve(count);
            for _ in 0..count {
                keys.push(reader.string(flexible)?);
            }
        }
        reader.tags(flexible)?;
        Ok(Self { key_type, keys })
    }
}

/// The coordinator of one key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found<'a> {
    /// The key asked for.
    pub key: &'a str,
    /// Kafka error code.
    pub error: i16,
    /// Kafka node ID of the coordinator, or -1.
    pub node: i32,
    /// Its host, empty with an error.
    pub host: &'a str,
    /// Its port, or -1.
    pub port: i32,
}

/// Write a `FindCoordinator` answer's body. Before version 4 only the
/// first key's coordinator is written.
pub fn write_find(writer: &mut Writer<'_>, version: i16, found: &[Found<'_>]) {
    let flexible = Api::FindCoordinator.flexible(version);
    if version >= 1 {
        // Throttle time: the gateway never throttles.
        writer.i32(0);
    }
    if version <= 3 {
        let none = Found {
            key: "",
            error: crate::api::error::UNKNOWN_SERVER_ERROR,
            node: sentinel::NO_NODE,
            host: "",
            port: sentinel::NO_PORT,
        };
        let one = found.first().unwrap_or(&none);
        writer.i16(one.error);
        if version >= 1 {
            writer.nullable_string(None, flexible);
        }
        writer.i32(one.node);
        writer.string(one.host, flexible);
        writer.i32(one.port);
    } else {
        writer.count(Some(found.len()), flexible);
        for one in found {
            writer.string(one.key, flexible);
            writer.i32(one.node);
            writer.string(one.host, flexible);
            writer.i32(one.port);
            writer.i16(one.error);
            writer.nullable_string(None, flexible);
            writer.tags(flexible);
        }
    }
    writer.tags(flexible);
}

/// A `JoinGroup` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Join<'a> {
    /// The group's name.
    pub group: &'a str,
    /// How long the member lives without a heartbeat.
    pub session_ms: i32,
    /// How long a rebalance waits for the member to join again. Version 0
    /// has none and uses the session timeout.
    pub rebalance_ms: i32,
    /// The member's ID, empty for a member the group does not know yet.
    pub member: &'a str,
    /// The static member's instance ID.
    pub instance: Option<&'a str>,
    /// The kind of group, such as `consumer` or `connect`.
    pub protocol_type: &'a str,
    /// The protocols the member speaks, by preference, with its metadata
    /// for each.
    pub protocols: Vec<(&'a str, &'a [u8])>,
}

impl<'a> Join<'a> {
    /// Read a request body.
    pub fn read(reader: &mut Reader<'a>, version: i16) -> Result<Self, Malformed> {
        let flexible = Api::JoinGroup.flexible(version);
        let group = reader.string(flexible)?;
        let session_ms = reader.i32()?;
        let rebalance_ms = if version >= 1 {
            reader.i32()?
        } else {
            session_ms
        };
        let member = reader.string(flexible)?;
        let instance = if version >= 5 {
            reader.nullable_string(flexible)?
        } else {
            None
        };
        let protocol_type = reader.string(flexible)?;
        // A protocol takes a name length and a metadata length at least.
        let count = reader.array(flexible, 3)?;
        let mut protocols = Vec::with_capacity(count);
        for _ in 0..count {
            let name = reader.string(flexible)?;
            let metadata = reader.nullable_bytes(flexible)?.ok_or(Malformed)?;
            protocols.push((name, metadata));
            reader.tags(flexible)?;
        }
        if version >= 8 {
            let _reason = reader.nullable_string(flexible)?;
        }
        reader.tags(flexible)?;
        Ok(Self {
            group,
            session_ms,
            rebalance_ms,
            member,
            instance,
            protocol_type,
            protocols,
        })
    }
}

/// One member as the group leader learns of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Joined {
    /// The member's ID.
    pub member: String,
    /// Its instance ID, if static.
    pub instance: Option<String>,
    /// Its metadata for the chosen protocol.
    pub metadata: Bytes,
}

/// The answer to a `JoinGroup` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinAnswer {
    /// Kafka error code.
    pub error: i16,
    /// The generation joined, or -1.
    pub generation: i32,
    /// The group's kind.
    pub protocol_type: Option<String>,
    /// The protocol the group chose.
    pub protocol: Option<String>,
    /// The leader's member ID, empty without a leader.
    pub leader: String,
    /// The member's ID: the one given out, with error 79 too.
    pub member: String,
    /// Every member with its metadata, for the leader only.
    pub members: Vec<Joined>,
}

impl JoinAnswer {
    /// An answer with only an error, and the member ID it was asked for.
    pub fn error(error: i16, member: &str) -> Self {
        Self {
            error,
            generation: sentinel::NO_GENERATION,
            protocol_type: None,
            protocol: None,
            leader: String::new(),
            member: member.to_owned(),
            members: Vec::new(),
        }
    }
}

/// Write a `JoinGroup` answer's body.
pub fn write_join(writer: &mut Writer<'_>, version: i16, answer: &JoinAnswer) {
    let flexible = Api::JoinGroup.flexible(version);
    if version >= 2 {
        writer.i32(0);
    }
    writer.i16(answer.error);
    writer.i32(answer.generation);
    if version >= 7 {
        writer.nullable_string(answer.protocol_type.as_deref(), flexible);
        writer.nullable_string(answer.protocol.as_deref(), flexible);
    } else {
        // Not nullable before version 7: Kafka sends an empty name.
        writer.string(answer.protocol.as_deref().unwrap_or(""), flexible);
    }
    writer.string(&answer.leader, flexible);
    if version >= 9 {
        // The leader always assigns.
        writer.bool(false);
    }
    writer.string(&answer.member, flexible);
    writer.count(Some(answer.members.len()), flexible);
    for member in &answer.members {
        writer.string(&member.member, flexible);
        if version >= 5 {
            writer.nullable_string(member.instance.as_deref(), flexible);
        }
        writer.nullable_bytes(Some(&member.metadata), flexible);
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

/// A `SyncGroup` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sync<'a> {
    /// The group's name.
    pub group: &'a str,
    /// The generation the member joined.
    pub generation: i32,
    /// The member's ID.
    pub member: &'a str,
    /// The static member's instance ID.
    pub instance: Option<&'a str>,
    /// The group kind the member expects, from version 5.
    pub protocol_type: Option<&'a str>,
    /// The protocol the member expects, from version 5.
    pub protocol: Option<&'a str>,
    /// Each member's assignment, sent by the leader only.
    pub assignments: Vec<(&'a str, &'a [u8])>,
}

impl<'a> Sync<'a> {
    /// Read a request body.
    pub fn read(reader: &mut Reader<'a>, version: i16) -> Result<Self, Malformed> {
        let flexible = Api::SyncGroup.flexible(version);
        let group = reader.string(flexible)?;
        let generation = reader.i32()?;
        let member = reader.string(flexible)?;
        let instance = if version >= 3 {
            reader.nullable_string(flexible)?
        } else {
            None
        };
        let (protocol_type, protocol) = if version >= 5 {
            (
                reader.nullable_string(flexible)?,
                reader.nullable_string(flexible)?,
            )
        } else {
            (None, None)
        };
        let count = reader.array(flexible, 3)?;
        let mut assignments = Vec::with_capacity(count);
        for _ in 0..count {
            let member = reader.string(flexible)?;
            let assignment = reader.nullable_bytes(flexible)?.ok_or(Malformed)?;
            assignments.push((member, assignment));
            reader.tags(flexible)?;
        }
        reader.tags(flexible)?;
        Ok(Self {
            group,
            generation,
            member,
            instance,
            protocol_type,
            protocol,
            assignments,
        })
    }
}

/// The answer to a `SyncGroup` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncAnswer {
    /// Kafka error code.
    pub error: i16,
    /// The group's kind.
    pub protocol_type: Option<String>,
    /// The group's protocol.
    pub protocol: Option<String>,
    /// The member's assignment, empty with an error.
    pub assignment: Bytes,
}

impl SyncAnswer {
    /// An answer with only an error.
    pub const fn error(error: i16) -> Self {
        Self {
            error,
            protocol_type: None,
            protocol: None,
            assignment: Bytes::new(),
        }
    }
}

/// Write a `SyncGroup` answer's body.
pub fn write_sync(writer: &mut Writer<'_>, version: i16, answer: &SyncAnswer) {
    let flexible = Api::SyncGroup.flexible(version);
    if version >= 1 {
        writer.i32(0);
    }
    writer.i16(answer.error);
    if version >= 5 {
        writer.nullable_string(answer.protocol_type.as_deref(), flexible);
        writer.nullable_string(answer.protocol.as_deref(), flexible);
    }
    writer.nullable_bytes(Some(&answer.assignment), flexible);
    writer.tags(flexible);
}

/// A `Heartbeat` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Heartbeat<'a> {
    /// The group's name.
    pub group: &'a str,
    /// The generation the member is in.
    pub generation: i32,
    /// The member's ID.
    pub member: &'a str,
    /// The static member's instance ID.
    pub instance: Option<&'a str>,
}

impl<'a> Heartbeat<'a> {
    /// Read a request body.
    pub fn read(reader: &mut Reader<'a>, version: i16) -> Result<Self, Malformed> {
        let flexible = Api::Heartbeat.flexible(version);
        let group = reader.string(flexible)?;
        let generation = reader.i32()?;
        let member = reader.string(flexible)?;
        let instance = if version >= 3 {
            reader.nullable_string(flexible)?
        } else {
            None
        };
        reader.tags(flexible)?;
        Ok(Self {
            group,
            generation,
            member,
            instance,
        })
    }
}

/// Write a `Heartbeat` answer's body.
pub fn write_heartbeat(writer: &mut Writer<'_>, version: i16, error: i16) {
    if version >= 1 {
        writer.i32(0);
    }
    writer.i16(error);
    writer.tags(Api::Heartbeat.flexible(version));
}

/// One member that leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Leaving<'a> {
    /// The member's ID, empty to remove a static member by instance ID.
    pub member: &'a str,
    /// The static member's instance ID.
    pub instance: Option<&'a str>,
}

/// A `LeaveGroup` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leave<'a> {
    /// The group's name.
    pub group: &'a str,
    /// The members that leave: one before version 3.
    pub members: Vec<Leaving<'a>>,
}

impl<'a> Leave<'a> {
    /// Read a request body that names at most `most` members.
    pub fn read(reader: &mut Reader<'a>, version: i16, mut most: usize) -> Result<Self, Malformed> {
        let flexible = Api::LeaveGroup.flexible(version);
        let group = reader.string(flexible)?;
        let mut members = Vec::new();
        if version <= 2 {
            let member = reader.string(flexible)?;
            members.push(Leaving {
                member,
                instance: None,
            });
        } else {
            let count = reader.array_within(flexible, 2, &mut most)?;
            members.reserve(count);
            for _ in 0..count {
                let member = reader.string(flexible)?;
                let instance = reader.nullable_string(flexible)?;
                if version >= 5 {
                    let _reason = reader.nullable_string(flexible)?;
                }
                reader.tags(flexible)?;
                members.push(Leaving { member, instance });
            }
        }
        reader.tags(flexible)?;
        Ok(Self { group, members })
    }
}

/// What became of one member that left.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Left {
    /// The member's ID as asked.
    pub member: String,
    /// Its instance ID as asked.
    pub instance: Option<String>,
    /// Kafka error code.
    pub error: i16,
}

impl Leave<'_> {
    /// What became of the members when none could leave because of `code`.
    pub fn refused(&self, code: i16) -> Vec<Left> {
        let left = |leaving: &Leaving<'_>| Left {
            member: leaving.member.to_owned(),
            instance: leaving.instance.map(str::to_owned),
            error: code,
        };
        self.members.iter().map(left).collect()
    }
}

/// Write a `LeaveGroup` answer's body. Before version 3 the one member's
/// error is the answer's error.
pub fn write_leave(writer: &mut Writer<'_>, version: i16, left: &[Left]) {
    let flexible = Api::LeaveGroup.flexible(version);
    if version >= 1 {
        writer.i32(0);
    }
    if version <= 2 {
        writer.i16(
            left.first()
                .map_or(crate::api::error::NONE, |one| one.error),
        );
    } else {
        writer.i16(crate::api::error::NONE);
        writer.count(Some(left.len()), flexible);
        for one in left {
            writer.string(&one.member, flexible);
            writer.nullable_string(one.instance.as_deref(), flexible);
            writer.i16(one.error);
            writer.tags(flexible);
        }
    }
    writer.tags(flexible);
}

#[cfg(test)]
pub(crate) mod tests;
