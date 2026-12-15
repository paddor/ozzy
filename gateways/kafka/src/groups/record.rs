//! The records of the groups topic, as `doc/KAFKA.md` lays them out.
//!
//! A record has a key part and, unless it deletes its key, a value part.
//! The last record of a key wins, in offset order. A record whose key does
//! not start with the magic is not the gateway's and is skipped.

use crate::wire::{Malformed, Reader, Writer};
use bytes::Bytes;
use std::time::Duration;

/// What every key starts with.
const MAGIC: &[u8; 4] = b"OZKG";

/// The layout version.
const VERSION: u8 = 1;

/// Key kind of a group's last generation.
const GROUP: u8 = 1;

/// Key kind of a committed offset.
const OFFSET: u8 = 2;

/// What a record is about. Keys sort by group first.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Key {
    /// A group's last generation.
    Group(String),
    /// A group's committed offset of one partition.
    Offset(OffsetKey),
}

/// A group's committed offset of one topic partition.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct OffsetKey {
    /// The group.
    pub group: String,
    /// The topic.
    pub topic: String,
    /// The partition.
    pub partition: i32,
}

impl Key {
    /// The group the key belongs to.
    pub fn group(&self) -> &str {
        match self {
            Self::Group(group) => group,
            Self::Offset(key) => &key.group,
        }
    }
}

/// A group as the groups topic keeps it: its last completed generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Image {
    /// The group's name.
    pub group: String,
    /// The generation.
    pub generation: i32,
    /// The group's kind.
    pub protocol_type: Option<String>,
    /// The generation's protocol.
    pub protocol: Option<String>,
    /// The leader's member ID.
    pub leader: Option<String>,
    /// The generation's members, in join order.
    pub members: Vec<ImageMember>,
}

/// One member of a stored generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageMember {
    /// The member's ID.
    pub member: String,
    /// Its instance ID, if static.
    pub instance: Option<String>,
    /// Its client ID.
    pub client: String,
    /// Its client's address.
    pub host: String,
    /// Its session timeout.
    pub session: Duration,
    /// Its rebalance timeout.
    pub rebalance: Duration,
    /// Its metadata for the generation's protocol.
    pub subscription: Bytes,
    /// The partitions the leader gave it.
    pub assignment: Bytes,
}

/// What a record says of its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Value {
    /// A group's last generation.
    Group(Image),
    /// A committed offset.
    Offset(Committed),
}

/// A committed offset, as `OffsetCommit` gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Committed {
    /// The next offset the group reads.
    pub offset: i64,
    /// The leader epoch the client saw, or -1.
    pub epoch: i32,
    /// The client's metadata; empty when it sent none.
    pub metadata: String,
    /// When it was committed, in Unix milliseconds.
    pub time: i64,
}

/// The parts of a record that sets `key` to `value`, or deletes it. A group
/// record longer than `most` bytes keeps its members without their
/// subscriptions and assignments.
pub fn encode(key: &Key, value: Option<&Value>, most: usize) -> Vec<Bytes> {
    let mut parts = vec![key_part(key)];
    match value {
        None => {}
        Some(Value::Group(image)) => {
            let mut value = group_value(image, true);
            if parts[0].len() + value.len() > most {
                value = group_value(image, false);
            }
            parts.push(value);
        }
        Some(Value::Offset(committed)) => parts.push(offset_value(committed)),
    }
    parts
}

fn key_part(key: &Key) -> Bytes {
    let mut out = Vec::with_capacity(32);
    out.extend_from_slice(MAGIC);
    let mut writer = Writer::new(&mut out);
    match key {
        Key::Group(group) => {
            writer.raw(&[VERSION, GROUP]);
            writer.string(group, false);
        }
        Key::Offset(key) => {
            writer.raw(&[VERSION, OFFSET]);
            writer.string(&key.group, false);
            writer.string(&key.topic, false);
            writer.i32(key.partition);
        }
    }
    out.into()
}

fn offset_value(committed: &Committed) -> Bytes {
    let mut out = Vec::with_capacity(24 + committed.metadata.len());
    let mut writer = Writer::new(&mut out);
    writer.i64(committed.offset);
    writer.i32(committed.epoch);
    writer.string(&committed.metadata, false);
    writer.i64(committed.time);
    out.into()
}

fn group_value(image: &Image, blobs: bool) -> Bytes {
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.i32(image.generation);
    writer.nullable_string(image.protocol_type.as_deref(), false);
    writer.nullable_string(image.protocol.as_deref(), false);
    writer.nullable_string(image.leader.as_deref(), false);
    writer.count(Some(image.members.len()), false);
    let blob = |bytes: &Bytes| if blobs { bytes.to_vec() } else { Vec::new() };
    for member in &image.members {
        writer.string(&member.member, false);
        writer.nullable_string(member.instance.as_deref(), false);
        writer.string(&member.client, false);
        writer.string(&member.host, false);
        writer.i32(millis(member.session));
        writer.i32(millis(member.rebalance));
        writer.nullable_bytes(Some(&blob(&member.subscription)), false);
        writer.nullable_bytes(Some(&blob(&member.assignment)), false);
    }
    out.into()
}

fn millis(duration: Duration) -> i32 {
    i32::try_from(duration.as_millis()).unwrap_or(i32::MAX)
}

/// Read one record's parts: its key and what it says, `None` for a
/// deletion. `None` for a record that is not the gateway's; an error for
/// one that claims to be and is damaged.
pub fn read(parts: &[Bytes]) -> Result<Option<(Key, Option<Value>)>, Malformed> {
    let Some(rest) = parts.first().and_then(|key| key.strip_prefix(MAGIC)) else {
        return Ok(None);
    };
    let mut reader = Reader::new(rest);
    if reader.i8()?.cast_unsigned() != VERSION || parts.len() > 2 {
        return Err(Malformed);
    }
    let key = match reader.i8()?.cast_unsigned() {
        GROUP => Key::Group(reader.string(false)?.to_owned()),
        OFFSET => Key::Offset(OffsetKey {
            group: reader.string(false)?.to_owned(),
            topic: reader.string(false)?.to_owned(),
            partition: reader.i32()?,
        }),
        _ => return Err(Malformed),
    };
    if reader.remaining() != 0 {
        return Err(Malformed);
    }
    let Some(value) = parts.get(1) else {
        return Ok(Some((key, None)));
    };
    let mut reader = Reader::new(value);
    let value = match &key {
        Key::Group(group) => Value::Group(read_image(group.clone(), &mut reader)?),
        Key::Offset(_) => Value::Offset(Committed {
            offset: reader.i64()?,
            epoch: reader.i32()?,
            metadata: reader.string(false)?.to_owned(),
            time: reader.i64()?,
        }),
    };
    if reader.remaining() != 0 {
        return Err(Malformed);
    }
    Ok(Some((key, Some(value))))
}

fn read_image(group: String, reader: &mut Reader<'_>) -> Result<Image, Malformed> {
    let generation = reader.i32()?;
    let owned = |text: Option<&str>| text.map(str::to_owned);
    let protocol_type = owned(reader.nullable_string(false)?);
    let protocol = owned(reader.nullable_string(false)?);
    let leader = owned(reader.nullable_string(false)?);
    // A member takes four string lengths, two timeouts, and two lengths.
    let count = reader.count(false, 24)?.ok_or(Malformed)?;
    let mut members = Vec::with_capacity(count);
    for _ in 0..count {
        let member = reader.string(false)?.to_owned();
        let instance = owned(reader.nullable_string(false)?);
        let client = reader.string(false)?.to_owned();
        let host = reader.string(false)?.to_owned();
        let timeout = |millis: i32| Duration::from_millis(u64::try_from(millis).unwrap_or(0));
        let (session, rebalance) = (timeout(reader.i32()?), timeout(reader.i32()?));
        let bytes = |bytes: Option<&[u8]>| bytes.map(Bytes::copy_from_slice).ok_or(Malformed);
        let subscription = bytes(reader.nullable_bytes(false)?)?;
        let assignment = bytes(reader.nullable_bytes(false)?)?;
        members.push(ImageMember {
            member,
            instance,
            client,
            host,
            session,
            rebalance,
            subscription,
            assignment,
        });
    }
    Ok(Image {
        group,
        generation,
        protocol_type,
        protocol,
        leader,
        members,
    })
}
