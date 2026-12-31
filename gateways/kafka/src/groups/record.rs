//! The records of the groups topic, as `doc/KAFKA.md` lays them out.
//!
//! A record has a key part and, unless it deletes its key, a value part. One
//! that repeats an earlier record has a third part, that record's offset. The
//! last record of a key wins, in offset order, and a repeated one counts as
//! from where it was. A record whose key does not start with the magic is not
//! the gateway's and is skipped.
//!
//! Offsets that a transaction commits wait as pending ones, until its mark says
//! what became of it. The gateway that coordinates the transaction writes the
//! mark, any other record the group's own coordinator.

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

/// Key kind of an offset that waits for its transaction.
const PENDING: u8 = 3;

/// Key kind of a transaction's outcome.
const MARK: u8 = 4;

/// The parts of the key and value before that of a repeated record.
const PLAIN: usize = 2;

/// What a record is about. Keys sort by group first.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Key {
    /// A group's last generation.
    Group(String),
    /// A group's committed offset of one partition.
    Offset(OffsetKey),
    /// An offset of one partition that a producer's transaction commits.
    Pending(PendingKey),
    /// What became of a producer's transaction.
    Mark(MarkKey),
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

/// A transaction's offset of one topic partition for a group.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PendingKey {
    /// The group.
    pub group: String,
    /// The transaction's producer ID.
    pub producer: i64,
    /// The topic.
    pub topic: String,
    /// The partition.
    pub partition: i32,
}

/// A group in a producer's transaction.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct MarkKey {
    /// The group.
    pub group: String,
    /// The transaction's producer ID.
    pub producer: i64,
}

impl Key {
    /// The group the key belongs to.
    pub fn group(&self) -> &str {
        match self {
            Self::Group(group) => group,
            Self::Offset(key) => &key.group,
            Self::Pending(key) => &key.group,
            Self::Mark(key) => &key.group,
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
    /// An offset that waits for its transaction.
    Pending(Pending),
    /// What became of a transaction.
    Mark(Mark),
}

/// An offset as `TxnOffsetCommit` gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Pending {
    /// The producer's epoch.
    pub epoch: i16,
    /// The offset, committed with the transaction.
    pub offset: Committed,
}

/// What became of a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Mark {
    /// Later for a later transaction of the producer. Only the first mark with
    /// a number counts.
    pub number: u64,
    /// The producer's epoch from then on. An older one is fenced.
    pub epoch: i16,
    /// Whether it was committed, not aborted.
    pub committed: bool,
    /// When, in Unix milliseconds.
    pub time: i64,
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
        Some(Value::Offset(committed)) => parts.push(offset_value(None, committed)),
        Some(Value::Pending(pending)) => {
            parts.push(offset_value(Some(pending.epoch), &pending.offset));
        }
        Some(Value::Mark(mark)) => {
            let mut value = Vec::with_capacity(19);
            let mut writer = Writer::new(&mut value);
            writer.i64(mark.number.cast_signed());
            writer.i16(mark.epoch);
            writer.bool(mark.committed);
            writer.i64(mark.time);
            parts.push(value.into());
        }
    }
    parts
}

/// What a record that repeats the one at `offset` has behind its other parts.
pub fn repeated(offset: u64) -> Bytes {
    Bytes::copy_from_slice(&offset.to_be_bytes())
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
        Key::Pending(key) => {
            writer.raw(&[VERSION, PENDING]);
            writer.string(&key.group, false);
            writer.i64(key.producer);
            writer.string(&key.topic, false);
            writer.i32(key.partition);
        }
        Key::Mark(key) => {
            writer.raw(&[VERSION, MARK]);
            writer.string(&key.group, false);
            writer.i64(key.producer);
        }
    }
    out.into()
}

/// A committed offset, behind its producer's epoch if a transaction commits it.
fn offset_value(epoch: Option<i16>, committed: &Committed) -> Bytes {
    let mut out = Vec::with_capacity(26 + committed.metadata.len());
    let mut writer = Writer::new(&mut out);
    if let Some(epoch) = epoch {
        writer.i16(epoch);
    }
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

/// One record as it was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Said {
    /// What it is about.
    pub key: Key,
    /// What it says, `None` for a deletion.
    pub value: Option<Value>,
    /// The offset of the record it repeats.
    pub repeats: Option<u64>,
}

/// Whether a record's parts say for the first time what became of a
/// transaction. Other gateways write those.
pub fn marks(parts: &[Bytes]) -> bool {
    let rest = parts.first().and_then(|key| key.strip_prefix(MAGIC));
    parts.len() == PLAIN && rest.is_some_and(|rest| rest.starts_with(&[VERSION, MARK]))
}

/// Read one record's parts. `None` for a record that is not the gateway's; an
/// error for one that claims to be and is damaged.
pub fn read(parts: &[Bytes]) -> Result<Option<Said>, Malformed> {
    let Some(rest) = parts.first().and_then(|key| key.strip_prefix(MAGIC)) else {
        return Ok(None);
    };
    let mut reader = Reader::new(rest);
    if reader.i8()?.cast_unsigned() != VERSION || parts.len() > PLAIN + 1 {
        return Err(Malformed);
    }
    let repeats = match parts
        .get(PLAIN)
        .map(|offset| <[u8; 8]>::try_from(&offset[..]))
    {
        None => None,
        Some(Ok(offset)) => Some(u64::from_be_bytes(offset)),
        Some(Err(_)) => return Err(Malformed),
    };
    let key = read_key(&mut reader)?;
    if reader.remaining() != 0 {
        return Err(Malformed);
    }
    let value = match parts.get(1) {
        None => None,
        Some(value) => Some(read_value(&key, value)?),
    };
    Ok(Some(Said {
        key,
        value,
        repeats,
    }))
}

fn read_key(reader: &mut Reader<'_>) -> Result<Key, Malformed> {
    Ok(match reader.i8()?.cast_unsigned() {
        GROUP => Key::Group(reader.string(false)?.to_owned()),
        OFFSET => Key::Offset(OffsetKey {
            group: reader.string(false)?.to_owned(),
            topic: reader.string(false)?.to_owned(),
            partition: reader.i32()?,
        }),
        PENDING => Key::Pending(PendingKey {
            group: reader.string(false)?.to_owned(),
            producer: reader.i64()?,
            topic: reader.string(false)?.to_owned(),
            partition: reader.i32()?,
        }),
        MARK => Key::Mark(MarkKey {
            group: reader.string(false)?.to_owned(),
            producer: reader.i64()?,
        }),
        _ => return Err(Malformed),
    })
}

/// What `value` says of `key`.
fn read_value(key: &Key, value: &[u8]) -> Result<Value, Malformed> {
    let mut reader = Reader::new(value);
    let value = match key {
        Key::Group(group) => Value::Group(read_image(group.clone(), &mut reader)?),
        Key::Offset(_) => Value::Offset(read_offset(&mut reader)?),
        Key::Pending(_) => Value::Pending(Pending {
            epoch: reader.i16()?,
            offset: read_offset(&mut reader)?,
        }),
        Key::Mark(_) => Value::Mark(Mark {
            number: reader.i64()?.cast_unsigned(),
            epoch: reader.i16()?,
            committed: reader.bool()?,
            time: reader.i64()?,
        }),
    };
    if reader.remaining() != 0 {
        return Err(Malformed);
    }
    Ok(value)
}

fn read_offset(reader: &mut Reader<'_>) -> Result<Committed, Malformed> {
    Ok(Committed {
        offset: reader.i64()?,
        epoch: reader.i32()?,
        metadata: reader.string(false)?.to_owned(),
        time: reader.i64()?,
    })
}

fn read_image(group: String, reader: &mut Reader<'_>) -> Result<Image, Malformed> {
    let generation = reader.i32()?;
    let owned = |text: Option<&str>| text.map(str::to_owned);
    let protocol_type = owned(reader.nullable_string(false)?);
    let protocol = owned(reader.nullable_string(false)?);
    let leader = owned(reader.nullable_string(false)?);
    // A member takes four string lengths, two timeouts, and two lengths.
    let count = reader.array(false, 24)?;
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
