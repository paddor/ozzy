//! The records of the groups topic, as `doc/KAFKA.md` lays them out.
//!
//! A record has a key part and, unless it deletes its key, a value part.
//! The last record of a key wins, in offset order. A record whose key does
//! not start with the magic is not the gateway's and is skipped.

use crate::coordinator::{Image, ImageMember};
use crate::wire::{Malformed, Reader, Writer};
use bytes::Bytes;
use std::time::Duration;

/// What every key starts with.
const MAGIC: &[u8; 4] = b"OZKG";

/// The layout version.
const VERSION: u8 = 1;

/// Key kind of a group's last generation.
const GROUP: u8 = 1;

/// What one record of the groups topic says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Entry {
    /// Group `.0` is as `.1` says, or deleted with `None`.
    Group(String, Option<Image>),
}

/// The two parts of a record holding `image`. With `blobs` false, members
/// are kept without their subscriptions and assignments, for a group too
/// large for one record.
pub fn group(image: &Image, blobs: bool) -> [Bytes; 2] {
    [key(GROUP, &image.group), value(image, blobs)]
}

fn key(kind: u8, group: &str) -> Bytes {
    let mut out = Vec::with_capacity(8 + group.len());
    out.extend_from_slice(MAGIC);
    out.extend_from_slice(&[VERSION, kind]);
    Writer::new(&mut out).string(group, false);
    out.into()
}

fn value(image: &Image, blobs: bool) -> Bytes {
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

/// Read one record's parts. `None` for a record that is not the
/// gateway's; an error for one that claims to be and is damaged.
pub fn read(parts: &[Bytes]) -> Result<Option<Entry>, Malformed> {
    let Some(key) = parts.first() else {
        return Ok(None);
    };
    let Some(rest) = key.strip_prefix(MAGIC) else {
        return Ok(None);
    };
    let mut reader = Reader::new(rest);
    if reader.i8()? as u8 != VERSION {
        return Err(Malformed);
    }
    let kind = reader.i8()? as u8;
    let name = reader.string(false)?.to_owned();
    if reader.remaining() != 0 || kind != GROUP || parts.len() > 2 {
        return Err(Malformed);
    }
    let Some(value) = parts.get(1) else {
        return Ok(Some(Entry::Group(name, None)));
    };
    let image = read_image(name.clone(), &mut Reader::new(value))?;
    Ok(Some(Entry::Group(name, Some(image))))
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
    if reader.remaining() != 0 {
        return Err(Malformed);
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
