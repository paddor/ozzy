//! Topic administration on the wire: `CreateTopics` 0 to 7, `DeleteTopics`
//! 0 to 6, and `CreatePartitions` 0 to 3. Layouts follow Kafka's message
//! schemas; [`crate::catalog`] checks and carries out what a request asks.

use crate::api::{Api, sentinel};
use crate::configs::Entry;
use crate::wire::{Malformed, Reader, Writer};

/// A topic ID as Kafka writes it; all zeros for none.
pub type Uuid = [u8; 16];

/// One topic a `CreateTopics` request asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Creatable<'a> {
    /// Its name.
    pub name: &'a str,
    /// Its partition count; -1 for the default.
    pub partitions: i32,
    /// Its replication factor; -1 for the default.
    pub replication: i16,
    /// Whether the request places the partitions on brokers itself.
    pub assigned: bool,
    /// Config names and values, in request order. A null value keeps the
    /// default.
    pub configs: Vec<(&'a str, Option<&'a str>)>,
}

/// A `CreateTopics` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Create<'a> {
    /// The topics to create.
    pub topics: Vec<Creatable<'a>>,
    /// How long the client waits for them.
    pub timeout_ms: i32,
    /// Check the topics without creating them.
    pub validate_only: bool,
}

impl<'a> Create<'a> {
    /// Read a request body that names at most `most` topics, and at most
    /// `most` configs and replica assignments in all.
    pub fn read(reader: &mut Reader<'a>, version: i16, mut most: usize) -> Result<Self, Malformed> {
        let flexible = Api::CreateTopics.flexible(version);
        let mut room = most;
        let count = reader.array_within(flexible, 10, &mut most)?;
        let mut topics = Vec::with_capacity(count);
        for _ in 0..count {
            let name = reader.string(flexible)?;
            let partitions = reader.i32()?;
            let replication = reader.i16()?;
            let assignments = reader.array_within(flexible, 6, &mut room)?;
            for _ in 0..assignments {
                let _partition = reader.i32()?;
                let brokers = reader.array(flexible, 4)?;
                for _ in 0..brokers {
                    reader.i32()?;
                }
                reader.tags(flexible)?;
            }
            let configs = reader.array_within(flexible, 3, &mut room)?;
            let mut named = Vec::with_capacity(configs);
            for _ in 0..configs {
                let config = reader.string(flexible)?;
                named.push((config, reader.nullable_string(flexible)?));
                reader.tags(flexible)?;
            }
            reader.tags(flexible)?;
            topics.push(Creatable {
                name,
                partitions,
                replication,
                assigned: assignments > 0,
                configs: named,
            });
        }
        let timeout_ms = reader.i32()?;
        let validate_only = version >= 1 && reader.bool()?;
        reader.tags(flexible)?;
        Ok(Self {
            topics,
            timeout_ms,
            validate_only,
        })
    }
}

/// One topic's answer to `CreateTopics`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Created<'a> {
    /// The name asked for.
    pub name: &'a str,
    /// The new topic's ID; zeros when none was created.
    pub id: Uuid,
    /// Its code.
    pub error: i16,
    /// Why, for a code other than 0.
    pub message: Option<String>,
    /// Its partition count; -1 on error.
    pub partitions: i32,
    /// Its replication factor; -1 on error.
    pub replication: i16,
    /// Its configs; none on error.
    pub configs: Option<Vec<Entry>>,
}

impl<'a> Created<'a> {
    /// The answer for a topic refused with `error`.
    pub fn refused(name: &'a str, error: i16, message: impl Into<String>) -> Self {
        Self {
            name,
            id: [0; 16],
            error,
            message: Some(message.into()),
            partitions: sentinel::NO_PARTITIONS,
            replication: sentinel::NO_REPLICATION,
            configs: None,
        }
    }
}

/// Write the answer to `CreateTopics`.
pub fn write_create(writer: &mut Writer<'_>, version: i16, created: &[Created<'_>]) {
    let flexible = Api::CreateTopics.flexible(version);
    // Throttle time: the gateway never throttles.
    if version >= 2 {
        writer.i32(0);
    }
    writer.count(Some(created.len()), flexible);
    for topic in created {
        writer.string(topic.name, flexible);
        if version >= 7 {
            writer.raw(&topic.id);
        }
        writer.i16(topic.error);
        if version >= 1 {
            writer.nullable_string(topic.message.as_deref(), flexible);
        }
        if version >= 5 {
            writer.i32(topic.partitions);
            writer.i16(topic.replication);
            let configs = topic.configs.as_deref();
            writer.count(configs.map(<[Entry]>::len), flexible);
            for entry in configs.unwrap_or_default() {
                writer.string(entry.name, flexible);
                writer.nullable_string(Some(&entry.value), flexible);
                writer.bool(entry.read_only);
                writer.i8(entry.source);
                writer.bool(false);
                writer.tags(flexible);
            }
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

/// One topic a `DeleteTopics` request names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Deletable<'a> {
    /// Its name, if the request gives one.
    pub name: Option<&'a str>,
    /// Its ID; zeros when the request names it.
    pub id: Uuid,
}

/// A `DeleteTopics` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Delete<'a> {
    /// The topics to delete.
    pub topics: Vec<Deletable<'a>>,
    /// How long the client waits for them.
    pub timeout_ms: i32,
}

impl<'a> Delete<'a> {
    /// Read a request body that names at most `most` topics.
    pub fn read(reader: &mut Reader<'a>, version: i16, mut most: usize) -> Result<Self, Malformed> {
        let flexible = Api::DeleteTopics.flexible(version);
        let least = if version >= 6 { 17 } else { 1 };
        let count = reader.array_within(flexible, least, &mut most)?;
        let mut topics = Vec::with_capacity(count);
        for _ in 0..count {
            if version >= 6 {
                let name = reader.nullable_string(flexible)?;
                let id = reader.bytes(16)?.try_into().map_err(|_| Malformed)?;
                reader.tags(true)?;
                topics.push(Deletable { name, id });
            } else {
                let name = Some(reader.string(flexible)?);
                topics.push(Deletable { name, id: [0; 16] });
            }
        }
        let timeout_ms = reader.i32()?;
        reader.tags(flexible)?;
        Ok(Self { topics, timeout_ms })
    }
}

/// One topic's answer to `DeleteTopics`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deleted {
    /// Its name, if known.
    pub name: Option<String>,
    /// Its ID, if known; zeros otherwise.
    pub id: Uuid,
    /// Its code.
    pub error: i16,
    /// Why, for a code other than 0.
    pub message: Option<String>,
}

/// Write the answer to `DeleteTopics`. Before version 6 a topic always
/// has the name it was asked by.
pub fn write_delete(writer: &mut Writer<'_>, version: i16, deleted: &[Deleted]) {
    let flexible = Api::DeleteTopics.flexible(version);
    // Throttle time: the gateway never throttles.
    if version >= 1 {
        writer.i32(0);
    }
    writer.count(Some(deleted.len()), flexible);
    for topic in deleted {
        if version >= 6 {
            writer.nullable_string(topic.name.as_deref(), flexible);
            writer.raw(&topic.id);
        } else {
            writer.string(topic.name.as_deref().unwrap_or_default(), flexible);
        }
        writer.i16(topic.error);
        if version >= 5 {
            writer.nullable_string(topic.message.as_deref(), flexible);
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

/// One topic a `CreatePartitions` request names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Growable<'a> {
    /// Its name.
    pub name: &'a str,
    /// How many partitions it has from then on.
    pub partitions: i32,
    /// Whether the request places the new ones on brokers itself.
    pub assigned: bool,
}

/// A `CreatePartitions` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grow<'a> {
    /// The topics that get more partitions.
    pub topics: Vec<Growable<'a>>,
    /// How long the client waits for them.
    pub timeout_ms: i32,
    /// Check the topics without changing them.
    pub validate_only: bool,
}

impl<'a> Grow<'a> {
    /// Read a request body that names at most `most` topics, and at most
    /// `most` replica assignments in all.
    pub fn read(reader: &mut Reader<'a>, version: i16, mut most: usize) -> Result<Self, Malformed> {
        let flexible = Api::CreatePartitions.flexible(version);
        let mut room = most;
        let count = reader.array_within(flexible, 6, &mut most)?;
        let mut topics = Vec::with_capacity(count);
        for _ in 0..count {
            let name = reader.string(flexible)?;
            let partitions = reader.i32()?;
            let assignments = reader.count(flexible, 1)?.unwrap_or(0);
            room = room.checked_sub(assignments).ok_or(Malformed)?;
            for _ in 0..assignments {
                let brokers = reader.array(flexible, 4)?;
                for _ in 0..brokers {
                    reader.i32()?;
                }
                reader.tags(flexible)?;
            }
            reader.tags(flexible)?;
            topics.push(Growable {
                name,
                partitions,
                assigned: assignments > 0,
            });
        }
        let timeout_ms = reader.i32()?;
        let validate_only = reader.bool()?;
        reader.tags(flexible)?;
        Ok(Self {
            topics,
            timeout_ms,
            validate_only,
        })
    }
}

/// One topic's answer to `CreatePartitions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grown<'a> {
    /// The name asked for.
    pub name: &'a str,
    /// Its code.
    pub error: i16,
    /// Why, for a code other than 0.
    pub message: Option<String>,
}

/// Write the answer to `CreatePartitions`.
pub fn write_grow(writer: &mut Writer<'_>, version: i16, grown: &[Grown<'_>]) {
    let flexible = Api::CreatePartitions.flexible(version);
    // Throttle time: the gateway never throttles.
    writer.i32(0);
    writer.count(Some(grown.len()), flexible);
    for topic in grown {
        writer.string(topic.name, flexible);
        writer.i16(topic.error);
        writer.nullable_string(topic.message.as_deref(), flexible);
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

#[cfg(test)]
pub mod tests;
