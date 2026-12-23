//! Topic configs: `DescribeConfigs` 0 to 4. The gateway tells what the
//! deployment TOML sets for each topic, and what clients gave the ones created
//! at run time. Layouts follow Kafka's message schemas.

use crate::api::{Api, error, sentinel};
use crate::wire::{Malformed, Reader, Writer};

/// Kafka's resource type of a topic.
pub const TOPIC: i8 = 2;
/// Kafka's resource type of a broker.
pub const BROKER: i8 = 4;

/// Kafka's config sources: set for the topic, by the broker's static
/// config, or Kafka's default.
const SET_FOR_TOPIC: i8 = 1;
const STATIC_BROKER: i8 = 4;
const DEFAULT: i8 = 5;

/// Kafka's config types.
const BOOLEAN: i8 = 1;
const STRING: i8 = 2;
const INT: i8 = 3;
const LONG: i8 = 5;
const LIST: i8 = 7;

/// One resource a request asks about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resource<'a> {
    /// Kafka's resource type: [`TOPIC`], [`BROKER`], or another.
    pub kind: i8,
    /// The topic's name, or the broker's node ID.
    pub name: &'a str,
    /// The config names asked for; `None` for every one.
    pub names: Option<Vec<&'a str>>,
}

/// Read a request body that names at most `most` resources, and at most
/// `most` config names in all.
pub fn read<'a>(
    reader: &mut Reader<'a>,
    version: i16,
    mut most: usize,
) -> Result<Vec<Resource<'a>>, Malformed> {
    let flexible = Api::DescribeConfigs.flexible(version);
    let mut room = most;
    let count = reader.array_within(flexible, 3, &mut most)?;
    let mut resources = Vec::with_capacity(count);
    for _ in 0..count {
        let kind = reader.i8()?;
        let name = reader.string(flexible)?;
        let names = match reader.count(flexible, 1)? {
            None => None,
            Some(count) => {
                room = room.checked_sub(count).ok_or(Malformed)?;
                let names = (0..count).map(|_| reader.string(flexible));
                Some(names.collect::<Result<Vec<_>, _>>()?)
            }
        };
        reader.tags(flexible)?;
        resources.push(Resource { kind, name, names });
    }
    // Synonyms and documentation, if asked for: the gateway has none.
    if version >= 1 {
        reader.bool()?;
    }
    if version >= 3 {
        reader.bool()?;
    }
    reader.tags(flexible)?;
    Ok(resources)
}

/// What the deployment or its creator sets for one topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Topic {
    /// Bytes per segment file.
    pub segment_bytes: u64,
    /// The age past which whole segments go, if the topic sets one.
    pub retention_secs: Option<u64>,
    /// Bytes per partition past which whole segments go, if the topic
    /// sets them.
    pub retention_bytes: Option<u64>,
    /// Copies that confirm a record: 1 on a single broker, 2 of 3 in disk
    /// quorum.
    pub copies: u8,
    /// Whether it was created at run time, so that its retention can change.
    pub created: bool,
}

/// One config of a resource.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// Kafka's name of the config.
    pub name: &'static str,
    /// Its value, as Kafka writes it.
    pub value: String,
    /// Kafka's source of the value.
    pub source: i8,
    /// Kafka's type of the value.
    pub kind: i8,
    /// Whether nothing changes it.
    pub read_only: bool,
}

impl Topic {
    /// The configs the gateway tells of, by name.
    pub fn entries(&self) -> Vec<Entry> {
        let entry = |name, value: String, source, kind| Entry {
            name,
            value,
            source,
            kind,
            read_only: !(self.created && name.starts_with("retention.")),
        };
        // Kafka writes -1 for no bound.
        let bound = |value: Option<u64>, scale: u64| match value {
            Some(value) => (value.saturating_mul(scale).to_string(), SET_FOR_TOPIC),
            None => (sentinel::NO_BOUND.to_string(), DEFAULT),
        };
        let (age, age_source) = bound(self.retention_secs, 1000);
        let (bytes, bytes_source) = bound(self.retention_bytes, 1);
        vec![
            entry("cleanup.policy", "delete".to_owned(), DEFAULT, LIST),
            // Fetched records carry the producer's time.
            entry(
                "message.timestamp.type",
                "CreateTime".to_owned(),
                DEFAULT,
                STRING,
            ),
            entry(
                "min.insync.replicas",
                self.copies.to_string(),
                STATIC_BROKER,
                INT,
            ),
            entry("retention.bytes", bytes, bytes_source, LONG),
            entry("retention.ms", age, age_source, LONG),
            entry(
                "segment.bytes",
                self.segment_bytes.to_string(),
                SET_FOR_TOPIC,
                INT,
            ),
            entry(
                "unclean.leader.election.enable",
                "false".to_owned(),
                DEFAULT,
                BOOLEAN,
            ),
        ]
    }
}

/// One resource's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Described<'a> {
    /// Its code.
    pub error: i16,
    /// Why, for a code other than 0, if Kafka says.
    pub message: Option<&'static str>,
    /// The resource type asked.
    pub kind: i8,
    /// The name asked.
    pub name: &'a str,
    /// Its configs.
    pub entries: Vec<Entry>,
}

/// The answer to each resource of `asked`: a topic's configs as `topic`
/// finds them or the code it refuses with, none for broker `local`, and error 42 for another broker or
/// resource type, as Kafka answers.
pub fn describe<'a>(
    asked: &[Resource<'a>],
    topic: impl Fn(&str) -> Result<Topic, i16>,
    local: i32,
) -> Vec<Described<'a>> {
    let own = local.to_string();
    let answer = |resource: &Resource<'a>| {
        let (error, message, mut entries) = match resource.kind {
            TOPIC => match topic(resource.name) {
                Ok(topic) => (error::NONE, None, topic.entries()),
                Err(code) => (code, None, Vec::new()),
            },
            BROKER if resource.name.is_empty() || resource.name == own => {
                (error::NONE, None, Vec::new())
            }
            BROKER => {
                let message = Some("the gateway describes only its own broker");
                (error::INVALID_REQUEST, message, Vec::new())
            }
            _ => {
                let message = Some("the gateway describes topics and brokers only");
                (error::INVALID_REQUEST, message, Vec::new())
            }
        };
        if let Some(names) = &resource.names {
            entries.retain(|entry| names.contains(&entry.name));
        }
        Described {
            error,
            message,
            kind: resource.kind,
            name: resource.name,
            entries,
        }
    };
    asked.iter().map(answer).collect()
}

/// Write the answer: no config is sensitive, and none has synonyms or
/// documentation.
pub fn write(writer: &mut Writer<'_>, version: i16, described: &[Described<'_>]) {
    let flexible = Api::DescribeConfigs.flexible(version);
    writer.i32(0);
    writer.count(Some(described.len()), flexible);
    for one in described {
        writer.i16(one.error);
        writer.nullable_string(one.message, flexible);
        writer.i8(one.kind);
        writer.string(one.name, flexible);
        writer.count(Some(one.entries.len()), flexible);
        for entry in &one.entries {
            writer.string(entry.name, flexible);
            writer.nullable_string(Some(&entry.value), flexible);
            writer.bool(entry.read_only);
            if version == 0 {
                writer.bool(entry.source == DEFAULT);
            } else {
                writer.i8(entry.source);
            }
            writer.bool(false);
            if version >= 1 {
                writer.count(Some(0), flexible);
            }
            if version >= 3 {
                writer.i8(entry.kind);
                writer.nullable_string(None, flexible);
            }
            writer.tags(flexible);
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

#[cfg(test)]
mod tests;
