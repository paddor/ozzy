//! Deleting groups and offsets: `DeleteGroups` 0 to 2 and `OffsetDelete`
//! 0. Layouts follow Kafka's message schemas.

use crate::api::Api;
use crate::wire::{Malformed, Reader, Writer};

/// Read a `DeleteGroups` request body: at most `most` groups.
pub fn read_groups<'a>(
    reader: &mut Reader<'a>,
    version: i16,
    mut most: usize,
) -> Result<Vec<&'a str>, Malformed> {
    let flexible = Api::DeleteGroups.flexible(version);
    let count = reader.array_within(flexible, 1, &mut most)?;
    let groups = (0..count)
        .map(|_| reader.string(flexible))
        .collect::<Result<Vec<_>, _>>()?;
    reader.tags(flexible)?;
    Ok(groups)
}

/// Write a `DeleteGroups` answer: each group with its code.
pub fn write_groups(writer: &mut Writer<'_>, version: i16, groups: &[(&str, i16)]) {
    let flexible = Api::DeleteGroups.flexible(version);
    writer.i32(0);
    writer.count(Some(groups.len()), flexible);
    for (group, error) in groups {
        writer.string(group, flexible);
        writer.i16(*error);
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

/// An `OffsetDelete` request: a group's offsets to delete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetDelete<'a> {
    /// The group.
    pub group: &'a str,
    /// Each topic and its partitions.
    pub topics: Vec<(&'a str, Vec<i32>)>,
}

impl<'a> OffsetDelete<'a> {
    /// Read a request body that names at most `most` partitions.
    pub fn read(reader: &mut Reader<'a>, most: usize) -> Result<Self, Malformed> {
        let group = reader.string(false)?;
        let count = reader.array(false, 6)?;
        let mut room = most;
        let mut topics = Vec::with_capacity(count.min(most));
        for _ in 0..count {
            let name = reader.string(false)?;
            let count = reader.array_within(false, 4, &mut room)?;
            let partitions = (0..count)
                .map(|_| reader.i32())
                .collect::<Result<Vec<_>, _>>()?;
            topics.push((name, partitions));
        }
        Ok(Self { group, topics })
    }
}

/// Write an `OffsetDelete` answer: the group's code, then each partition's.
pub fn write_offsets(writer: &mut Writer<'_>, error: i16, topics: &[(&str, Vec<(i32, i16)>)]) {
    writer.i16(error);
    writer.i32(0);
    writer.count(Some(topics.len()), false);
    for (name, partitions) in topics {
        writer.string(name, false);
        writer.count(Some(partitions.len()), false);
        for (partition, error) in partitions {
            writer.i32(*partition);
            writer.i16(*error);
        }
    }
}

/// Whether a consumer's subscription names `topic`. The subscription is
/// Kafka's consumer protocol metadata: a version, then the topics. One the
/// gateway cannot read counts as naming every topic.
pub fn subscribes(subscription: &[u8], topic: &str) -> bool {
    let mut reader = Reader::new(subscription);
    let mut names = || -> Result<bool, Malformed> {
        reader.i16()?;
        let count = reader.array(false, 2)?;
        for _ in 0..count {
            if reader.string(false)? == topic {
                return Ok(true);
            }
        }
        Ok(false)
    };
    names().unwrap_or(true)
}

#[cfg(test)]
mod tests;
