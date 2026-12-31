//! Committed offsets: `OffsetCommit` 2 to 9, `TxnOffsetCommit` 0 to 3, and
//! `OffsetFetch` 1 to 9.
//! Layouts follow Kafka's message schemas.

use crate::api::{Api, sentinel};
use crate::wire::{Malformed, Reader, Writer};

/// An `OffsetCommit` or `TxnOffsetCommit` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit<'a> {
    /// The group.
    pub group: &'a str,
    /// The member's generation, or -1 outside group management.
    pub generation: i32,
    /// The member, or empty outside group management.
    pub member: &'a str,
    /// The static member's instance ID, from version 7.
    pub instance: Option<&'a str>,
    /// The producer ID and epoch whose transaction commits the offsets.
    pub transaction: Option<(i64, i16)>,
    /// Each topic and its partitions' offsets.
    pub topics: Vec<(&'a str, Vec<CommitPartition<'a>>)>,
}

/// One partition's offset to commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitPartition<'a> {
    /// The partition.
    pub partition: i32,
    /// The next offset to read.
    pub offset: i64,
    /// The leader epoch the client saw, from version 6, or -1.
    pub epoch: i32,
    /// The client's metadata.
    pub metadata: Option<&'a str>,
}

impl<'a> Commit<'a> {
    /// Read a request body that names at most `most` partitions.
    pub fn read(reader: &mut Reader<'a>, version: i16, most: usize) -> Result<Self, Malformed> {
        let flexible = Api::OffsetCommit.flexible(version);
        let group = reader.string(flexible)?;
        let generation = reader.i32()?;
        let member = reader.string(flexible)?;
        let instance = if version >= 7 {
            reader.nullable_string(flexible)?
        } else {
            None
        };
        if version <= 4 {
            // The retention time: offsets expire as the gateway says.
            reader.i64()?;
        }
        let topics = reader.topics(flexible, 13, most, |reader| {
            Ok(CommitPartition {
                partition: reader.i32()?,
                offset: reader.i64()?,
                epoch: if version >= 6 {
                    reader.i32()?
                } else {
                    sentinel::NO_EPOCH
                },
                metadata: reader.nullable_string(flexible)?,
            })
        })?;
        reader.tags(flexible)?;
        Ok(Self {
            group,
            generation,
            member,
            instance,
            transaction: None,
            topics,
        })
    }

    /// Read the body of a `TxnOffsetCommit` that names at most `most`
    /// partitions: the transactional ID, and the commit.
    pub fn read_transactional(
        reader: &mut Reader<'a>,
        version: i16,
        most: usize,
    ) -> Result<(&'a str, Self), Malformed> {
        let flexible = Api::TxnOffsetCommit.flexible(version);
        let id = reader.string(flexible)?;
        let group = reader.string(flexible)?;
        let transaction = Some((reader.i64()?, reader.i16()?));
        let (generation, member, instance) = if version >= 3 {
            (
                reader.i32()?,
                reader.string(flexible)?,
                reader.nullable_string(flexible)?,
            )
        } else {
            (sentinel::NO_GENERATION, "", None)
        };
        let topics = reader.topics(flexible, 13, most, |reader| {
            Ok(CommitPartition {
                partition: reader.i32()?,
                offset: reader.i64()?,
                epoch: if version >= 2 {
                    reader.i32()?
                } else {
                    sentinel::NO_EPOCH
                },
                metadata: reader.nullable_string(flexible)?,
            })
        })?;
        reader.tags(flexible)?;
        let commit = Self {
            group,
            generation,
            member,
            instance,
            transaction,
            topics,
        };
        Ok((id, commit))
    }
}

/// Write an `OffsetCommit` answer: each topic's partitions and their codes.
pub fn write_commit(writer: &mut Writer<'_>, version: i16, topics: &[(&str, Vec<(i32, i16)>)]) {
    let flexible = Api::OffsetCommit.flexible(version);
    if version >= 3 {
        writer.i32(0);
    }
    writer.topics(flexible, topics, |writer, &(partition, error)| {
        writer.i32(partition);
        writer.i16(error);
    });
    writer.tags(flexible);
}

/// Write a `TxnOffsetCommit` answer: each topic's partitions and their codes.
pub fn write_transactional(
    writer: &mut Writer<'_>,
    version: i16,
    topics: &[(&str, Vec<(i32, i16)>)],
) {
    let flexible = Api::TxnOffsetCommit.flexible(version);
    writer.i32(0);
    writer.topics(flexible, topics, |writer, &(partition, error)| {
        writer.i32(partition);
        writer.i16(error);
    });
    writer.tags(flexible);
}

/// Topics and their partitions, as `OffsetFetch` names them.
pub type Topics<'a> = Vec<(&'a str, Vec<i32>)>;

/// One group's offsets asked for: every one with `topics` `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchGroup<'a> {
    /// The group.
    pub group: &'a str,
    /// Each topic and its partitions.
    pub topics: Option<Topics<'a>>,
    /// Whether an offset that a transaction may change is refused, from
    /// version 7.
    pub stable: bool,
}

/// Read an `OffsetFetch` request body: the groups asked for, one before
/// version 8, naming at most `most` groups and partitions in all.
pub fn read_fetch<'a>(
    reader: &mut Reader<'a>,
    version: i16,
    most: usize,
) -> Result<Vec<FetchGroup<'a>>, Malformed> {
    let flexible = Api::OffsetFetch.flexible(version);
    let mut budget = most;
    let mut groups = Vec::new();
    if version <= 7 {
        let group = reader.string(flexible)?;
        let topics = fetch_topics(reader, version, flexible, &mut budget)?;
        groups.push(FetchGroup {
            group,
            topics,
            stable: false,
        });
    } else {
        let count = reader.array(flexible, 3)?;
        for _ in 0..count {
            budget = budget.checked_sub(1).ok_or(Malformed)?;
            let group = reader.string(flexible)?;
            if version >= 9 {
                // The member ID and epoch of the new group protocol, which
                // a classic member leaves null and -1.
                reader.nullable_string(flexible)?;
                reader.i32()?;
            }
            let topics = fetch_topics(reader, version, flexible, &mut budget)?;
            reader.tags(true)?;
            groups.push(FetchGroup {
                group,
                topics,
                stable: false,
            });
        }
    }
    if version >= 7 {
        let stable = reader.bool()?;
        for group in &mut groups {
            group.stable = stable;
        }
    }
    reader.tags(flexible)?;
    Ok(groups)
}

/// The topics of one group, each taking what it names, at least one,
/// from `budget`.
fn fetch_topics<'a>(
    reader: &mut Reader<'a>,
    version: i16,
    flexible: bool,
    budget: &mut usize,
) -> Result<Option<Topics<'a>>, Malformed> {
    let Some(count) = reader.count(flexible, 2)? else {
        return if version >= 2 {
            Ok(None)
        } else {
            Err(Malformed)
        };
    };
    let mut topics = Vec::with_capacity(count.min(*budget));
    for _ in 0..count {
        let name = reader.string(flexible)?;
        let count = reader.array(flexible, 4)?;
        *budget = budget.checked_sub(count.max(1)).ok_or(Malformed)?;
        let mut partitions = Vec::with_capacity(count);
        for _ in 0..count {
            partitions.push(reader.i32()?);
        }
        reader.tags(flexible)?;
        topics.push((name, partitions));
    }
    Ok(Some(topics))
}

/// One partition's committed offset, or -1 for none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedPartition {
    /// The partition.
    pub partition: i32,
    /// The committed offset, or -1.
    pub offset: i64,
    /// Its leader epoch, or -1.
    pub epoch: i32,
    /// Its metadata.
    pub metadata: String,
    /// Kafka error code.
    pub error: i16,
}

/// One group's committed offsets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FetchedGroup {
    /// The group.
    pub group: String,
    /// Kafka error code for the whole group.
    pub error: i16,
    /// Each topic and its partitions.
    pub topics: Vec<(String, Vec<FetchedPartition>)>,
}

impl FetchedPartition {
    /// No offset for `partition`, because of `error`.
    pub const fn none(partition: i32, error: i16) -> Self {
        Self {
            partition,
            offset: sentinel::NO_OFFSET,
            epoch: sentinel::NO_EPOCH,
            metadata: String::new(),
            error,
        }
    }
}

impl FetchGroup<'_> {
    /// The answer that gives the group and each partition asked for `code`.
    pub fn refused(&self, code: i16) -> FetchedGroup {
        let topic = |(name, partitions): &(&str, Vec<i32>)| {
            let partitions = partitions.iter();
            let refused = partitions.map(|partition| FetchedPartition::none(*partition, code));
            ((*name).to_owned(), refused.collect())
        };
        FetchedGroup {
            group: self.group.to_owned(),
            error: code,
            topics: self.topics.iter().flatten().map(topic).collect(),
        }
    }
}

/// Write an `OffsetFetch` answer. Before version 8 it holds the first
/// group, and before version 2 a group's error goes into each partition.
pub fn write_fetch(writer: &mut Writer<'_>, version: i16, groups: &[FetchedGroup]) {
    let flexible = Api::OffsetFetch.flexible(version);
    if version >= 3 {
        writer.i32(0);
    }
    if version <= 7 {
        let group = groups.first();
        let topics = group.map_or(&[][..], |group| &group.topics);
        fetched_topics(writer, version, flexible, topics);
        if version >= 2 {
            writer.i16(group.map_or(0, |group| group.error));
        }
    } else {
        writer.count(Some(groups.len()), flexible);
        for group in groups {
            writer.string(&group.group, flexible);
            fetched_topics(writer, version, flexible, &group.topics);
            writer.i16(group.error);
            writer.tags(flexible);
        }
    }
    writer.tags(flexible);
}

fn fetched_topics(
    writer: &mut Writer<'_>,
    version: i16,
    flexible: bool,
    topics: &[(String, Vec<FetchedPartition>)],
) {
    writer.topics(flexible, topics, |writer, fetched| {
        writer.i32(fetched.partition);
        writer.i64(fetched.offset);
        if version >= 5 {
            writer.i32(fetched.epoch);
        }
        writer.nullable_string(Some(&fetched.metadata), flexible);
        writer.i16(fetched.error);
    });
}

#[cfg(test)]
pub(crate) mod tests;
