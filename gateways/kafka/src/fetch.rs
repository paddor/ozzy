//! Fetch requests and answers, versions 4 to 12, and `ListOffsets`,
//! versions 1 to 6.

use crate::api::{Api, sentinel};
use crate::wire::{Malformed, Reader, Writer};

/// One partition of a Fetch request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Partition {
    /// Partition number.
    pub index: i32,
    /// The leader epoch the consumer knows, or -1.
    pub leader_epoch: i32,
    /// The offset to read from.
    pub offset: i64,
    /// Record bytes the consumer takes from this partition.
    pub max_bytes: i32,
}

/// The partitions of one topic in a request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Topic<'a, P> {
    /// The topic's name.
    pub name: &'a str,
    /// Its partitions, in request order.
    pub partitions: Vec<P>,
}

/// A Fetch request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request<'a> {
    /// Longest wait for `min_bytes`, in milliseconds.
    pub max_wait_ms: i32,
    /// Record bytes worth answering for.
    pub min_bytes: i32,
    /// Record bytes the answer takes at most, past its first batch.
    pub max_bytes: i32,
    /// The topics, in request order.
    pub topics: Vec<Topic<'a, Partition>>,
}

impl<'a> Request<'a> {
    /// Read a request body that names at most `most` partitions.
    pub fn read(reader: &mut Reader<'a>, version: i16, most: usize) -> Result<Self, Malformed> {
        let flexible = Api::Fetch.flexible(version);
        let _replica_id = reader.i32()?;
        let (max_wait_ms, min_bytes, max_bytes) = (reader.i32()?, reader.i32()?, reader.i32()?);
        let _isolation_level = reader.i8()?;
        if version >= 7 {
            // Fetch sessions: the gateway answers session 0, so every
            // request names all its partitions.
            let (_session_id, _session_epoch) = (reader.i32()?, reader.i32()?);
        }
        // A topic takes a name and a count at least; a partition its
        // number, offset, and size.
        let count = reader.array(flexible, 3)?;
        let mut topics = Vec::with_capacity(count);
        let mut room = most;
        for _ in 0..count {
            let name = reader.string(flexible)?;
            let count = reader.array_within(flexible, 16, &mut room)?;
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                partitions.push(Partition::read(reader, version)?);
            }
            reader.tags(flexible)?;
            topics.push(Topic { name, partitions });
        }
        if version >= 7 {
            skip_forgotten(reader, flexible)?;
        }
        if version >= 11 {
            let _rack = reader.string(flexible)?;
        }
        reader.tags(flexible)?;
        Ok(Self {
            max_wait_ms,
            min_bytes,
            max_bytes,
            topics,
        })
    }
}

impl Partition {
    /// Read one partition of a Fetch request.
    fn read(reader: &mut Reader<'_>, version: i16) -> Result<Self, Malformed> {
        let index = reader.i32()?;
        let leader_epoch = if version >= 9 {
            reader.i32()?
        } else {
            sentinel::NO_EPOCH
        };
        let offset = reader.i64()?;
        if version >= 12 {
            let _last_fetched_epoch = reader.i32()?;
        }
        if version >= 5 {
            let _log_start_offset = reader.i64()?;
        }
        let max_bytes = reader.i32()?;
        reader.tags(Api::Fetch.flexible(version))?;
        Ok(Self {
            index,
            leader_epoch,
            offset,
            max_bytes,
        })
    }
}

/// Pass the partitions an incremental fetch session drops. Without a
/// session there are none to drop, so they are read and ignored.
fn skip_forgotten(reader: &mut Reader<'_>, flexible: bool) -> Result<(), Malformed> {
    let count = reader.array(flexible, 3)?;
    for _ in 0..count {
        let _name = reader.string(flexible)?;
        let partitions = reader.array(flexible, 4)?;
        reader.bytes(partitions * 4)?;
        reader.tags(flexible)?;
    }
    Ok(())
}

/// What one partition of a Fetch answer carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched {
    /// Partition number.
    pub index: i32,
    /// Kafka error code.
    pub error: i16,
    /// The end of the confirmed records, as far as the gateway knows.
    pub high_watermark: i64,
    /// Record batches, empty when none were ready.
    pub records: Vec<u8>,
}

/// Write a Fetch answer's body.
pub fn write(writer: &mut Writer<'_>, version: i16, topics: &[(&str, Vec<Fetched>)]) {
    let flexible = Api::Fetch.flexible(version);
    // The records once, beside each topic's and partition's fields.
    let fields = |(name, partitions): &(&str, Vec<Fetched>)| {
        let records = partitions.iter().map(|partition| partition.records.len());
        name.len() + 8 + partitions.len() * 64 + records.sum::<usize>()
    };
    writer.reserve(16 + topics.iter().map(fields).sum::<usize>());
    // Throttle time: the gateway never throttles.
    writer.i32(0);
    if version >= 7 {
        writer.i16(0);
        // No fetch session.
        writer.i32(0);
    }
    writer.count(Some(topics.len()), flexible);
    for (name, partitions) in topics {
        writer.string(name, flexible);
        writer.count(Some(partitions.len()), flexible);
        for partition in partitions {
            writer.i32(partition.index);
            writer.i16(partition.error);
            writer.i64(partition.high_watermark);
            // Last stable offset: without transactions, the high watermark.
            writer.i64(partition.high_watermark);
            if version >= 5 {
                // Log start offset: unknown.
                writer.i64(sentinel::NO_OFFSET);
            }
            // No aborted transactions.
            writer.count(None, flexible);
            if version >= 11 {
                // No preferred read replica.
                writer.i32(sentinel::NO_NODE);
            }
            writer.nullable_bytes(Some(&partition.records), flexible);
            writer.tags(flexible);
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

/// One partition of a `ListOffsets` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Asked {
    /// Partition number.
    pub index: i32,
    /// -2 for the earliest offset, -1 for the end, else Unix
    /// milliseconds. The newest record's time, -3, needs version 7.
    pub timestamp: i64,
}

/// Read a `ListOffsets` request body that names at most `most`
/// partitions.
pub fn read_list<'a>(
    reader: &mut Reader<'a>,
    version: i16,
    most: usize,
) -> Result<Vec<Topic<'a, Asked>>, Malformed> {
    let flexible = Api::ListOffsets.flexible(version);
    let _replica_id = reader.i32()?;
    if version >= 2 {
        let _isolation_level = reader.i8()?;
    }
    let count = reader.array(flexible, 3)?;
    let mut topics = Vec::with_capacity(count);
    let mut room = most;
    for _ in 0..count {
        let name = reader.string(flexible)?;
        let count = reader.array_within(flexible, 12, &mut room)?;
        let mut partitions = Vec::with_capacity(count);
        for _ in 0..count {
            let index = reader.i32()?;
            if version >= 4 {
                let _leader_epoch = reader.i32()?;
            }
            let timestamp = reader.i64()?;
            reader.tags(flexible)?;
            partitions.push(Asked { index, timestamp });
        }
        reader.tags(flexible)?;
        topics.push(Topic { name, partitions });
    }
    reader.tags(flexible)?;
    Ok(topics)
}

/// One partition of a `ListOffsets` answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Listed {
    /// Partition number.
    pub index: i32,
    /// Kafka error code.
    pub error: i16,
    /// The found record's timestamp, or -1.
    pub timestamp: i64,
    /// The found offset, or -1.
    pub offset: i64,
    /// The partition's leader epoch, or -1.
    pub leader_epoch: i32,
}

impl Listed {
    /// Partition `index` without an offset, because of `error`.
    pub const fn refused(index: i32, error: i16) -> Self {
        Self {
            index,
            error,
            timestamp: sentinel::NO_TIMESTAMP,
            offset: sentinel::NO_OFFSET,
            leader_epoch: sentinel::NO_EPOCH,
        }
    }
}

/// Write a `ListOffsets` answer's body.
pub fn write_list(writer: &mut Writer<'_>, version: i16, topics: &[(&str, Vec<Listed>)]) {
    let flexible = Api::ListOffsets.flexible(version);
    if version >= 2 {
        writer.i32(0);
    }
    writer.count(Some(topics.len()), flexible);
    for (name, partitions) in topics {
        writer.string(name, flexible);
        writer.count(Some(partitions.len()), flexible);
        for partition in partitions {
            writer.i32(partition.index);
            writer.i16(partition.error);
            writer.i64(partition.timestamp);
            writer.i64(partition.offset);
            if version >= 4 {
                writer.i32(partition.leader_epoch);
            }
            writer.tags(flexible);
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

#[cfg(test)]
pub(crate) mod tests;
