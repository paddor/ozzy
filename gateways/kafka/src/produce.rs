//! Produce requests and answers, versions 3 to 9, and `InitProducerId`,
//! versions 0 to 5.

use crate::api::{Api, sentinel};
use crate::wire::{Malformed, Reader, Writer};

/// The record batches for one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Partition<'a> {
    /// Partition number.
    pub index: i32,
    /// The partition's record batches, or null.
    pub records: Option<&'a [u8]>,
}

/// A Produce request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request<'a> {
    /// Whether the producer is transactional.
    pub transactional: bool,
    /// -1 and 1 wait for confirmation; 0 gets no answer.
    pub acks: i16,
    /// How long the producer waits for confirmation, in milliseconds.
    pub timeout_ms: i32,
    /// Each topic and its partitions, in request order.
    pub topics: Vec<(&'a str, Vec<Partition<'a>>)>,
}

impl<'a> Request<'a> {
    /// Read a request body that names at most `most` partitions.
    pub fn read(reader: &mut Reader<'a>, version: i16, most: usize) -> Result<Self, Malformed> {
        let flexible = Api::Produce.flexible(version);
        let transactional = reader.nullable_string(flexible)?.is_some();
        let (acks, timeout_ms) = (reader.i16()?, reader.i32()?);
        // A partition takes its number and a length.
        let topics = reader.topics(flexible, 5, most, |reader| {
            Ok(Partition {
                index: reader.i32()?,
                records: reader.nullable_bytes(flexible)?,
            })
        })?;
        reader.tags(flexible)?;
        Ok(Self {
            transactional,
            acks,
            timeout_ms,
            topics,
        })
    }
}

/// What became of one partition's batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Appended {
    /// Partition number.
    pub index: i32,
    /// Kafka error code.
    pub error: i16,
    /// Offset of the first record, or -1.
    pub base_offset: i64,
}

/// Write a Produce answer's body: each topic with its partitions.
pub fn write(writer: &mut Writer<'_>, version: i16, topics: &[(&str, Vec<Appended>)]) {
    let flexible = Api::Produce.flexible(version);
    writer.topics(flexible, topics, |writer, partition| {
        writer.i32(partition.index);
        writer.i16(partition.error);
        writer.i64(partition.base_offset);
        // Log append time: records keep the producer's time.
        writer.i64(sentinel::NO_TIMESTAMP);
        if version >= 5 {
            // Log start offset: not known to a producer's gateway.
            writer.i64(sentinel::NO_OFFSET);
        }
        if version >= 8 {
            // No per-record errors and no message.
            writer.count(Some(0), flexible);
            writer.nullable_string(None, flexible);
        }
    });
    // Throttle time: the gateway never throttles.
    writer.i32(0);
    writer.tags(flexible);
}

/// Read the body of an `InitProducerId` request: whether it names a
/// transaction.
pub fn read_init(reader: &mut Reader<'_>, version: i16) -> Result<bool, Malformed> {
    let flexible = Api::InitProducerId.flexible(version);
    let transactional = reader.nullable_string(flexible)?.is_some();
    let _transaction_timeout_ms = reader.i32()?;
    if version >= 3 {
        // A producer that asks again after an error gets a new ID.
        let (_producer_id, _producer_epoch) = (reader.i64()?, reader.i16()?);
    }
    reader.tags(flexible)?;
    Ok(transactional)
}

/// Write the body of an `InitProducerId` answer.
pub fn write_init(writer: &mut Writer<'_>, version: i16, error: i16, producer: i64) {
    // Throttle time: the gateway never throttles.
    writer.i32(0);
    writer.i16(error);
    writer.i64(producer);
    writer.i16(if producer < 0 {
        sentinel::NO_PRODUCER_EPOCH
    } else {
        0
    });
    writer.tags(Api::InitProducerId.flexible(version));
}

#[cfg(test)]
pub(crate) mod tests;
