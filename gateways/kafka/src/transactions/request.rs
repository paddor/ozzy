//! The requests about transactions: `InitProducerId` 0 to 5, and
//! `AddPartitionsToTxn`, `AddOffsetsToTxn`, and `EndTxn` 0 to 3. Layouts follow
//! Kafka's message schemas.

use super::producer::By;
use crate::api::{Api, error, sentinel};
use crate::wire::{Malformed, Reader, Writer};

/// An `InitProducerId` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InitRequest<'a> {
    /// The transactional ID, or none for a producer that is only idempotent.
    pub id: Option<&'a str>,
    /// How long its transactions may take, in milliseconds.
    pub timeout_ms: i32,
    /// The producer that asks for a new epoch, from version 3.
    pub by: Option<By>,
}

impl<'a> InitRequest<'a> {
    /// Read a request body.
    pub fn read(reader: &mut Reader<'a>, version: i16) -> Result<Self, Malformed> {
        let flexible = Api::InitProducerId.flexible(version);
        let id = reader.nullable_string(flexible)?;
        let timeout_ms = reader.i32()?;
        let by = if version >= 3 {
            let by = By::read(reader)?;
            (by.producer != sentinel::NO_PRODUCER_ID).then_some(by)
        } else {
            None
        };
        reader.tags(flexible)?;
        Ok(Self { id, timeout_ms, by })
    }
}

/// Write the body of an `InitProducerId` answer: the producer, or a code.
pub fn write_init(writer: &mut Writer<'_>, version: i16, producer: Result<By, i16>) {
    // Throttle time: the gateway never throttles.
    writer.i32(0);
    writer.i16(code(Api::InitProducerId, version, producer.err()));
    writer.i64(producer.map_or(sentinel::NO_PRODUCER_ID, |by| by.producer));
    writer.i16(producer.map_or(sentinel::NO_PRODUCER_EPOCH, |by| by.epoch));
    writer.tags(Api::InitProducerId.flexible(version));
}

/// An `AddPartitionsToTxn` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddPartitions<'a> {
    /// The transactional ID.
    pub id: &'a str,
    /// Its producer.
    pub by: By,
    /// Each topic and the partitions the transaction writes to.
    pub topics: Vec<(&'a str, Vec<i32>)>,
}

impl<'a> AddPartitions<'a> {
    /// Read a request body that names at most `most` partitions.
    pub fn read(reader: &mut Reader<'a>, version: i16, most: usize) -> Result<Self, Malformed> {
        let flexible = Api::AddPartitionsToTxn.flexible(version);
        let (id, by) = (reader.string(flexible)?, By::read(reader)?);
        let count = reader.array(flexible, 3)?;
        let mut budget = most;
        let mut topics = Vec::with_capacity(count.min(most));
        for _ in 0..count {
            let name = reader.string(flexible)?;
            let count = reader.array(flexible, 4)?;
            budget = budget.checked_sub(count.max(1)).ok_or(Malformed)?;
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                partitions.push(reader.i32()?);
            }
            reader.tags(flexible)?;
            topics.push((name, partitions));
        }
        reader.tags(flexible)?;
        Ok(Self { id, by, topics })
    }
}

/// Write the body of an `AddPartitionsToTxn` answer: `codes` for each topic of
/// `topics`, in order.
pub fn write_partitions(
    writer: &mut Writer<'_>,
    version: i16,
    topics: &[(&str, Vec<i32>)],
    codes: impl Fn(&str) -> i16,
) {
    let flexible = Api::AddPartitionsToTxn.flexible(version);
    writer.i32(0);
    let answered = |(name, partitions): &(&str, Vec<i32>)| {
        let code = code(Api::AddPartitionsToTxn, version, Some(codes(name)));
        let partitions = partitions.iter().map(|partition| (*partition, code));
        ((*name).to_owned(), partitions.collect())
    };
    let topics: Vec<(String, Vec<(i32, i16)>)> = topics.iter().map(answered).collect();
    writer.topics(flexible, &topics, |writer, &(partition, code)| {
        writer.i32(partition);
        writer.i16(code);
    });
    writer.tags(flexible);
}

/// An `AddOffsetsToTxn` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AddOffsets<'a> {
    /// The transactional ID.
    pub id: &'a str,
    /// Its producer.
    pub by: By,
    /// The group whose offsets the transaction commits.
    pub group: &'a str,
}

impl<'a> AddOffsets<'a> {
    /// Read a request body.
    pub fn read(reader: &mut Reader<'a>, version: i16) -> Result<Self, Malformed> {
        let flexible = Api::AddOffsetsToTxn.flexible(version);
        let asked = Self {
            id: reader.string(flexible)?,
            by: By::read(reader)?,
            group: reader.string(flexible)?,
        };
        reader.tags(flexible)?;
        Ok(asked)
    }
}

/// An `EndTxn` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct End<'a> {
    /// The transactional ID.
    pub id: &'a str,
    /// Its producer.
    pub by: By,
    /// Whether the transaction is committed, not aborted.
    pub commit: bool,
}

impl<'a> End<'a> {
    /// Read a request body.
    pub fn read(reader: &mut Reader<'a>, version: i16) -> Result<Self, Malformed> {
        let flexible = Api::EndTxn.flexible(version);
        let asked = Self {
            id: reader.string(flexible)?,
            by: By::read(reader)?,
            commit: reader.bool()?,
        };
        reader.tags(flexible)?;
        Ok(asked)
    }
}

/// Write the body of an `AddOffsetsToTxn` or `EndTxn` answer, whose only news is
/// `error`.
pub fn write_code(writer: &mut Writer<'_>, api: Api, version: i16, error: i16) {
    writer.i32(0);
    writer.i16(code(api, version, Some(error)));
    writer.tags(api.flexible(version));
}

/// The code `version` of `api` has for `error`: older ones do not know that a
/// producer can be fenced by another.
fn code(api: Api, version: i16, error: Option<i16>) -> i16 {
    let known = match api {
        Api::InitProducerId => 4,
        _ => 2,
    };
    match error.unwrap_or(error::NONE) {
        error::PRODUCER_FENCED if version < known => error::INVALID_PRODUCER_EPOCH,
        error => error,
    }
}

impl By {
    fn read(reader: &mut Reader<'_>) -> Result<Self, Malformed> {
        Ok(Self {
            producer: reader.i64()?,
            epoch: reader.i16()?,
        })
    }
}

#[cfg(test)]
pub(crate) mod tests;
