//! The records of the transactions topic.
//!
//! All records about one transactional ID are in one partition, in the order
//! that decides what counts. A decision has one part: what it says of the ID.
//! It names the number that comes after the last decision its writer knew, so
//! of two made at once only the first in the partition counts. A staged record
//! has a header, then the parts of a Kafka record as its topic will have them.
//!
//! The layouts use the primitives of Kafka's protocol, big endian.

use crate::api::sentinel;
use crate::batch::Producer;
use crate::wire::{Malformed, Reader, Writer};
use bytes::Bytes;

/// Starts every record of the gateway's. A record without it is skipped.
const MAGIC: &[u8; 4] = b"OZKT";

/// The layout version this gateway writes and reads.
const VERSION: u8 = 1;

/// Record kinds.
const IDLE: u8 = 1;
const OPEN: u8 = 2;
const END: u8 = 3;
const FORGET: u8 = 4;
const STAGED: u8 = 5;

/// A decision about a transactional ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Decision {
    /// One more than that of the ID's last decision, from 1.
    pub number: u64,
    /// When it was made, in Unix milliseconds.
    pub time: i64,
    /// What it says.
    pub what: What,
}

/// What a decision says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum What {
    /// The ID has this producer and no transaction. Says all there is to know
    /// of the ID. With the number of the last decision it repeats that.
    Idle(Idle),
    /// The producer's transaction begins, unless it did already, and takes this
    /// group.
    Open {
        /// The group whose offsets it commits.
        group: Option<String>,
    },
    /// The transaction takes nothing more. What it staged goes to its topics,
    /// or nowhere.
    End {
        /// Whether it was committed, not aborted.
        commit: bool,
        /// The producer's epoch from then on.
        epoch: i16,
    },
    /// The ID was idle for so long that it is gone.
    Forget,
}

/// An ID without a transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Idle {
    /// The ID of its producer.
    pub producer: i64,
    /// The producer's epoch.
    pub epoch: i16,
    /// The epoch the producer had when it asked for this one, or -1.
    pub before: i16,
    /// How long its transactions may take, in milliseconds.
    pub timeout_ms: i32,
    /// Whether the producer's last transaction was committed, if it had one.
    pub committed: Option<bool>,
}

/// What stands before a staged Kafka record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Staged<'a> {
    /// The transactional ID.
    pub id: &'a str,
    /// The producer, with the record's own sequence.
    pub producer: Producer,
    /// The topic the record is for.
    pub topic: &'a str,
    /// The partition it is for.
    pub partition: i32,
}

/// One record as it was read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Said<'a> {
    /// A decision about this transactional ID.
    Decision(&'a str, Decision),
    /// A Kafka record, whose parts follow the first.
    Staged(Staged<'a>),
}

/// The record of `decision` about `id`.
pub fn decision(id: &str, decision: &Decision) -> Bytes {
    let kind = match decision.what {
        What::Idle(_) => IDLE,
        What::Open { .. } => OPEN,
        What::End { .. } => END,
        What::Forget => FORGET,
    };
    let mut out = begin(kind, id);
    let mut writer = Writer::new(&mut out);
    writer.i64(decision.number.cast_signed());
    writer.i64(decision.time);
    match &decision.what {
        What::Idle(idle) => {
            writer.i64(idle.producer);
            writer.i16(idle.epoch);
            writer.i16(idle.before);
            writer.i32(idle.timeout_ms);
            writer.i8(idle.committed.map_or(-1, i8::from));
        }
        What::Open { group } => writer.nullable_string(group.as_deref(), false),
        What::End { commit, epoch } => {
            writer.bool(*commit);
            writer.i16(*epoch);
        }
        What::Forget => {}
    }
    out.into()
}

/// The first part of a staged record.
pub fn staged(header: &Staged<'_>) -> Bytes {
    let mut out = begin(STAGED, header.id);
    let mut writer = Writer::new(&mut out);
    writer.i64(header.producer.id);
    writer.i16(header.producer.epoch);
    writer.i32(header.producer.sequence);
    writer.string(header.topic, false);
    writer.i32(header.partition);
    out.into()
}

fn begin(kind: u8, id: &str) -> Vec<u8> {
    let mut out = MAGIC.to_vec();
    let mut writer = Writer::new(&mut out);
    writer.raw(&[VERSION, kind]);
    writer.string(id, false);
    out
}

/// Read one record's parts. `None` for a record that is not the gateway's; an
/// error for one that claims to be and is damaged.
pub fn read(parts: &[Bytes]) -> Result<Option<Said<'_>>, Malformed> {
    let Some(rest) = parts.first().and_then(|part| part.strip_prefix(MAGIC)) else {
        return Ok(None);
    };
    let mut reader = Reader::new(rest);
    if reader.i8()?.cast_unsigned() != VERSION {
        return Err(Malformed);
    }
    let kind = reader.i8()?.cast_unsigned();
    let id = reader.string(false)?;
    let said = if kind == STAGED {
        Said::Staged(Staged {
            id,
            producer: Producer {
                id: reader.i64()?,
                epoch: reader.i16()?,
                sequence: reader.i32()?,
            },
            topic: reader.string(false)?,
            partition: reader.i32()?,
        })
    } else {
        Said::Decision(id, read_decision(&mut reader, kind)?)
    };
    if reader.remaining() != 0 {
        return Err(Malformed);
    }
    Ok(Some(said))
}

fn read_decision(reader: &mut Reader<'_>, kind: u8) -> Result<Decision, Malformed> {
    let (number, time) = (reader.i64()?.cast_unsigned(), reader.i64()?);
    let what = match kind {
        IDLE => What::Idle(Idle {
            producer: reader.i64()?,
            epoch: reader.i16()?,
            before: reader.i16()?,
            timeout_ms: reader.i32()?,
            committed: match reader.i8()? {
                -1 => None,
                0 => Some(false),
                1 => Some(true),
                _ => return Err(Malformed),
            },
        }),
        OPEN => What::Open {
            group: reader.nullable_string(false)?.map(str::to_owned),
        },
        END => What::End {
            commit: reader.bool()?,
            epoch: reader.i16()?,
        },
        FORGET => What::Forget,
        _ => return Err(Malformed),
    };
    Ok(Decision { number, time, what })
}

impl Idle {
    /// A producer that no ID had before.
    pub const fn new(producer: i64, timeout_ms: i32) -> Self {
        Self {
            producer,
            epoch: 0,
            before: sentinel::NO_PRODUCER_EPOCH,
            timeout_ms,
            committed: None,
        }
    }
}

#[cfg(test)]
mod tests;
