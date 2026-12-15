//! Kafka record batches of format 2, as a producer sends them.
//!
//! A batch is checked whole before any of its records is used: its
//! checksum, its attributes, and every length in it.

use crate::wire::{Malformed, Reader};

/// Why a batch is not appended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Invalid {
    /// The checksum or a length is wrong.
    Corrupt,
    /// Not format 2. Clients older than Kafka 0.11 write these.
    Format,
    /// The batch is compressed. The gateway reads plain batches only.
    Compressed,
    /// A transactional or control batch. The gateway has no transactions.
    Transactional,
}

impl Invalid {
    /// The Kafka error code a producer gets for the batch's partition.
    pub const fn code(self) -> i16 {
        match self {
            Self::Corrupt => 2,
            Self::Format => 43,
            Self::Compressed => 76,
            Self::Transactional => 48,
        }
    }
}

impl From<Malformed> for Invalid {
    fn from(_: Malformed) -> Self {
        Self::Corrupt
    }
}

/// The idempotent producer of a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Producer {
    /// Producer ID from `InitProducerId`.
    pub id: i64,
    /// Producer epoch.
    pub epoch: i16,
    /// Sequence of the batch's first record.
    pub sequence: i32,
}

/// One header of a record: its key and its value, which may be null.
pub type Header<'a> = (&'a [u8], Option<&'a [u8]>);

/// One record of a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record<'a> {
    /// Milliseconds since the epoch, from the producer.
    pub timestamp: i64,
    /// The key, or null.
    pub key: Option<&'a [u8]>,
    /// The value, or null.
    pub value: Option<&'a [u8]>,
    /// The headers in order, repeats kept.
    pub headers: Vec<Header<'a>>,
}

/// One checked batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch<'a> {
    /// The batch's idempotent producer, if it has one.
    pub producer: Option<Producer>,
    /// The records in order.
    pub records: Vec<Record<'a>>,
}

/// The smallest record: its length, attributes, two deltas, two null
/// lengths, and a header count.
const LEAST_RECORD: usize = 7;

/// Bytes of a batch that follow its length field up to its checksum:
/// leader epoch, magic, and the checksum itself.
const BEFORE_CHECKED: usize = 9;

impl<'a> Batch<'a> {
    /// Read the batch at the reader and move past it.
    pub fn read(reader: &mut Reader<'a>) -> Result<Self, Invalid> {
        let _base_offset = reader.i64()?;
        let length = usize::try_from(reader.i32()?).map_err(|_| Invalid::Corrupt)?;
        let mut batch = Reader::new(reader.bytes(length)?);
        let _partition_leader_epoch = batch.i32()?;
        if batch.i8()? != 2 {
            return Err(Invalid::Format);
        }
        let checksum = batch.i32()?.cast_unsigned();
        let checked = length.checked_sub(BEFORE_CHECKED).ok_or(Invalid::Corrupt)?;
        if crc32c(Reader::clone(&batch).bytes(checked)?) != checksum {
            return Err(Invalid::Corrupt);
        }
        let attributes = batch.i16()?;
        if attributes & 0x07 != 0 {
            return Err(Invalid::Compressed);
        }
        if attributes & 0x30 != 0 {
            return Err(Invalid::Transactional);
        }
        let _last_offset_delta = batch.i32()?;
        let base_timestamp = batch.i64()?;
        let _max_timestamp = batch.i64()?;
        let (id, epoch, sequence) = (batch.i64()?, batch.i16()?, batch.i32()?);
        let count = batch.count(false, LEAST_RECORD)?.ok_or(Invalid::Corrupt)?;
        let mut records = Vec::with_capacity(count);
        for _ in 0..count {
            records.push(Record::read(&mut batch, base_timestamp)?);
        }
        if batch.remaining() != 0 {
            return Err(Invalid::Corrupt);
        }
        Ok(Self {
            producer: (id >= 0).then_some(Producer {
                id,
                epoch,
                sequence,
            }),
            records,
        })
    }
}

impl<'a> Record<'a> {
    fn read(batch: &mut Reader<'a>, base_timestamp: i64) -> Result<Self, Invalid> {
        let length = usize::try_from(batch.varint()?).map_err(|_| Invalid::Corrupt)?;
        let mut record = Reader::new(batch.bytes(length)?);
        let _attributes = record.i8()?;
        let timestamp = base_timestamp.wrapping_add(record.varlong()?);
        let _offset_delta = record.varint()?;
        let key = record.varint_bytes()?;
        let value = record.varint_bytes()?;
        let count = usize::try_from(record.varint()?).map_err(|_| Invalid::Corrupt)?;
        // A header takes two length bytes at least.
        if count > record.remaining() / 2 {
            return Err(Invalid::Corrupt);
        }
        let mut headers = Vec::with_capacity(count);
        for _ in 0..count {
            let name = record.varint_bytes()?.ok_or(Invalid::Corrupt)?;
            headers.push((name, record.varint_bytes()?));
        }
        if record.remaining() != 0 {
            return Err(Invalid::Corrupt);
        }
        Ok(Self {
            timestamp,
            key,
            value,
            headers,
        })
    }
}

/// Every batch of one partition's `records` field, in order.
pub fn batches(bytes: &[u8]) -> Result<Vec<Batch<'_>>, Invalid> {
    let mut reader = Reader::new(bytes);
    let mut batches = Vec::new();
    while reader.remaining() != 0 {
        batches.push(Batch::read(&mut reader)?);
    }
    Ok(batches)
}

/// CRC-32C (Castagnoli) of `bytes`, as Kafka checks record batches.
pub fn crc32c(bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0_u32; 256];
        let mut index = 0;
        while index < 256 {
            let mut value = index as u32;
            let mut bit = 0;
            while bit < 8 {
                value = if value & 1 == 0 {
                    value >> 1
                } else {
                    (value >> 1) ^ 0x82f6_3b78
                };
                bit += 1;
            }
            table[index] = value;
            index += 1;
        }
        table
    };
    let folded = bytes.iter().fold(!0_u32, |crc, &byte| {
        TABLE[usize::from((crc as u8) ^ byte)] ^ (crc >> 8)
    });
    !folded
}

#[cfg(test)]
pub(crate) mod tests;
