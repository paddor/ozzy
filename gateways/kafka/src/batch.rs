//! Kafka record batches of format 2, as a producer sends them.
//!
//! A batch is checked whole before any of its records is used: its
//! checksum and attributes first, then, once its records are decoded,
//! every length in them.

use crate::api::{error, sentinel};
use crate::wire::{Malformed, Reader, Writer};

mod codec;

pub use codec::Codec;

/// Why a batch is not appended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Invalid {
    /// The checksum, a length, or the compressed data is wrong.
    Corrupt,
    /// Not format 2. Clients older than Kafka 0.11 write these.
    Format,
    /// Compressed with a codec Kafka does not define.
    Codec,
    /// A transactional or control batch. The gateway has no transactions.
    Transactional,
    /// The records take more bytes decoded than the gateway allows.
    TooLarge,
}

impl Invalid {
    /// The Kafka error code a producer gets for the batch's partition.
    pub const fn code(self) -> i16 {
        match self {
            Self::Corrupt => error::CORRUPT_MESSAGE,
            Self::Format => error::UNSUPPORTED_FOR_MESSAGE_FORMAT,
            Self::Codec => error::UNSUPPORTED_COMPRESSION_TYPE,
            Self::Transactional => error::INVALID_TXN_STATE,
            // A producer splits a batch refused this way and sends again.
            Self::TooLarge => error::MESSAGE_TOO_LARGE,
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

/// One batch whose checksum and attributes are checked. Its records are
/// read by [`Batch::records`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch<'a> {
    /// The batch's idempotent producer, if it has one.
    pub producer: Option<Producer>,
    /// Whether the batch is part of a transaction.
    pub transactional: bool,
    /// How the records are compressed.
    pub codec: Codec,
    base_timestamp: i64,
    count: i32,
    /// The records as the producer sent them.
    records: &'a [u8],
}

/// Attribute bit: the batch is part of a transaction.
const TRANSACTIONAL: i16 = 0x10;

/// Attribute bit: the batch says how a transaction ended. Only brokers write
/// those.
const CONTROL: i16 = 0x20;

/// The smallest record: its length, attributes, two deltas, two null
/// lengths, and a header count.
const LEAST_RECORD: usize = 7;

/// Bytes of a batch that follow its length field up to its checksum:
/// leader epoch, magic, and the checksum itself.
const BEFORE_CHECKED: usize = 9;

impl<'a> Batch<'a> {
    /// Read the batch at the reader and move past it. Its records are
    /// not read yet.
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
        let codec = Codec::of(attributes)?;
        if attributes & CONTROL != 0 {
            return Err(Invalid::Transactional);
        }
        let _last_offset_delta = batch.i32()?;
        let base_timestamp = batch.i64()?;
        let _max_timestamp = batch.i64()?;
        let (id, epoch, sequence) = (batch.i64()?, batch.i16()?, batch.i32()?);
        let count = batch.i32()?;
        Ok(Self {
            transactional: attributes & TRANSACTIONAL != 0,
            producer: (id >= 0).then_some(Producer {
                id,
                epoch,
                sequence,
            }),
            codec,
            base_timestamp,
            count,
            records: batch.bytes(batch.remaining())?,
        })
    }

    /// How many records the batch says it has.
    pub fn count(&self) -> Result<usize, Invalid> {
        usize::try_from(self.count).map_err(|_| Invalid::Corrupt)
    }

    /// Bytes that [`Batch::decode`] with `limit` gives, at most.
    pub fn decoded_bound(&self, limit: usize) -> usize {
        match self.codec {
            Codec::None => self.records.len().min(limit),
            Codec::Gzip | Codec::Snappy | Codec::Lz4 | Codec::Zstd => limit,
        }
    }

    /// The records as they are without compression, if that is at most `limit`
    /// bytes. Compressed records are decoded into `decoded`, which is empty.
    pub fn decode<'b>(&self, decoded: &'b mut Vec<u8>, limit: usize) -> Result<&'b [u8], Invalid>
    where
        'a: 'b,
    {
        if self.codec == Codec::None {
            return Some(self.records)
                .filter(|records| records.len() <= limit)
                .ok_or(Invalid::TooLarge);
        }
        self.codec.decode(self.records, decoded, limit)?;
        Ok(decoded)
    }

    /// The records in order, from the `bytes` that [`Self::decode`] gave.
    pub fn records<'b>(&self, bytes: &'b [u8]) -> Result<Vec<Record<'b>>, Invalid> {
        let mut reader = Reader::new(bytes);
        let count = self.count()?;
        if count > reader.remaining() / LEAST_RECORD {
            return Err(Invalid::Corrupt);
        }
        let mut records = Vec::with_capacity(count);
        for _ in 0..count {
            records.push(Record::read(&mut reader, self.base_timestamp)?);
        }
        if reader.remaining() != 0 {
            return Err(Invalid::Corrupt);
        }
        Ok(records)
    }

    /// Both steps in one.
    #[cfg(test)]
    pub fn read_all<'b>(
        &self,
        decoded: &'b mut Vec<u8>,
        limit: usize,
    ) -> Result<Vec<Record<'b>>, Invalid>
    where
        'a: 'b,
    {
        self.records(self.decode(decoded, limit)?)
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

/// Bytes a batch takes before its records.
pub const OVERHEAD: usize = 61;

/// One uncompressed batch of format 2, built a record at a time.
#[derive(Debug, Default)]
pub struct Builder {
    /// The offsets of its first and last record.
    first: i64,
    last: i64,
    base_timestamp: i64,
    max_timestamp: i64,
    count: i32,
    /// The batch so far, behind [`OVERHEAD`] bytes for its fields.
    records: Vec<u8>,
}

impl Builder {
    /// The most bytes `record` adds to a batch.
    pub fn bound(record: &Record<'_>) -> usize {
        let length = |part: Option<&[u8]>| 5 + part.map_or(0, <[u8]>::len);
        let headers = record.headers.iter();
        let headers: usize = headers
            .map(|(name, value)| length(Some(name)) + length(*value))
            .sum();
        // Length, attributes, timestamp and offset deltas, header count.
        5 + 1 + 10 + 5 + length(record.key) + length(record.value) + 5 + headers
    }

    /// Whether the batch has no record yet.
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// The bytes the batch takes so far: none while it is empty.
    pub const fn len(&self) -> usize {
        if self.is_empty() {
            0
        } else {
            self.records.len()
        }
    }

    /// Add `record` at `offset`, past every record added before.
    pub fn push(&mut self, offset: i64, record: &Record<'_>) {
        if self.is_empty() {
            self.first = offset;
            self.base_timestamp = record.timestamp;
            self.max_timestamp = record.timestamp;
            // Room for the batch's fields, which `finish` fills in, so the
            // records are not copied behind them.
            self.records.clear();
            self.records.resize(OVERHEAD, 0);
        }
        self.last = offset;
        self.max_timestamp = self.max_timestamp.max(record.timestamp);
        self.count = self.count.saturating_add(1);
        let timestamp = record.timestamp.wrapping_sub(self.base_timestamp);
        let delta = offset.wrapping_sub(self.first);
        let headers = i64::try_from(record.headers.len()).unwrap_or(i64::MAX);
        // The record's length comes first, so its size is counted before
        // its bytes are written, each once.
        let sizes = (record.headers.iter()).map(|(name, value)| {
            Writer::varint_bytes_len(Some(name)) + Writer::varint_bytes_len(*value)
        });
        let length = 1
            + Writer::varlong_len(timestamp)
            + Writer::varlong_len(delta)
            + Writer::varint_bytes_len(record.key)
            + Writer::varint_bytes_len(record.value)
            + Writer::varlong_len(headers)
            + sizes.sum::<usize>();
        Writer::new(&mut self.records).varlong(i64::try_from(length).unwrap_or(i64::MAX));
        let start = self.records.len();
        let mut writer = Writer::new(&mut self.records);
        writer.i8(0);
        writer.varlong(timestamp);
        writer.varlong(delta);
        writer.varint_bytes(record.key);
        writer.varint_bytes(record.value);
        writer.varlong(headers);
        for (name, value) in &record.headers {
            writer.varint_bytes(Some(name));
            writer.varint_bytes(*value);
        }
        debug_assert_eq!(
            self.records.len() - start,
            length,
            "the counted record length"
        );
    }

    /// The batch, empty while it has no record. The builder is empty after.
    pub fn finish(&mut self) -> Vec<u8> {
        if self.is_empty() {
            return Vec::new();
        }
        let mut batch = std::mem::take(&mut self.records);
        let after_length = batch.len() - 12;
        let mut fields = Vec::with_capacity(OVERHEAD);
        let mut writer = Writer::new(&mut fields);
        writer.i64(self.first);
        writer.i32(i32::try_from(after_length).unwrap_or(i32::MAX));
        // No leader epoch: the gateway answers no epoch questions.
        writer.i32(sentinel::NO_EPOCH);
        writer.i8(2);
        // The checksum, filled in below.
        writer.i32(0);
        // Uncompressed, no transaction, create time.
        writer.i16(0);
        let last_delta = self.last.wrapping_sub(self.first);
        writer.i32(i32::try_from(last_delta).unwrap_or(i32::MAX));
        writer.i64(self.base_timestamp);
        writer.i64(self.max_timestamp);
        // No producer.
        writer.i64(sentinel::NO_PRODUCER_ID);
        writer.i16(sentinel::NO_PRODUCER_EPOCH);
        writer.i32(sentinel::NO_SEQUENCE);
        writer.i32(self.count);
        batch[..OVERHEAD].copy_from_slice(&fields);
        let checksum = crc32c(&batch[21..]);
        batch[17..21].copy_from_slice(&checksum.to_be_bytes());
        self.count = 0;
        batch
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

/// CRC-32C (Castagnoli) of `bytes`, as Kafka checks record batches. The
/// CPU's CRC instruction where it has one: every batch in and out is
/// checked, and a table loop took most of a Fetch's time.
pub fn crc32c(bytes: &[u8]) -> u32 {
    crc32c::crc32c(bytes)
}

#[cfg(test)]
pub(crate) mod tests;
