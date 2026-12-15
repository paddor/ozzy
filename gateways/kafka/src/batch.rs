//! Kafka record batches of format 2, as a producer sends them.
//!
//! A batch is checked whole before any of its records is used: its
//! checksum and attributes first, then, once its records are decoded,
//! every length in them.

use crate::wire::{Malformed, Reader, Writer};
use std::io::Read;

/// Why a batch is not appended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Invalid {
    /// The checksum, a length, or the compressed data is wrong.
    Corrupt,
    /// Not format 2. Clients older than Kafka 0.11 write these.
    Format,
    /// Compressed with a codec the gateway does not read: gzip, snappy,
    /// or one Kafka does not define.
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
            Self::Corrupt => 2,
            Self::Format => 43,
            Self::Codec => 76,
            Self::Transactional => 48,
            // A producer splits a batch refused this way and sends again.
            Self::TooLarge => 10,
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

/// How the records of a batch are compressed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Codec {
    /// Not at all.
    None,
    /// The LZ4 frame format.
    Lz4,
    /// Zstandard frames.
    Zstd,
}

/// One batch whose checksum and attributes are checked. Its records are
/// read by [`Batch::records`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch<'a> {
    /// The batch's idempotent producer, if it has one.
    pub producer: Option<Producer>,
    /// How the records are compressed.
    pub codec: Codec,
    base_timestamp: i64,
    count: i32,
    /// The records as the producer sent them.
    records: &'a [u8],
}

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
        let codec = match attributes & 0x07 {
            0 => Codec::None,
            3 => Codec::Lz4,
            4 => Codec::Zstd,
            _ => return Err(Invalid::Codec),
        };
        if attributes & 0x30 != 0 {
            return Err(Invalid::Transactional);
        }
        let _last_offset_delta = batch.i32()?;
        let base_timestamp = batch.i64()?;
        let _max_timestamp = batch.i64()?;
        let (id, epoch, sequence) = (batch.i64()?, batch.i16()?, batch.i32()?);
        let count = batch.i32()?;
        Ok(Self {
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

    /// Bytes the records take as the producer sent them.
    pub const fn sent_bytes(&self) -> usize {
        self.records.len()
    }

    /// Bytes [`Batch::records`] with `limit` takes decoded, at most.
    pub fn decoded_bound(&self, limit: usize) -> usize {
        match self.codec {
            Codec::None => self.records.len().min(limit),
            Codec::Lz4 | Codec::Zstd => limit,
        }
    }

    /// The records in order, if they take at most `limit` bytes decoded.
    /// Compressed records are decoded into `decoded` first.
    pub fn records<'b>(
        &self,
        decoded: &'b mut Vec<u8>,
        limit: usize,
    ) -> Result<Vec<Record<'b>>, Invalid>
    where
        'a: 'b,
    {
        let start = decoded.len();
        match self.codec {
            Codec::None if self.records.len() > limit => return Err(Invalid::TooLarge),
            Codec::None => {}
            Codec::Lz4 => {
                let options = lz4rip::frame::FrameDecoderOptions {
                    dictionary: None,
                    max_output: Some(limit),
                };
                let frames = lz4rip::frame::FrameDecoder::with_options(self.records, options);
                // The decoder sizes its own reads by the frame's block size,
                // so `decoded` grows only as the output does.
                let most = u64::try_from(limit).unwrap_or(u64::MAX);
                let read = frames.take(most.saturating_add(1)).read_to_end(decoded);
                read.map_err(|failure| match lz4rip::frame::Error::from(failure) {
                    lz4rip::frame::Error::DecompressedSizeLimit { .. } => Invalid::TooLarge,
                    _ => Invalid::Corrupt,
                })?;
            }
            Codec::Zstd => {
                let mut context = zrip::DecompressContext::new();
                let read = context.decompress_into_with_limit(self.records, decoded, limit);
                read.map_err(|failure| match failure {
                    zrip::DecompressError::OutputTooSmall => Invalid::TooLarge,
                    _ => Invalid::Corrupt,
                })?;
            }
        }
        let bytes = match self.codec {
            Codec::None => self.records,
            Codec::Lz4 | Codec::Zstd => &decoded[start..],
        };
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
    first: i64,
    last: i64,
    base_timestamp: i64,
    max_timestamp: i64,
    count: i32,
    records: Vec<u8>,
    scratch: Vec<u8>,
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
            OVERHEAD + self.records.len()
        }
    }

    /// Add `record` at `offset`, past every record added before.
    pub fn push(&mut self, offset: i64, record: &Record<'_>) {
        if self.is_empty() {
            self.first = offset;
            self.base_timestamp = record.timestamp;
            self.max_timestamp = record.timestamp;
        }
        self.last = offset;
        self.max_timestamp = self.max_timestamp.max(record.timestamp);
        self.count = self.count.saturating_add(1);
        self.scratch.clear();
        let mut writer = Writer::new(&mut self.scratch);
        writer.i8(0);
        writer.varlong(record.timestamp.wrapping_sub(self.base_timestamp));
        writer.varlong(offset.wrapping_sub(self.first));
        writer.varint_bytes(record.key);
        writer.varint_bytes(record.value);
        writer.varlong(i64::try_from(record.headers.len()).unwrap_or(i64::MAX));
        for (name, value) in &record.headers {
            writer.varint_bytes(Some(name));
            writer.varint_bytes(*value);
        }
        let mut writer = Writer::new(&mut self.records);
        writer.varlong(i64::try_from(self.scratch.len()).unwrap_or(i64::MAX));
        writer.raw(&self.scratch);
    }

    /// Append the batch to `out`, nothing while it is empty.
    pub fn finish(&self, out: &mut Vec<u8>) {
        if self.is_empty() {
            return;
        }
        let start = out.len();
        let after_length = OVERHEAD - 12 + self.records.len();
        let mut writer = Writer::new(out);
        writer.i64(self.first);
        writer.i32(i32::try_from(after_length).unwrap_or(i32::MAX));
        // No leader epoch: the gateway answers no epoch questions.
        writer.i32(-1);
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
        writer.i64(-1);
        writer.i16(-1);
        writer.i32(-1);
        writer.i32(self.count);
        writer.raw(&self.records);
        let checksum = crc32c(&out[start + 21..]);
        out[start + 17..start + 21].copy_from_slice(&checksum.to_be_bytes());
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
