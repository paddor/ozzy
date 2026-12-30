//! `RECORDS` deliveries and `RECORDS_PUB` publications: encoding from caller
//! frames, and decoding with complete validation first.

use super::{DeliveryEncoding, SOURCE_BYTES, Source, Subscription, batches, command};
use crate::data::{self, CodecError, DataLimits, OwnedRecords, Record, capacity};
use crate::layout::Reader;
use crate::{ENVELOPE_BYTES, Envelope, Frames, Opcode, Packet};
use bytes::Bytes;

/// Common identity and offset fields of one contiguous reader batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordHeader {
    /// Session-scoped subscription generation.
    pub subscription: Subscription,
    /// Owner/partition identity.
    pub source: Source,
    /// First offset; all following offsets are contiguous.
    pub first_offset: u64,
}

/// Identity and offset of one batch shared by every live reader of a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicationHeader {
    /// Confirmed group log. Receivers compare it with their subscribed source.
    pub source: Source,
    /// First offset; all following offsets are contiguous.
    pub first_offset: u64,
}

/// Encode one nonempty contiguous batch using caller-reserved frames.
pub fn encode_records(
    e: Envelope,
    v: RecordHeader,
    records: &[Record<'_>],
    Frames { metadata, payload }: Frames<&mut Vec<u8>>,
    limits: DataLimits,
) -> Result<[u8; ENVELOPE_BYTES], CodecError> {
    command(e, Opcode::Records)?;
    v.subscription.validate()?;
    v.source.validate()?;
    let (descriptors, bytes) = data::records_size(records, v.first_offset, limits)?;
    let size = data::sum(&[45, SOURCE_BYTES, descriptors])?;
    let header = e.encode_header(size, bytes, limits.envelope)?;
    capacity(metadata, size)?;
    capacity(payload, bytes)?;
    metadata.clear();
    payload.clear();
    v.subscription.encode(metadata);
    v.source.encode(metadata);
    metadata.extend_from_slice(&v.first_offset.to_be_bytes());
    crate::append::encode_payload_encoding(metadata, crate::append::PayloadEncoding::Raw, bytes)?;
    data::encode_records(records, metadata, Some(payload));
    Ok(header)
}

/// Owned records of one delivery or publication.
#[derive(Debug, Clone)]
pub struct Delivery<H> {
    /// Delivery or publication header.
    pub header: H,
    /// Encoding of the received payload frame.
    pub payload_encoding: DeliveryEncoding,
    /// Records sharing the received frames or the decompressed payload.
    pub records: OwnedRecords,
}

fn owned_records(
    mut c: Reader<'_>,
    first_offset: u64,
    frames: Frames<&Bytes>,
    limits: DataLimits,
) -> Result<(DeliveryEncoding, OwnedRecords), CodecError> {
    let (payload_encoding, payload) = if c.rest().first() == Some(&batches::TAG) {
        c.u8()?;
        let bytes = c.u32()? as usize;
        if bytes > limits.envelope.max_payload_bytes {
            return Err(CodecError::Limit);
        }
        let payload = batches::decode(frames.payload, bytes)?;
        (DeliveryEncoding::Batches, payload)
    } else {
        let (encoding, payload) =
            crate::append::decode_owned_payload(&mut c, frames.payload, limits)?;
        (DeliveryEncoding::Whole(encoding), payload)
    };
    let records = data::decode_records(c.rest(), &payload, first_offset, limits)?;
    Ok((
        payload_encoding,
        records.to_owned(frames.metadata, &payload),
    ))
}

/// Decode a raw or compressed delivery into owned records. Raw records
/// share `metadata` and `payload`, the frames `p` was decoded from. Compressed records
/// share one allocation of decompressed bytes per delivery.
pub fn decode_records(
    p: Packet<'_>,
    metadata: &Bytes,
    payload: &Bytes,
    limits: DataLimits,
) -> Result<Delivery<RecordHeader>, CodecError> {
    command(p.envelope, Opcode::Records)?;
    p.envelope
        .validate_frames(p.metadata.len(), p.payload.len(), limits.envelope)?;
    let mut c = Reader::new(p.metadata);
    let header = RecordHeader {
        subscription: Subscription::decode(&mut c)?,
        source: Source::decode(&mut c)?,
        first_offset: c.u64()?,
    };
    let (payload_encoding, records) =
        owned_records(c, header.first_offset, Frames { metadata, payload }, limits)?;
    Ok(Delivery {
        header,
        payload_encoding,
        records,
    })
}

/// Decode a raw or compressed publication into owned records, with the
/// frame ownership of [`decode_records`].
pub fn decode_publication(
    p: Packet<'_>,
    metadata: &Bytes,
    payload: &Bytes,
    limits: DataLimits,
) -> Result<Delivery<PublicationHeader>, CodecError> {
    command(p.envelope, Opcode::RecordsPub)?;
    p.envelope
        .validate_frames(p.metadata.len(), p.payload.len(), limits.envelope)?;
    let mut c = Reader::new(p.metadata);
    let header = PublicationHeader {
        source: Source::decode(&mut c)?,
        first_offset: c.u64()?,
    };
    let (payload_encoding, records) =
        owned_records(c, header.first_offset, Frames { metadata, payload }, limits)?;
    Ok(Delivery {
        header,
        payload_encoding,
        records,
    })
}

/// Live-stream topic of one group partition: the group, then the partition.
/// Brokers admit a SUBSCRIBE only for this exact topic.
pub fn publication_topic(source: Source) -> [u8; 32] {
    let mut topic = [0; 32];
    topic[..16].copy_from_slice(source.authority.group_id.as_bytes());
    topic[16..].copy_from_slice(source.partition.as_bytes());
    topic
}
