//! Several stored batches in one message, each kept in its encoding.

use super::*;
use ozzy_proto::append::PayloadEncoding::{self, Lz4, Raw, Zstd};
use ozzy_proto::data::Encoding;
use ozzy_proto::reader::{DeliveryEncoding, RecordsEncoder};

const FIRST: u64 = 40;

/// A record's ID and payload.
type Sent = (MessageId, Vec<u8>);

fn header() -> RecordHeader {
    RecordHeader {
        subscription: subscription(),
        source: source(),
        first_offset: FIRST,
    }
}

/// `count` records of `bytes` each, with the ID and fill `tag`.
fn records(tag: u8, count: usize, bytes: usize) -> Vec<Sent> {
    let record = (MessageId::from_bytes([tag; 16]), vec![tag; bytes]);
    vec![record; count]
}

/// A batch as a segment stores it: descriptors, and the packed payload.
struct Stored {
    encoding: PayloadEncoding,
    descriptors: Vec<u8>,
    decoded: usize,
    body: Bytes,
    count: usize,
}

fn stored(encoding: PayloadEncoding, records: &[Sent]) -> Stored {
    let parts: Vec<[&[u8]; 1]> = records.iter().map(|(_, body)| [body.as_slice()]).collect();
    let borrowed: Vec<_> = (records.iter().zip(&parts))
        .map(|((id, _), parts)| Record {
            message_id: *id,
            encoding: Encoding::Raw,
            parts,
        })
        .collect();
    let (descriptors, payload) = packed_records(&borrowed);
    let body = match encoding {
        Raw => payload.clone(),
        Lz4 => lz4rip::block::compress(&payload),
        Zstd => zrip::compress(&payload, 1).unwrap(),
    };
    Stored {
        encoding,
        descriptors,
        decoded: payload.len(),
        body: Bytes::from(body),
        count: records.len(),
    }
}

fn push(output: &mut RecordsEncoder<'_>, batch: &Stored) -> Result<bool, CodecError> {
    let block = PreparedBlock {
        descriptors: &batch.descriptors,
        decoded_bytes: batch.decoded,
        body: &batch.body,
        encoded: 0..batch.body.len(),
    };
    output.push_batch(batch.encoding, block, batch.count)
}

struct Buffers {
    metadata: Vec<u8>,
    payload: Vec<u8>,
}

impl Buffers {
    fn new() -> Self {
        Self {
            metadata: Vec::with_capacity(16 * 1024),
            payload: Vec::with_capacity(16 * 1024),
        }
    }

    fn encoder(&mut self, limits: DataLimits) -> RecordsEncoder<'_> {
        let envelope = Envelope {
            request_id: None,
            ..envelope(Opcode::Records, false)
        };
        let (metadata, payload) = (&mut self.metadata, &mut self.payload);
        RecordsEncoder::new(envelope, header(), metadata, payload, limits).unwrap()
    }
}

/// What a reader gets: the encoding, and every record in order.
fn received(
    header: &[u8],
    metadata: &[u8],
    payload: &[u8],
) -> Result<(DeliveryEncoding, Vec<Sent>), CodecError> {
    let limits = DataLimits::default();
    let packet = decode_packet(&[header, metadata, payload], limits.envelope).unwrap();
    let delivery = decode(packet, limits)?;
    assert_eq!(delivery.header, super::kept::header());
    let records = delivery.records.as_records();
    let records = (records.iter())
        .map(|record| (record.message_id, record.parts.flatten().copied().collect()));
    Ok((delivery.payload_encoding, records.collect()))
}

#[test]
fn stored_batches_and_raw_records_share_a_message_in_any_order() {
    #[derive(Clone, Copy, Debug)]
    enum Step {
        Kept(PayloadEncoding),
        One,
        Chunk,
        SharedRecord,
        SharedChunk,
    }
    use Step::{Chunk, Kept, One, SharedChunk, SharedRecord};
    for steps in [
        &[Kept(Lz4)][..],
        &[Kept(Lz4), Kept(Zstd), Kept(Lz4)],
        &[Kept(Zstd), One, Chunk, One, Kept(Lz4), Chunk],
        &[One, Kept(Lz4), One],
        &[Chunk, One, Kept(Zstd), Kept(Lz4)],
        &[SharedRecord, Kept(Lz4), SharedRecord, SharedChunk],
        &[SharedChunk, Kept(Zstd), One],
    ] {
        let mut buffers = Buffers::new();
        let mut output = buffers.encoder(DataLimits::default());
        output.allow_shared_payload();
        let mut sent = Vec::new();
        for (index, &step) in steps.iter().enumerate() {
            let count = if matches!(step, One | SharedRecord) {
                1
            } else {
                3
            };
            let records = records(index as u8 + 1, count, 700);
            let plain = stored(Raw, &records);
            let chunk = || {
                let parts = records
                    .iter()
                    .map(|(id, body)| (*id, std::iter::once(&body[..])));
                parts.map(|(id, parts)| (id, Encoding::Raw, parts))
            };
            match step {
                Kept(encoding) => {
                    assert_eq!(push(&mut output, &stored(encoding, &records)), Ok(true));
                }
                One => output.push_raw(records[0].0, &records[0].1).unwrap(),
                Chunk => output.extend(chunk()).unwrap(),
                SharedRecord => {
                    let range = std::iter::once(0..plain.body.len());
                    let id = records[0].0;
                    let shared = output.push_shared(id, Encoding::Raw, &plain.body, range);
                    // Only the first records of a message can share their backing.
                    assert_eq!(shared, Ok(index == 0));
                    if index != 0 {
                        output.push_raw(id, &records[0].1).unwrap();
                    }
                }
                SharedChunk => {
                    let range = 0..plain.body.len();
                    let (table, body) = (&plain.descriptors, &plain.body);
                    let shared = output.extend_shared_packed(table, body, range, count);
                    assert_eq!(shared, Ok(index == 0));
                    if index != 0 {
                        output.extend(chunk()).unwrap();
                    }
                }
            }
            sent.extend(records);
            assert_eq!(output.len(), sent.len());
            assert_eq!(output.decoded_payload_bytes(), sent.len() * 700);
        }
        let (header, shared) = output.finish_with_payload().unwrap();
        assert!(shared.is_none());
        let (encoding, got) = received(&header, &buffers.metadata, &buffers.payload).unwrap();
        assert_eq!(encoding, DeliveryEncoding::Batches, "{steps:?}");
        assert!(got == sent, "{steps:?}");
    }
}

/// The bytes a reader of another implementation has to expect.
#[test]
fn a_message_of_batches_has_a_fixed_layout() {
    let batch = stored(Lz4, &records(7, 2, 600));
    let mut buffers = Buffers::new();
    let mut output = buffers.encoder(DataLimits::default());
    let first = MessageId::from_bytes([1; 16]);
    output.push_raw(first, b"first").unwrap();
    assert_eq!(push(&mut output, &batch), Ok(true));
    output.push_raw(first, b"la").unwrap();
    output.push_raw(first, b"st").unwrap();
    output.finish().unwrap();

    let packed = batch.body.len() as u8;
    let mut payload = vec![0, 0, 0, 0, 5, 0, 0, 0, 5];
    payload.extend_from_slice(b"first");
    payload.extend_from_slice(&[1, 0, 0, 0, packed, 0, 0, 4, 176]);
    payload.extend_from_slice(&batch.body);
    payload.extend_from_slice(&[0, 0, 0, 0, 4, 0, 0, 0, 4]);
    payload.extend_from_slice(b"last");
    assert_eq!(buffers.payload, payload);
    // Codec 3, 1,209 decoded bytes, and five records behind the source and offset.
    let fields = &buffers.metadata[32 + 57 + 8..];
    assert_eq!(fields[..9], [3, 0, 0, 4, 185, 0, 0, 0, 5]);
}

#[test]
fn a_refused_batch_changes_nothing() {
    let small = stored(Lz4, &records(1, 2, 600));
    let mut limits = DataLimits::default();
    limits.envelope.max_payload_bytes = 3072;
    for raw_first in [false, true] {
        let mut buffers = Buffers::new();
        let mut output = buffers.encoder(limits);
        if raw_first {
            output.push_raw(MessageId::new(), &[9; 300]).unwrap();
        } else {
            assert_eq!(push(&mut output, &small), Ok(true));
        }
        let before = (output.remaining(), output.len(), output.payload_bytes());
        let after = |output: &RecordsEncoder<'_>| {
            (output.remaining(), output.len(), output.payload_bytes())
        };
        // More unpacked bytes than fit, a table that lies, and a raw batch.
        assert!(push(&mut output, &stored(Lz4, &records(2, 6, 600))).is_err());
        assert_eq!(after(&output), before);
        let mut lying = stored(Lz4, &records(2, 2, 600));
        lying.decoded -= 1;
        assert!(push(&mut output, &lying).is_err());
        assert_eq!(after(&output), before);
        assert!(push(&mut output, &stored(Raw, &records(2, 2, 600))).is_err());
        assert_eq!(after(&output), before);
        // Packed bytes that take more room than there is.
        let mut wide = stored(Lz4, &records(2, 2, 600));
        wide.body = Bytes::from(vec![0; 4000]);
        assert_eq!(push(&mut output, &wide), Ok(false));
        assert_eq!(after(&output), before);
        // A raw chunk that fails leaves no head behind.
        let oversized = [9; 5000];
        let chunk = (
            MessageId::new(),
            Encoding::Raw,
            std::iter::once(&oversized[..]),
        );
        assert!(output.extend(std::iter::once(chunk)).is_err());
        assert_eq!(after(&output), before);
        assert_eq!(push(&mut output, &small), Ok(true));
    }
}

/// What `remaining` promises has room, down to the last byte.
#[test]
fn a_message_of_batches_fills_up_to_its_limit() {
    let mut limits = DataLimits::default();
    limits.envelope.max_payload_bytes = 4096;
    let mut buffers = Buffers::new();
    let mut output = buffers.encoder(limits);
    let batch = stored(Lz4, &records(1, 2, 600));
    let mut kept = 0;
    while output.remaining().envelope.max_payload_bytes >= batch.decoded {
        assert_eq!(push(&mut output, &batch), Ok(true));
        kept += 1;
    }
    assert_eq!(kept, 3);
    let rest = output.remaining().envelope.max_payload_bytes;
    assert_eq!(rest, 4096 - 3 * batch.decoded);
    let (id, body) = (MessageId::new(), vec![3; rest + 1]);
    assert!(output.push_raw(id, &body).is_err());
    output.push_raw(id, &body[..rest]).unwrap();
    assert_eq!(output.remaining().envelope.max_payload_bytes, 0);
    let header = output.finish().unwrap();
    let (_, got) = received(&header, &buffers.metadata, &buffers.payload).unwrap();
    assert_eq!(got.len(), 7);
}

/// Records that do not shrink: the payload is full before its records are.
#[test]
fn heads_count_against_the_payload_limit() {
    let mut limits = DataLimits::default();
    limits.envelope.max_payload_bytes = 1024;
    let mut buffers = Buffers::new();
    let mut output = buffers.encoder(limits);
    let mut noise = stored(Lz4, &records(1, 1, 200));
    noise.body = Bytes::from([&[0xf0, 185][..], &[1; 200]].concat());
    assert_eq!(noise.body.len(), 202);
    for _ in 0..4 {
        assert_eq!(push(&mut output, &noise), Ok(true));
    }
    // 4 * (9 + 202) bytes are used, and raw records need a head.
    let rest = output.remaining().envelope.max_payload_bytes;
    assert_eq!(rest, 1024 - 4 * 211 - 9);
    assert!(
        output
            .push_raw(MessageId::new(), &vec![1; rest + 1])
            .is_err()
    );
    output.push_raw(MessageId::new(), &vec![1; rest]).unwrap();
    assert_eq!(output.payload_bytes(), 1024);
    let header = output.finish().unwrap();
    let (_, got) = received(&header, &buffers.metadata, &buffers.payload).unwrap();
    assert_eq!(got.len(), 5);
}

#[test]
fn a_whole_shared_batch_takes_no_other_beside_it() {
    let batch = stored(Lz4, &records(1, 2, 600));
    let mut buffers = Buffers::new();
    let mut output = buffers.encoder(DataLimits::default());
    output.allow_shared_payload();
    let block = PreparedBlock {
        descriptors: &batch.descriptors,
        decoded_bytes: batch.decoded,
        body: &batch.body,
        encoded: 0..batch.body.len(),
    };
    let shared = output.extend_shared_prepared(Lz4, block.clone(), batch.count);
    assert_eq!(shared, Ok(true));
    assert_eq!(push(&mut output, &batch), Ok(false));
    let mut buffers = Buffers::new();
    let mut output = buffers.encoder(DataLimits::default());
    output.allow_shared_payload();
    assert_eq!(push(&mut output, &batch), Ok(true));
    let shared = output.extend_shared_prepared(Lz4, block, batch.count);
    assert_eq!(shared, Ok(false));
}

#[test]
fn malformed_batches_are_refused() {
    let batch = stored(Lz4, &records(7, 2, 600));
    let mut buffers = Buffers::new();
    let mut output = buffers.encoder(DataLimits::default());
    assert_eq!(push(&mut output, &batch), Ok(true));
    output.push_raw(MessageId::new(), b"end").unwrap();
    output.finish().unwrap();
    let Buffers { metadata, payload } = buffers;
    let try_receive = |metadata: &[u8], payload: &[u8]| {
        let envelope = Envelope {
            request_id: None,
            ..envelope(Opcode::Records, false)
        };
        let limits = DataLimits::default().envelope;
        let header = envelope.encode_header(metadata.len(), payload.len(), limits);
        received(&header.unwrap(), metadata, payload)
    };
    assert_eq!(try_receive(&metadata, &payload).unwrap().1.len(), 3);
    for cut in 0..payload.len() {
        assert!(try_receive(&metadata, &payload[..cut]).is_err(), "{cut}");
    }
    let changed = |at: usize, byte: u8| {
        let mut payload = payload.clone();
        payload[at] = byte;
        payload
    };
    // An unknown codec, batches within batches, and lengths that lie.
    let raw_head = payload.len() - 12;
    for (at, byte) in [
        (0, 4),
        (0, 3),
        (4, payload[4] + 1),
        (4, 0),
        (8, payload[8] + 1),
        (5, 0xff),
        (raw_head + 4, 2),
        (raw_head + 8, 2),
        (raw_head + 1, 0xff),
    ] {
        assert!(
            try_receive(&metadata, &changed(at, byte)).is_err(),
            "{at} {byte}"
        );
    }
    let longer = [payload.as_slice(), &[0; 9]].concat();
    assert!(try_receive(&metadata, &longer).is_ok(), "an empty batch");
    let longer = [payload.as_slice(), &[0; 8]].concat();
    assert!(try_receive(&metadata, &longer).is_err());
    // The metadata claims another number of decoded bytes, or too many.
    let at = 32 + 57 + 8 + 1;
    for claimed in [1202_u32, 1204, u32::MAX] {
        let mut metadata = metadata.clone();
        metadata[at..at + 4].copy_from_slice(&claimed.to_be_bytes());
        assert!(try_receive(&metadata, &payload).is_err(), "{claimed}");
    }
}
