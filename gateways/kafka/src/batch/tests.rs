use super::*;
use crate::wire::tests::varlong;
use lz4rip::frame::{BlockMode, BlockSize, FrameEncoder, FrameInfo};
use std::io::Write;

/// The decoded bytes the tests allow a batch.
const LIMIT: usize = 64 * 1024;

/// A count or length as a 32-bit field.
pub(crate) fn int(count: usize) -> i32 {
    i32::try_from(count).unwrap()
}

/// A count or length as a varint.
pub(crate) fn long(count: usize) -> i64 {
    i64::try_from(count).unwrap()
}

/// One record as a producer describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Sent {
    pub(crate) timestamp_delta: i64,
    pub(crate) key: Option<Vec<u8>>,
    pub(crate) value: Option<Vec<u8>>,
    pub(crate) headers: Vec<(Vec<u8>, Option<Vec<u8>>)>,
}

impl Sent {
    pub(crate) fn value(value: &str) -> Self {
        Self {
            timestamp_delta: 0,
            key: None,
            value: Some(value.as_bytes().to_vec()),
            headers: Vec::new(),
        }
    }

    fn encode(&self, offset_delta: i64, out: &mut Vec<u8>) {
        let mut body = vec![0];
        varlong(&mut body, self.timestamp_delta);
        varlong(&mut body, offset_delta);
        let bytes = |body: &mut Vec<u8>, bytes: Option<&[u8]>| match bytes {
            None => varlong(body, i64::from(crate::wire::NULL_LENGTH)),
            Some(bytes) => {
                varlong(body, long(bytes.len()));
                body.extend_from_slice(bytes);
            }
        };
        bytes(&mut body, self.key.as_deref());
        bytes(&mut body, self.value.as_deref());
        varlong(&mut body, long(self.headers.len()));
        for (name, value) in &self.headers {
            bytes(&mut body, Some(name));
            bytes(&mut body, value.as_deref());
        }
        varlong(out, long(body.len()));
        out.extend_from_slice(&body);
    }
}

/// `bytes` as one LZ4 frame laid out as `info` says.
pub(crate) fn lz4(bytes: &[u8], info: FrameInfo) -> Vec<u8> {
    let mut frame = FrameEncoder::with_frame_info(info, Vec::new());
    frame.write_all(bytes).unwrap();
    frame.finish().unwrap()
}

/// `bytes` as gzip members, split where `cuts` say.
pub(crate) fn gzip(bytes: &[u8], cuts: &[usize]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut from = 0;
    for to in cuts.iter().copied().chain([bytes.len()]) {
        let mut member = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        member.write_all(&bytes[from..to]).unwrap();
        out.extend_from_slice(&member.finish().unwrap());
        from = to;
    }
    out
}

/// `bytes` as one raw snappy block.
pub(crate) fn snappy(bytes: &[u8]) -> Vec<u8> {
    snap::raw::Encoder::new().compress_vec(bytes).unwrap()
}

/// `bytes` in the xerial framing, in raw blocks of `block` bytes decoded,
/// as the Java client's snappy stream writes them.
pub(crate) fn xerial(bytes: &[u8], block: usize) -> Vec<u8> {
    let mut out = vec![
        0x82, b'S', b'N', b'A', b'P', b'P', b'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1,
    ];
    for chunk in bytes.chunks(block) {
        let raw = snappy(chunk);
        out.extend_from_slice(&int(raw.len()).to_be_bytes());
        out.extend_from_slice(&raw);
    }
    out
}

/// A format 2 batch of `records` as a producer writes it, compressed as
/// its attributes say. Codecs Kafka does not define are left plain.
pub(crate) fn encode(
    producer: Option<Producer>,
    attributes: i16,
    base_timestamp: i64,
    records: &[Sent],
) -> Vec<u8> {
    let producer = producer.unwrap_or(Producer {
        id: sentinel::NO_PRODUCER_ID,
        epoch: sentinel::NO_PRODUCER_EPOCH,
        sequence: sentinel::NO_SEQUENCE,
    });
    let mut checked = Vec::new();
    checked.extend_from_slice(&attributes.to_be_bytes());
    checked.extend_from_slice(&(int(records.len()) - 1).to_be_bytes());
    checked.extend_from_slice(&base_timestamp.to_be_bytes());
    checked.extend_from_slice(&base_timestamp.to_be_bytes());
    checked.extend_from_slice(&producer.id.to_be_bytes());
    checked.extend_from_slice(&producer.epoch.to_be_bytes());
    checked.extend_from_slice(&producer.sequence.to_be_bytes());
    checked.extend_from_slice(&int(records.len()).to_be_bytes());
    let mut plain = Vec::new();
    for (index, record) in records.iter().enumerate() {
        record.encode(long(index), &mut plain);
    }
    match attributes & 0x07 {
        1 => checked.extend_from_slice(&gzip(&plain, &[])),
        2 => checked.extend_from_slice(&snappy(&plain)),
        3 => checked.extend_from_slice(&lz4(&plain, FrameInfo::new())),
        4 => checked.extend_from_slice(&zrip::compress(&plain, 3).unwrap()),
        _ => checked.extend_from_slice(&plain),
    }
    let mut out = Vec::new();
    out.extend_from_slice(&0_i64.to_be_bytes());
    out.extend_from_slice(&(int(checked.len()) + 9).to_be_bytes());
    out.extend_from_slice(&(-1_i32).to_be_bytes());
    out.push(2);
    out.extend_from_slice(&crc32c(&checked).to_be_bytes());
    out.extend_from_slice(&checked);
    out
}

/// Read every batch of `bytes` and decode its records: how many each has.
pub(crate) fn counts(bytes: &[u8]) -> Result<Vec<usize>, Invalid> {
    let mut counts = Vec::new();
    for batch in batches(bytes)? {
        let mut decoded = Vec::new();
        counts.push(batch.read_all(&mut decoded, LIMIT)?.len());
    }
    Ok(counts)
}

fn sample() -> Vec<Sent> {
    vec![
        Sent {
            timestamp_delta: 0,
            key: Some(b"k".to_vec()),
            value: Some(b"first".to_vec()),
            headers: vec![
                (b"trace".to_vec(), Some(b"1".to_vec())),
                (b"trace".to_vec(), None),
            ],
        },
        Sent {
            timestamp_delta: 25,
            key: None,
            value: None,
            headers: Vec::new(),
        },
        Sent::value(""),
    ]
}

#[test]
fn the_checksum_is_crc_32c() {
    // The check value of CRC-32C and its value for no bytes.
    assert_eq!(crc32c(b"123456789"), 0xe306_9283);
    assert_eq!(crc32c(b""), 0);
    assert_eq!(crc32c(&[0; 32]), 0x8a91_36aa);
}

#[test]
fn a_batch_gives_its_records_and_its_producer() {
    let producer = Producer {
        id: 9000,
        epoch: 3,
        sequence: 41,
    };
    let cases = [(None, 0, Codec::None), (Some(producer), 0, Codec::None)];
    let compressed = [
        (None, 1, Codec::Gzip),
        (Some(producer), 2, Codec::Snappy),
        (None, 3, Codec::Lz4),
        (Some(producer), 4, Codec::Zstd),
    ];
    for (producer, attributes, codec) in cases.into_iter().chain(compressed) {
        let bytes = encode(producer, attributes, 1_700_000_000_000, &sample());
        let mut reader = Reader::new(&bytes);
        let batch = Batch::read(&mut reader).unwrap();
        assert_eq!(reader.remaining(), 0);
        assert_eq!((batch.producer, batch.codec), (producer, codec));
        assert_eq!(batch.count(), Ok(3));
        let expected = [
            Record {
                timestamp: 1_700_000_000_000,
                key: Some(b"k"),
                value: Some(b"first"),
                headers: vec![(b"trace", Some(b"1")), (b"trace", None)],
            },
            Record {
                timestamp: 1_700_000_000_025,
                key: None,
                value: None,
                headers: Vec::new(),
            },
            Record {
                timestamp: 1_700_000_000_000,
                key: None,
                value: Some(b""),
                headers: Vec::new(),
            },
        ];
        let mut decoded = Vec::new();
        assert_eq!(batch.read_all(&mut decoded, LIMIT).unwrap(), expected);
        // Plain records are read where they are.
        assert_eq!(decoded.is_empty(), codec == Codec::None);
    }
    // Two batches in one field, and none.
    let two = [encode(None, 0, 5, &sample()), encode(None, 4, 6, &sample())].concat();
    let read = batches(&two).unwrap();
    let mut decoded = Vec::new();
    let second = read[1].read_all(&mut decoded, LIMIT).unwrap();
    assert_eq!((read.len(), second[0].timestamp), (2, 6));
    assert_eq!(batches(&[]), Ok(Vec::new()));
}

#[test]
fn a_batch_the_gateway_cannot_append_says_why() {
    let attributes = |attributes| counts(&encode(None, attributes, 0, &sample()));
    // Codecs Kafka does not define.
    for codec in [5, 6, 7] {
        assert_eq!(attributes(codec), Err(Invalid::Codec), "codec {codec}");
    }
    assert_eq!(attributes(0x30), Err(Invalid::Transactional));
    assert_eq!(attributes(0x20), Err(Invalid::Transactional));
    // Log append time is the broker's business, not a reason to refuse.
    assert_eq!(attributes(0x08), Ok(vec![3]));
    let mut old = encode(None, 0, 0, &sample());
    old[16] = 1;
    assert_eq!(batches(&old), Err(Invalid::Format));
    let codes = [Invalid::Corrupt, Invalid::Format, Invalid::Codec];
    assert_eq!(
        codes.map(Invalid::code),
        [
            error::CORRUPT_MESSAGE,
            error::UNSUPPORTED_FOR_MESSAGE_FORMAT,
            error::UNSUPPORTED_COMPRESSION_TYPE
        ]
    );
    assert_eq!(Invalid::Transactional.code(), error::INVALID_TXN_STATE);
    assert_eq!(Invalid::TooLarge.code(), error::MESSAGE_TOO_LARGE);
}

#[test]
fn every_lz4_frame_layout_decodes() {
    let plain: Vec<u8> = sample().iter().cycle().take(3000).enumerate().fold(
        Vec::new(),
        |mut plain, (index, record)| {
            record.encode(long(index), &mut plain);
            plain
        },
    );
    let modes = [BlockMode::Independent, BlockMode::Linked];
    let sizes = [BlockSize::Max64KB, BlockSize::Max256KB];
    for (mode, size, checksums, sized) in modes
        .into_iter()
        .flat_map(|mode| sizes.map(|size| (mode, size)))
        .flat_map(|(mode, size)| {
            [
                (mode, size, false, None),
                (mode, size, true, Some(plain.len() as u64)),
            ]
        })
    {
        let info = FrameInfo::new()
            .block_mode(mode)
            .block_size(size)
            .block_checksums(checksums)
            .content_checksum(checksums)
            .content_size(sized);
        let frame = lz4(&plain, info);
        assert!(frame.len() < plain.len() / 2, "{mode:?} {size:?}");
        let batch = resealed(3, 3000, &frame);
        let mut decoded = Vec::new();
        let records = batch_records(&batch, &mut decoded, 1 << 20);
        assert_eq!(
            records.map(|records| records.len()),
            Ok(3000),
            "{mode:?} {size:?} {checksums}"
        );
    }
}

#[test]
fn every_gzip_and_snappy_layout_decodes() {
    let plain: Vec<u8> = sample().iter().cycle().take(3000).enumerate().fold(
        Vec::new(),
        |mut plain, (index, record)| {
            record.encode(long(index), &mut plain);
            plain
        },
    );
    let layouts = [
        ("one gzip member", 1, gzip(&plain, &[])),
        ("three gzip members", 1, gzip(&plain, &[1, plain.len() / 2])),
        ("a raw snappy block", 2, snappy(&plain)),
        ("xerial in 32 KiB blocks", 2, xerial(&plain, 32 * 1024)),
        ("xerial in 1 KiB blocks", 2, xerial(&plain, 1024)),
        ("xerial in one block", 2, xerial(&plain, plain.len())),
    ];
    for (layout, codec, sent) in layouts {
        assert!(sent.len() < plain.len() / 2, "{layout}");
        let batch = resealed(codec, 3000, &sent);
        let mut decoded = Vec::new();
        let records = batch_records(&batch, &mut decoded, 1 << 20);
        assert_eq!(records.map(|records| records.len()), Ok(3000), "{layout}");
        assert_eq!(decoded, plain, "{layout}");
    }
    // Framing damage the blocks' own checks cannot see.
    let framed = xerial(&plain, 32 * 1024);
    let header = &framed[..16];
    let negative = [header, &(-1_i32).to_be_bytes()].concat();
    let past = [header, &int(framed.len()).to_be_bytes(), &framed[20..]].concat();
    let empty = [header, &0_i32.to_be_bytes()].concat();
    for (damage, sent) in [
        ("negative", negative),
        ("past the end", past),
        ("empty", empty),
    ] {
        let batch = resealed(2, 3000, &sent);
        let mut decoded = Vec::new();
        let records = batch_records(&batch, &mut decoded, 1 << 20);
        assert_eq!(records.map(|r| r.len()), Err(Invalid::Corrupt), "{damage}");
    }
    // Plain records decode as they are, under the same limit.
    let mut decoded = Vec::new();
    assert_eq!(Codec::None.decode(b"abc", &mut decoded, 3), Ok(()));
    assert_eq!(decoded, b"abc");
    assert_eq!(
        Codec::None.decode(b"abc", &mut decoded, 2),
        Err(Invalid::TooLarge)
    );
}

#[test]
fn damaged_or_oversized_compressed_records_are_refused() {
    let plain: Vec<u8> =
        sample()
            .iter()
            .enumerate()
            .fold(Vec::new(), |mut plain, (index, record)| {
                record.encode(long(index), &mut plain);
                plain
            });
    let checked = FrameInfo::new()
        .block_checksums(true)
        .content_checksum(true);
    let frames = [
        (1, gzip(&plain, &[])),
        (2, snappy(&plain)),
        (2, xerial(&plain, 32 * 1024)),
        (3, lz4(&plain, checked)),
        (4, zrip::compress(&plain, 3).unwrap()),
    ];
    for (codec, frame) in frames {
        let decode = |frame: &[u8], limit| {
            let batch = resealed(codec, 3, frame);
            let mut decoded = Vec::new();
            batch_records(&batch, &mut decoded, limit).map(|records| records.len())
        };
        assert_eq!(decode(&frame, LIMIT), Ok(3), "codec {codec}");
        // Exactly the decoded bytes fit; one byte less does not.
        assert_eq!(decode(&frame, plain.len()), Ok(3), "codec {codec}");
        assert_eq!(
            decode(&frame, plain.len() - 1),
            Err(Invalid::TooLarge),
            "codec {codec}"
        );
        // Cut short, or any byte changed: the batch checksum is resealed,
        // so the codec's own checks must catch it.
        for length in 0..frame.len() {
            assert!(
                decode(&frame[..length], LIMIT).is_err(),
                "codec {codec}: cut at {length}"
            );
        }
        for index in 0..frame.len() {
            let mut damaged = frame.clone();
            damaged[index] ^= 0x10;
            let read = decode(&damaged, LIMIT);
            assert!(
                matches!(read, Err(Invalid::Corrupt | Invalid::TooLarge)) || read == Ok(3),
                "codec {codec}: byte {index}: {read:?}"
            );
        }
        // Garbage after the frame.
        assert_eq!(
            decode(&[&frame[..], &[1, 2, 3, 4, 5]].concat(), LIMIT),
            Err(Invalid::Corrupt),
            "codec {codec}"
        );
    }
    // A highly compressible frame stops at the limit, whatever it holds.
    let zeros = vec![0; 16 * 1024 * 1024];
    for (codec, frame) in [
        (1, gzip(&zeros, &[])),
        (2, snappy(&zeros)),
        (2, xerial(&zeros, 32 * 1024)),
        (3, lz4(&zeros, FrameInfo::new())),
        (4, zrip::compress(&zeros, 3).unwrap()),
    ] {
        let batch = resealed(codec, 1, &frame);
        let mut decoded = Vec::new();
        assert_eq!(
            batch_records(&batch, &mut decoded, LIMIT).map(|r| r.len()),
            Err(Invalid::TooLarge)
        );
        assert!(
            decoded.capacity() <= 2 * LIMIT,
            "codec {codec}: {}",
            decoded.capacity()
        );
    }
    // Plain records past the limit too.
    let batch = resealed(0, 3, &plain);
    let mut decoded = Vec::new();
    assert_eq!(
        batch_records(&batch, &mut decoded, plain.len() - 1).map(|r| r.len()),
        Err(Invalid::TooLarge)
    );
}

/// A whole batch with codec `codec` around `records`, already encoded
/// and compressed, that says it holds `count` records.
fn resealed(codec: i16, count: usize, records: &[u8]) -> Vec<u8> {
    let mut bytes = encode(None, 0, 7, &[]);
    let mut checked = bytes.split_off(21);
    checked[..2].copy_from_slice(&codec.to_be_bytes());
    checked[36..40].copy_from_slice(&int(count).to_be_bytes());
    checked.extend_from_slice(records);
    bytes[8..12].copy_from_slice(&(int(checked.len()) + 9).to_be_bytes());
    bytes[17..21].copy_from_slice(&crc32c(&checked).to_be_bytes());
    bytes.extend_from_slice(&checked);
    bytes
}

/// The records of the one batch in `bytes`.
fn batch_records<'b>(
    bytes: &'b [u8],
    decoded: &'b mut Vec<u8>,
    limit: usize,
) -> Result<Vec<Record<'b>>, Invalid> {
    let mut reader = Reader::new(bytes);
    let batch = Batch::read(&mut reader)?;
    assert_eq!(reader.remaining(), 0);
    batch.read_all(decoded, limit)
}

#[test]
fn a_damaged_batch_is_corrupt_wherever_the_damage_is() {
    let whole = encode(None, 0, 7, &sample());
    assert_eq!(counts(&whole), Ok(vec![3]));
    // Any flipped bit past the batch length: the checksum covers the body,
    // and the fields before it are checked themselves.
    for index in 12..whole.len() {
        let mut damaged = whole.clone();
        damaged[index] ^= 0x04;
        let read = counts(&damaged);
        let refused = matches!(read, Err(Invalid::Corrupt | Invalid::Format));
        // The leader epoch before the checksum means nothing to a broker.
        assert!(
            refused || (12..16).contains(&index),
            "bit at {index}: {read:?}"
        );
    }
    // Cut short anywhere.
    for length in 1..whole.len() {
        assert_eq!(counts(&whole[..length]), Err(Invalid::Corrupt), "{length}");
    }
    // A length past the field, and a negative one.
    let mut long = whole.clone();
    long[8..12].copy_from_slice(&i32::MAX.to_be_bytes());
    assert_eq!(counts(&long), Err(Invalid::Corrupt));
    long[8..12].copy_from_slice(&(-1_i32).to_be_bytes());
    assert_eq!(counts(&long), Err(Invalid::Corrupt));
}

/// A batch whose checksum is right and whose inside is not: a client
/// that lies gets no further than one that is damaged.
#[test]
fn counts_and_lengths_inside_a_batch_are_checked_against_its_bytes() {
    let resealed = |change: &dyn Fn(&mut Vec<u8>)| {
        let mut bytes = encode(None, 0, 7, &sample());
        let mut checked = bytes.split_off(21);
        change(&mut checked);
        bytes[8..12].copy_from_slice(&(int(checked.len()) + 9).to_be_bytes());
        bytes[17..21].copy_from_slice(&crc32c(&checked).to_be_bytes());
        bytes.extend_from_slice(&checked);
        counts(&bytes)
    };
    assert_eq!(resealed(&|_| {}), Ok(vec![3]));
    // Two billion records, a negative count, one record too many and too few.
    for count in [i32::MAX, -1, 4, 2] {
        let read = resealed(&|checked| checked[36..40].copy_from_slice(&count.to_be_bytes()));
        assert_eq!(read, Err(Invalid::Corrupt), "count {count}");
    }
    // The first record claims more bytes than the batch has.
    let read = resealed(&|checked| checked[40] = 0x7e);
    assert_eq!(read, Err(Invalid::Corrupt));
    // Bytes after the last record.
    let read = resealed(&|checked| checked.push(0));
    assert_eq!(read, Err(Invalid::Corrupt));
    // A header count the record cannot hold.
    let lying = Sent {
        headers: vec![(b"h".to_vec(), None)],
        ..Sent::value("v")
    };
    let mut bytes = encode(None, 0, 7, &[lying]);
    let mut checked = bytes.split_off(21);
    let count = checked.len() - 4;
    assert_eq!(checked[count], 2, "one header, zigzag");
    checked[count] = 0x7e;
    bytes[17..21].copy_from_slice(&crc32c(&checked).to_be_bytes());
    bytes.extend_from_slice(&checked);
    assert_eq!(counts(&bytes), Err(Invalid::Corrupt));
}

/// A batch written out by hand from Kafka's protocol guide: one record
/// with key "k" and value "v", no headers.
#[test]
fn the_layout_matches_kafka_byte_for_byte() {
    #[rustfmt::skip]
    let checked = [
        0x00, 0x00,                                     // attributes
        0x00, 0x00, 0x00, 0x00,                         // last offset delta
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xe8, // base timestamp 1000
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x03, 0xe8, // max timestamp
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // no producer ID
        0xff, 0xff,                                     // no producer epoch
        0xff, 0xff, 0xff, 0xff,                         // no sequence
        0x00, 0x00, 0x00, 0x01,                         // one record
        0x10,                                           // record length 8
        0x00, 0x0a, 0x00,                               // attributes, +5 ms, offset +0
        0x02, b'k', 0x02, b'v', 0x00,                   // key, value, no headers
    ];
    let mut bytes = vec![
        0, 0, 0, 0, 0, 0, 0, 0, // base offset
        0, 0, 0, 58, // batch length
        0xff, 0xff, 0xff, 0xff, // partition leader epoch, unset by producers
        2,    // magic
    ];
    bytes.extend_from_slice(&crc32c(&checked).to_be_bytes());
    bytes.extend_from_slice(&checked);
    let read = batches(&bytes).unwrap();
    let expected = Record {
        timestamp: 1005,
        key: Some(b"k"),
        value: Some(b"v"),
        headers: Vec::new(),
    };
    assert_eq!(
        read[0].read_all(&mut Vec::new(), LIMIT).unwrap(),
        [expected]
    );
    assert_eq!(read[0].producer, None);
    // And the test's own encoder writes the same bytes.
    let sent = Sent {
        timestamp_delta: 5,
        key: Some(b"k".to_vec()),
        ..Sent::value("v")
    };
    assert_eq!(encode(None, 0, 1000, &[sent]), bytes);
}

/// `sent` as a record at `timestamp`.
pub(crate) fn record_of(sent: &Sent, timestamp: i64) -> Record<'_> {
    Record {
        timestamp,
        key: sent.key.as_deref(),
        value: sent.value.as_deref(),
        headers: (sent.headers.iter())
            .map(|(name, value)| (&name[..], value.as_deref()))
            .collect(),
    }
}

#[test]
fn a_built_batch_is_what_a_producer_would_send() {
    let mut builder = Builder::default();
    let out = builder.finish();
    assert_eq!(
        (builder.len(), out.len()),
        (0, 0),
        "an empty batch is nothing"
    );
    // With one time for every record, the producer's layout exactly.
    let flat: Vec<Sent> = (sample().into_iter())
        .map(|sent| Sent {
            timestamp_delta: 0,
            ..sent
        })
        .collect();
    for (index, sent) in flat.iter().enumerate() {
        let record = record_of(sent, 1000);
        let before = builder.len().max(OVERHEAD);
        builder.push(10 + long(index), &record);
        assert!(builder.len() - before <= Builder::bound(&record));
    }
    let length = builder.len();
    let out = builder.finish();
    let mut expected = encode(None, 0, 1000, &flat);
    expected[..8].copy_from_slice(&10_i64.to_be_bytes());
    assert_eq!(out, expected);
    assert_eq!((out.len(), builder.len()), (length, 0));
    // Times out of order read back as each record had them, and the batch
    // names the newest.
    let mut builder = Builder::default();
    let times = [1000, 990, 1025];
    let records = sample();
    for (index, (sent, time)) in records.iter().zip(times).enumerate() {
        builder.push(long(index), &record_of(sent, time));
    }
    let out = builder.finish();
    let read = batches(&out).unwrap();
    let mut decoded = Vec::new();
    let got = read[0].read_all(&mut decoded, LIMIT).unwrap();
    let expected: Vec<_> = (records.iter().zip(times))
        .map(|(sent, time)| record_of(sent, time))
        .collect();
    assert_eq!(got, expected);
    assert_eq!(out[35..43], 1025_i64.to_be_bytes(), "max timestamp");
    assert_eq!(out[23..27], 2_i32.to_be_bytes(), "last offset delta");
}
