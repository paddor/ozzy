use super::*;
use crate::wire::tests::varlong;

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
            None => varlong(body, -1),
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

/// A format 2 batch of `records` as a producer writes it.
pub(crate) fn encode(
    producer: Option<Producer>,
    attributes: i16,
    base_timestamp: i64,
    records: &[Sent],
) -> Vec<u8> {
    let producer = producer.unwrap_or(Producer {
        id: -1,
        epoch: -1,
        sequence: -1,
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
    for (index, record) in records.iter().enumerate() {
        record.encode(long(index), &mut checked);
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
    for producer in [None, Some(producer)] {
        let bytes = encode(producer, 0, 1_700_000_000_000, &sample());
        let mut reader = Reader::new(&bytes);
        let batch = Batch::read(&mut reader).unwrap();
        assert_eq!(reader.remaining(), 0);
        assert_eq!(batch.producer, producer);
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
        assert_eq!(batch.records, expected);
    }
    // Two batches in one field, and none.
    let two = [encode(None, 0, 5, &sample()), encode(None, 0, 6, &sample())].concat();
    let read = batches(&two).unwrap();
    assert_eq!((read.len(), read[1].records[0].timestamp), (2, 6));
    assert_eq!(batches(&[]), Ok(Vec::new()));
}

#[test]
fn a_batch_the_gateway_cannot_append_says_why() {
    let attributes = |attributes| {
        let bytes = encode(None, attributes, 0, &sample());
        batches(&bytes).map(|read| read.len())
    };
    for codec in 1..=4 {
        assert_eq!(attributes(codec), Err(Invalid::Compressed));
    }
    assert_eq!(attributes(0x10), Err(Invalid::Transactional));
    assert_eq!(attributes(0x20), Err(Invalid::Transactional));
    // Log append time is the broker's business, not a reason to refuse.
    assert_eq!(attributes(0x08), Ok(1));
    let mut old = encode(None, 0, 0, &sample());
    old[16] = 1;
    assert_eq!(batches(&old), Err(Invalid::Format));
    let codes = [Invalid::Corrupt, Invalid::Format, Invalid::Compressed];
    assert_eq!(codes.map(Invalid::code), [2, 43, 76]);
    assert_eq!(Invalid::Transactional.code(), 48);
}

#[test]
fn a_damaged_batch_is_corrupt_wherever_the_damage_is() {
    let whole = encode(None, 0, 7, &sample());
    assert!(batches(&whole).is_ok());
    // Any flipped bit past the batch length: the checksum covers the body,
    // and the fields before it are checked themselves.
    for index in 12..whole.len() {
        let mut damaged = whole.clone();
        damaged[index] ^= 0x04;
        let read = batches(&damaged);
        let refused = matches!(read, Err(Invalid::Corrupt | Invalid::Format));
        // The leader epoch before the checksum means nothing to a broker.
        assert!(
            refused || (12..16).contains(&index),
            "bit at {index}: {read:?}"
        );
    }
    // Cut short anywhere.
    for length in 1..whole.len() {
        assert_eq!(batches(&whole[..length]), Err(Invalid::Corrupt), "{length}");
    }
    // A length past the field, and a negative one.
    let mut long = whole.clone();
    long[8..12].copy_from_slice(&i32::MAX.to_be_bytes());
    assert_eq!(batches(&long), Err(Invalid::Corrupt));
    long[8..12].copy_from_slice(&(-1_i32).to_be_bytes());
    assert_eq!(batches(&long), Err(Invalid::Corrupt));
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
        batches(&bytes).map(|read| read.len())
    };
    assert!(resealed(&|_| {}).is_ok());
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
    assert_eq!(batches(&bytes), Err(Invalid::Corrupt));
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
    assert_eq!(read[0].records, [expected]);
    assert_eq!(read[0].producer, None);
    // And the test's own encoder writes the same bytes.
    let sent = Sent {
        timestamp_delta: 5,
        key: Some(b"k".to_vec()),
        ..Sent::value("v")
    };
    assert_eq!(encode(None, 0, 1000, &[sent]), bytes);
}
