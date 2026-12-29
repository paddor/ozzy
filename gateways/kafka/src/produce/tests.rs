use super::*;
use crate::api::error;

/// One topic of a request: its name and each partition's record bytes.
pub(crate) type Asked<'a> = (&'a str, Vec<(i32, Option<&'a [u8]>)>);

/// The body of a Produce request.
pub(crate) fn body(
    writer: &mut Writer<'_>,
    version: i16,
    (transaction, acks, timeout_ms): (Option<&str>, i16, i32),
    topics: &[Asked<'_>],
) {
    let flexible = version >= 9;
    writer.nullable_string(transaction, flexible);
    writer.i16(acks);
    writer.i32(timeout_ms);
    writer.count(Some(topics.len()), flexible);
    for (name, partitions) in topics {
        writer.string(name, flexible);
        writer.count(Some(partitions.len()), flexible);
        for (index, records) in partitions {
            writer.i32(*index);
            writer.count(records.map(<[u8]>::len), flexible);
            writer.raw(records.unwrap_or_default());
            writer.tags(flexible);
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

/// A Produce answer body as a client reads it.
pub(crate) fn answer(reader: &mut Reader<'_>, version: i16) -> Vec<(String, Vec<Appended>)> {
    let flexible = version >= 9;
    let tags = |reader: &mut Reader<'_>| {
        reader.tags(flexible).unwrap();
    };
    let mut topics = Vec::new();
    for _ in 0..reader.count(flexible, 1).unwrap().unwrap() {
        let name = reader.string(flexible).unwrap().to_owned();
        let mut partitions = Vec::new();
        for _ in 0..reader.count(flexible, 1).unwrap().unwrap() {
            let (index, error) = (reader.i32().unwrap(), reader.i16().unwrap());
            let base_offset = reader.i64().unwrap();
            assert_eq!(
                reader.i64(),
                Ok(sentinel::NO_TIMESTAMP),
                "no log append time"
            );
            if version >= 5 {
                assert_eq!(reader.i64(), Ok(sentinel::NO_OFFSET), "no log start offset");
            }
            if version >= 8 {
                assert_eq!(reader.count(flexible, 1), Ok(Some(0)));
                assert_eq!(reader.nullable_string(flexible), Ok(None));
            }
            tags(reader);
            partitions.push(Appended {
                index,
                error,
                base_offset,
            });
        }
        tags(reader);
        topics.push((name, partitions));
    }
    assert_eq!(reader.i32(), Ok(0), "no throttling");
    tags(reader);
    assert_eq!(reader.remaining(), 0);
    topics
}

/// The body of an `InitProducerId` request.
pub(crate) fn init_body(writer: &mut Writer<'_>, version: i16, transaction: Option<&str>) {
    let flexible = version >= 2;
    writer.nullable_string(transaction, flexible);
    writer.i32(60_000);
    if version >= 3 {
        writer.i64(sentinel::NO_PRODUCER_ID);
        writer.i16(sentinel::NO_PRODUCER_EPOCH);
    }
    writer.tags(flexible);
}

/// The error, producer ID, and epoch of an `InitProducerId` answer body.
pub(crate) fn init_answer(reader: &mut Reader<'_>, version: i16) -> (i16, i64, i16) {
    assert_eq!(reader.i32(), Ok(0), "no throttling");
    let read = (
        reader.i16().unwrap(),
        reader.i64().unwrap(),
        reader.i16().unwrap(),
    );
    reader.tags(version >= 2).unwrap();
    assert_eq!(reader.remaining(), 0);
    read
}

fn written(version: i16, topics: &[Asked<'_>]) -> Vec<u8> {
    let mut out = Vec::new();
    body(
        &mut Writer::new(&mut out),
        version,
        (None, sentinel::ACKS_ALL, 1500),
        topics,
    );
    out
}

#[test]
fn a_request_gives_each_partitions_batches_in_every_version() {
    let topics = [
        ("orders", vec![(0, Some(&b"batch"[..])), (3, None)]),
        ("payments", vec![(1, Some(&b""[..]))]),
    ];
    for version in 3..=9 {
        let bytes = written(version, &topics);
        let mut reader = Reader::new(&bytes);
        let request = Request::read(&mut reader, version, 3).unwrap();
        assert_eq!(reader.remaining(), 0);
        assert_eq!(
            (request.acks, request.timeout_ms),
            (sentinel::ACKS_ALL, 1500)
        );
        assert!(!request.transactional);
        let read: Vec<_> = (request.topics.iter())
            .map(|(name, partitions)| {
                let partitions = partitions.iter().map(|p| (p.index, p.records));
                (*name, partitions.collect::<Vec<_>>())
            })
            .collect();
        assert_eq!(read, topics);
        // A transactional producer says so.
        let mut out = Vec::new();
        body(&mut Writer::new(&mut out), version, (Some("tx"), 1, 0), &[]);
        let request = Request::read(&mut Reader::new(&out), version, 3).unwrap();
        assert!(request.transactional);
    }
}

#[test]
fn a_request_is_bounded_by_its_bytes_and_the_partition_limit() {
    let topics = [
        ("orders", vec![(0, Some(&b"batch"[..])), (3, None)]),
        ("payments", vec![(1, Some(&b""[..]))]),
    ];
    for version in 3..=9 {
        let bytes = written(version, &topics);
        // One partition more than the limit, across topics.
        let over = Request::read(&mut Reader::new(&bytes), version, 2);
        assert_eq!(over, Err(Malformed));
        for length in 0..bytes.len() {
            let cut = Request::read(&mut Reader::new(&bytes[..length]), version, 3);
            assert_eq!(cut, Err(Malformed), "version {version} cut at {length}");
        }
    }
    // Batches longer than the request.
    let mut long = written(3, &[("orders", vec![(0, Some(&b"batch"[..]))])]);
    let length = long.len() - 5 - 4;
    long[length..length + 4].copy_from_slice(&i32::MAX.to_be_bytes());
    assert_eq!(Request::read(&mut Reader::new(&long), 3, 8), Err(Malformed));
}

#[test]
fn answers_read_back_in_every_version() {
    let appended = |index, error, base_offset| Appended {
        index,
        error,
        base_offset,
    };
    let topics = [
        (
            "orders",
            vec![
                appended(0, error::NONE, 41),
                appended(3, error::CORRUPT_MESSAGE, sentinel::NO_OFFSET),
            ],
        ),
        ("payments", vec![]),
    ];
    for version in 3..=9 {
        let mut out = Vec::new();
        write(&mut Writer::new(&mut out), version, &topics);
        let read = answer(&mut Reader::new(&out), version);
        let expected: Vec<_> = (topics.iter())
            .map(|(name, partitions)| ((*name).to_owned(), partitions.clone()))
            .collect();
        assert_eq!(read, expected);
    }
    for version in 0..=4 {
        for transaction in [None, Some("tx")] {
            let mut out = Vec::new();
            init_body(&mut Writer::new(&mut out), version, transaction);
            let mut reader = Reader::new(&out);
            assert_eq!(read_init(&mut reader, version), Ok(transaction.is_some()));
            assert_eq!(reader.remaining(), 0);
            for length in 0..out.len() {
                let cut = read_init(&mut Reader::new(&out[..length]), version);
                assert_eq!(cut, Err(Malformed));
            }
        }
        let mut out = Vec::new();
        write_init(&mut Writer::new(&mut out), version, error::NONE, 77);
        assert_eq!(
            init_answer(&mut Reader::new(&out), version),
            (error::NONE, 77, 0)
        );
        let mut out = Vec::new();
        write_init(
            &mut Writer::new(&mut out),
            version,
            error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
            sentinel::NO_PRODUCER_ID,
        );
        assert_eq!(
            init_answer(&mut Reader::new(&out), version),
            (
                error::TRANSACTIONAL_ID_AUTHORIZATION_FAILED,
                sentinel::NO_PRODUCER_ID,
                sentinel::NO_PRODUCER_EPOCH
            )
        );
    }
}

/// Bytes written out by hand from Kafka's protocol guide.
#[test]
fn the_layouts_match_kafka_byte_for_byte() {
    #[rustfmt::skip]
    let version_3 = [
        0xff, 0xff,                         // no transactional ID
        0xff, 0xff,                         // acks -1
        0x00, 0x00, 0x75, 0x30,             // timeout 30 s
        0x00, 0x00, 0x00, 0x01,             // one topic
        0x00, 0x01, b't',                   // name
        0x00, 0x00, 0x00, 0x01,             // one partition
        0x00, 0x00, 0x00, 0x02,             // partition 2
        0x00, 0x00, 0x00, 0x03, 1, 2, 3,    // three bytes of batches
    ];
    #[rustfmt::skip]
    let version_9 = [
        0x00,                               // no transactional ID
        0xff, 0xff,                         // acks -1
        0x00, 0x00, 0x75, 0x30,             // timeout 30 s
        0x02,                               // one topic
        0x02, b't',                         // name
        0x02,                               // one partition
        0x00, 0x00, 0x00, 0x02,             // partition 2
        0x04, 1, 2, 3, 0x00,                // three bytes of batches, tags
        0x00, 0x00,                         // topic tags, request tags
    ];
    for (version, bytes) in [(3, &version_3[..]), (9, &version_9[..])] {
        let mut reader = Reader::new(bytes);
        let request = Request::read(&mut reader, version, 8).unwrap();
        assert_eq!(reader.remaining(), 0);
        assert_eq!(
            (request.acks, request.timeout_ms),
            (sentinel::ACKS_ALL, 30_000)
        );
        let [(name, partitions)] = &request.topics[..] else {
            panic!("one topic expected");
        };
        let partition = Partition {
            index: 2,
            records: Some(&[1, 2, 3]),
        };
        assert_eq!((*name, &partitions[..]), ("t", &[partition][..]));
    }

    let appended = Appended {
        index: 2,
        error: error::NONE,
        base_offset: 5,
    };
    let written = |version| {
        let mut out = Vec::new();
        write(
            &mut Writer::new(&mut out),
            version,
            &[("t", vec![appended])],
        );
        out
    };
    #[rustfmt::skip]
    let answer_3 = [
        0x00, 0x00, 0x00, 0x01, 0x00, 0x01, b't',       // one topic
        0x00, 0x00, 0x00, 0x01,                         // one partition
        0x00, 0x00, 0x00, 0x02, 0x00, 0x00,             // partition 2, no error
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, // base offset 5
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // log append time
        0x00, 0x00, 0x00, 0x00,                         // throttle time
    ];
    assert_eq!(written(3), answer_3);
    #[rustfmt::skip]
    let answer_9 = [
        0x02, 0x02, b't',                               // one topic
        0x02,                                           // one partition
        0x00, 0x00, 0x00, 0x02, 0x00, 0x00,             // partition 2, no error
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, // base offset 5
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // log append time
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // log start offset
        0x01, 0x00, 0x00,                               // no record errors, no message, tags
        0x00,                                           // topic tags
        0x00, 0x00, 0x00, 0x00, 0x00,                   // throttle time, tags
    ];
    assert_eq!(written(9), answer_9);

    // InitProducerId 4: no transaction, 60 s, no current ID or epoch.
    #[rustfmt::skip]
    let init = [
        0x00, 0x00, 0x00, 0xea, 0x60,
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00,
    ];
    assert_eq!(read_init(&mut Reader::new(&init), 4), Ok(false));
    let mut out = Vec::new();
    write_init(&mut Writer::new(&mut out), 4, error::NONE, 258);
    #[rustfmt::skip]
    let init_answer = [
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00,             // throttle time, no error
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, // producer ID 258
        0x00, 0x00, 0x00,                               // epoch 0, tags
    ];
    assert_eq!(out, init_answer);
}
