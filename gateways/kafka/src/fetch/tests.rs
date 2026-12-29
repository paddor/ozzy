use super::*;
use crate::api::error;

/// One topic of a Fetch request: its name, and each partition's number,
/// offset, and size.
pub(crate) type Fetching<'a> = (&'a str, Vec<(i32, i64, i32)>);

/// One tagged field, as a newer client may send it.
fn tagged(writer: &mut Writer<'_>, flexible: bool) {
    if flexible {
        writer.uvarint(1);
        writer.uvarint(0);
        writer.uvarint(3);
        writer.raw(b"tag");
    }
}

/// The body of a Fetch request, with every field a client of `version`
/// sends.
pub(crate) fn body(
    writer: &mut Writer<'_>,
    version: i16,
    (max_wait_ms, min_bytes, max_bytes): (i32, i32, i32),
    topics: &[Fetching<'_>],
) {
    let flexible = version >= 12;
    writer.i32(sentinel::CONSUMER_REPLICA_ID);
    writer.i32(max_wait_ms);
    writer.i32(min_bytes);
    writer.i32(max_bytes);
    writer.i8(1);
    if version >= 7 {
        writer.i32(0);
        writer.i32(sentinel::NO_SESSION_EPOCH);
    }
    writer.count(Some(topics.len()), flexible);
    for (name, partitions) in topics {
        writer.string(name, flexible);
        writer.count(Some(partitions.len()), flexible);
        for &(index, offset, max_bytes) in partitions {
            writer.i32(index);
            if version >= 9 {
                writer.i32(7);
            }
            writer.i64(offset);
            if version >= 12 {
                writer.i32(3);
            }
            if version >= 5 {
                writer.i64(0);
            }
            writer.i32(max_bytes);
            writer.tags(flexible);
        }
        writer.tags(flexible);
    }
    if version >= 7 {
        writer.count(Some(1), flexible);
        writer.string("forgotten", flexible);
        writer.i32s(&[4, 5], flexible);
        writer.tags(flexible);
    }
    if version >= 11 {
        writer.string("rack-1", flexible);
    }
    tagged(writer, flexible);
}

/// A Fetch answer body as a client reads it.
pub(crate) fn answer(reader: &mut Reader<'_>, version: i16) -> Vec<(String, Vec<Fetched>)> {
    let flexible = version >= 12;
    let tags = |reader: &mut Reader<'_>| {
        reader.tags(flexible).unwrap();
    };
    assert_eq!(reader.i32(), Ok(0), "no throttling");
    if version >= 7 {
        assert_eq!(reader.i16(), Ok(error::NONE));
        assert_eq!(reader.i32(), Ok(0), "no fetch session");
    }
    let mut topics = Vec::new();
    for _ in 0..reader.count(flexible, 1).unwrap().unwrap() {
        let name = reader.string(flexible).unwrap().to_owned();
        let mut partitions = Vec::new();
        for _ in 0..reader.count(flexible, 1).unwrap().unwrap() {
            let (index, error) = (reader.i32().unwrap(), reader.i16().unwrap());
            let high_watermark = reader.i64().unwrap();
            assert_eq!(reader.i64(), Ok(high_watermark), "last stable offset");
            if version >= 5 {
                assert_eq!(reader.i64(), Ok(sentinel::NO_OFFSET), "no log start offset");
            }
            assert_eq!(
                reader.count(flexible, 1),
                Ok(None),
                "no aborted transactions"
            );
            if version >= 11 {
                assert_eq!(
                    reader.i32(),
                    Ok(sentinel::NO_NODE),
                    "no preferred read replica"
                );
            }
            let records = reader.nullable_bytes(flexible).unwrap().unwrap().to_vec();
            tags(reader);
            partitions.push(Fetched {
                index,
                error,
                high_watermark,
                records,
            });
        }
        tags(reader);
        topics.push((name, partitions));
    }
    tags(reader);
    assert_eq!(reader.remaining(), 0);
    topics
}

/// The body of a `ListOffsets` request: each topic's partitions with the
/// time asked for.
pub(crate) fn list_body(writer: &mut Writer<'_>, version: i16, topics: &[(&str, Vec<Timed>)]) {
    let flexible = version >= 6;
    writer.i32(sentinel::CONSUMER_REPLICA_ID);
    if version >= 2 {
        writer.i8(0);
    }
    writer.count(Some(topics.len()), flexible);
    for (name, partitions) in topics {
        writer.string(name, flexible);
        writer.count(Some(partitions.len()), flexible);
        for &(index, timestamp) in partitions {
            writer.i32(index);
            if version >= 4 {
                writer.i32(sentinel::NO_EPOCH);
            }
            writer.i64(timestamp);
            writer.tags(flexible);
        }
        writer.tags(flexible);
    }
    tagged(writer, flexible);
}

/// A partition of a `ListOffsets` request: its number and the time asked
/// for.
pub(crate) type Timed = (i32, i64);

/// A `ListOffsets` answer body as a client reads it.
pub(crate) fn list_answer(reader: &mut Reader<'_>, version: i16) -> Vec<(String, Vec<Listed>)> {
    let flexible = version >= 6;
    if version >= 2 {
        assert_eq!(reader.i32(), Ok(0), "no throttling");
    }
    let mut topics = Vec::new();
    for _ in 0..reader.count(flexible, 1).unwrap().unwrap() {
        let name = reader.string(flexible).unwrap().to_owned();
        let mut partitions = Vec::new();
        for _ in 0..reader.count(flexible, 1).unwrap().unwrap() {
            let (index, error) = (reader.i32().unwrap(), reader.i16().unwrap());
            let (timestamp, offset) = (reader.i64().unwrap(), reader.i64().unwrap());
            let leader_epoch = if version >= 4 {
                reader.i32().unwrap()
            } else {
                sentinel::NO_EPOCH
            };
            reader.tags(flexible).unwrap();
            partitions.push(Listed {
                index,
                error,
                timestamp,
                offset,
                leader_epoch,
            });
        }
        reader.tags(flexible).unwrap();
        topics.push((name, partitions));
    }
    reader.tags(flexible).unwrap();
    assert_eq!(reader.remaining(), 0);
    topics
}

fn bytes(write: impl FnOnce(&mut Writer<'_>)) -> Vec<u8> {
    let mut out = Vec::new();
    write(&mut Writer::new(&mut out));
    out
}

#[test]
fn fetch_requests_are_read_in_every_version() {
    let topics: [Fetching<'_>; 2] = [
        ("orders", vec![(0, 5, 1024), (3, 0, 64)]),
        ("events", vec![(1, 1 << 40, 0)]),
    ];
    for version in 4..=12 {
        let request = bytes(|writer| body(writer, version, (500, 1, 1 << 20), &topics));
        let mut reader = Reader::new(&request);
        let read = Request::read(&mut reader, version, 3).unwrap();
        assert_eq!(reader.remaining(), 0, "version {version}");
        assert_eq!(
            (read.max_wait_ms, read.min_bytes, read.max_bytes),
            (500, 1, 1 << 20)
        );
        let epoch = if version >= 9 { 7 } else { sentinel::NO_EPOCH };
        let expected: Vec<(&str, Vec<Partition>)> = (topics.iter())
            .map(|(name, partitions)| {
                let partitions = partitions
                    .iter()
                    .map(|&(index, offset, max_bytes)| Partition {
                        index,
                        leader_epoch: epoch,
                        offset,
                        max_bytes,
                    })
                    .collect();
                (*name, partitions)
            })
            .collect();
        assert_eq!(read.topics, expected, "version {version}");
    }
}

#[test]
fn cut_or_crowded_requests_are_malformed() {
    let topics: [Fetching<'_>; 1] = [("orders", vec![(0, 5, 1024), (1, 6, 1024)])];
    for version in [4, 7, 11, 12] {
        let request = bytes(|writer| body(writer, version, (500, 1, 1 << 20), &topics));
        for cut in 0..request.len() {
            let read = Request::read(&mut Reader::new(&request[..cut]), version, 2);
            assert!(read.is_err(), "version {version} cut at {cut}");
        }
        let crowded = Request::read(&mut Reader::new(&request), version, 1);
        assert_eq!(crowded, Err(Malformed), "version {version}");
        let asked = list_body_bytes(
            version.min(6),
            &[(
                "orders",
                vec![
                    (0, sentinel::LATEST_TIMESTAMP),
                    (1, sentinel::EARLIEST_TIMESTAMP),
                ],
            )],
        );
        for cut in 0..asked.len() {
            let read = read_list(&mut Reader::new(&asked[..cut]), version.min(6), 2);
            assert!(read.is_err(), "list version {version} cut at {cut}");
        }
        let crowded = read_list(&mut Reader::new(&asked), version.min(6), 1);
        assert_eq!(crowded, Err(Malformed));
    }
}

#[test]
fn fetch_answers_are_written_in_every_version() {
    let partition = |index, error, high_watermark, records: &[u8]| Fetched {
        index,
        error,
        high_watermark,
        records: records.to_vec(),
    };
    let topics = [
        (
            "orders",
            vec![
                partition(0, error::NONE, 12, b"batch bytes"),
                partition(2, error::OFFSET_OUT_OF_RANGE, 4, b""),
            ],
        ),
        (
            "events",
            vec![partition(
                1,
                error::UNKNOWN_TOPIC_OR_PARTITION,
                sentinel::NO_OFFSET,
                b"",
            )],
        ),
    ];
    for version in 4..=12 {
        let written = bytes(|writer| write(writer, version, &topics));
        let read = answer(&mut Reader::new(&written), version);
        let expected: Vec<_> = (topics.iter())
            .map(|(name, partitions)| ((*name).to_owned(), partitions.clone()))
            .collect();
        assert_eq!(read, expected, "version {version}");
    }
}

fn list_body_bytes(version: i16, topics: &[(&str, Vec<Timed>)]) -> Vec<u8> {
    bytes(|writer| list_body(writer, version, topics))
}

#[test]
fn list_offsets_are_read_and_answered_in_every_version() {
    let asked = [
        (
            "orders",
            vec![
                (0, sentinel::EARLIEST_TIMESTAMP),
                (1, sentinel::LATEST_TIMESTAMP),
            ],
        ),
        ("events", vec![(3, 1_700_000_000_000)]),
    ];
    for version in 1..=6 {
        let request = list_body_bytes(version, &asked);
        let mut reader = Reader::new(&request);
        let read = read_list(&mut reader, version, 3).unwrap();
        assert_eq!(reader.remaining(), 0, "version {version}");
        let expected: Vec<(&str, Vec<Asked>)> = (asked.iter())
            .map(|(name, partitions)| {
                let partitions = partitions
                    .iter()
                    .map(|&(index, timestamp)| Asked { index, timestamp })
                    .collect();
                (*name, partitions)
            })
            .collect();
        assert_eq!(read, expected, "version {version}");
        let listed = |index, error, offset| Listed {
            index,
            error,
            timestamp: sentinel::NO_TIMESTAMP,
            offset,
            leader_epoch: if version >= 4 { 2 } else { sentinel::NO_EPOCH },
        };
        let topics = [
            (
                "orders",
                vec![listed(0, error::NONE, 3), listed(1, error::NONE, 9)],
            ),
            (
                "events",
                vec![listed(
                    3,
                    error::UNKNOWN_TOPIC_OR_PARTITION,
                    sentinel::NO_OFFSET,
                )],
            ),
        ];
        let written = bytes(|writer| write_list(writer, version, &topics));
        let read = list_answer(&mut Reader::new(&written), version);
        let expected: Vec<_> = (topics.iter())
            .map(|(name, partitions)| ((*name).to_owned(), partitions.clone()))
            .collect();
        assert_eq!(read, expected, "version {version}");
    }
}
