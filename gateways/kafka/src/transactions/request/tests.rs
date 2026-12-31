use super::*;

/// The body of an `InitProducerId` request.
pub(crate) fn init_body(
    writer: &mut Writer<'_>,
    version: i16,
    transaction: Option<&str>,
    by: Option<By>,
) {
    let flexible = version >= 2;
    writer.nullable_string(transaction, flexible);
    writer.i32(60_000);
    if version >= 3 {
        writer.i64(by.map_or(sentinel::NO_PRODUCER_ID, |by| by.producer));
        writer.i16(by.map_or(sentinel::NO_PRODUCER_EPOCH, |by| by.epoch));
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

/// The body of an `AddPartitionsToTxn` request.
pub(crate) fn partitions_body(
    writer: &mut Writer<'_>,
    version: i16,
    (id, by): (&str, By),
    topics: &[(&str, Vec<i32>)],
) {
    let flexible = version >= 3;
    writer.string(id, flexible);
    writer.i64(by.producer);
    writer.i16(by.epoch);
    writer.count(Some(topics.len()), flexible);
    for (name, partitions) in topics {
        writer.string(name, flexible);
        writer.i32s(partitions, flexible);
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

/// The body of an `AddOffsetsToTxn` request.
pub(crate) fn offsets_body(
    writer: &mut Writer<'_>,
    version: i16,
    (id, by): (&str, By),
    group: &str,
) {
    let flexible = version >= 3;
    writer.string(id, flexible);
    writer.i64(by.producer);
    writer.i16(by.epoch);
    writer.string(group, flexible);
    writer.tags(flexible);
}

/// The body of an `EndTxn` request.
pub(crate) fn end_body(writer: &mut Writer<'_>, version: i16, (id, by): (&str, By), commit: bool) {
    let flexible = version >= 3;
    writer.string(id, flexible);
    writer.i64(by.producer);
    writer.i16(by.epoch);
    writer.bool(commit);
    writer.tags(flexible);
}

/// The codes in an answer of version 3 that has one for each partition.
pub(crate) fn reads_codes(answer: &[u8]) -> Vec<i16> {
    let mut reader = Reader::new(answer);
    assert_eq!(reader.i32(), Ok(0), "no throttling");
    let mut codes = Vec::new();
    for _ in 0..reader.count(true, 1).unwrap().unwrap() {
        reader.string(true).unwrap();
        for _ in 0..reader.count(true, 1).unwrap().unwrap() {
            reader.i32().unwrap();
            codes.push(reader.i16().unwrap());
            reader.tags(true).unwrap();
        }
        reader.tags(true).unwrap();
    }
    reader.tags(true).unwrap();
    assert_eq!(reader.remaining(), 0);
    codes
}

const BY: By = By {
    producer: 258,
    epoch: 3,
};

/// `read` gives `expected` for `bytes`, and refuses anything shorter.
fn reads<'a, T: PartialEq + std::fmt::Debug>(
    bytes: &'a [u8],
    read: impl Fn(&mut Reader<'a>) -> Result<T, Malformed>,
    expected: T,
) {
    let mut reader = Reader::new(bytes);
    assert_eq!(read(&mut reader), Ok(expected));
    assert_eq!(reader.remaining(), 0);
    for length in 0..bytes.len() {
        let cut = read(&mut Reader::new(&bytes[..length]));
        assert_eq!(cut, Err(Malformed), "cut at {length}");
    }
}

#[test]
fn requests_are_read_in_every_version() {
    for version in 0..=5 {
        for (id, by) in [(None, None), (Some("tx"), None), (Some("tx"), Some(BY))] {
            let mut out = Vec::new();
            init_body(&mut Writer::new(&mut out), version, id, by);
            let expected = InitRequest {
                id,
                timeout_ms: 60_000,
                by: by.filter(|_| version >= 3),
            };
            reads(&out, |reader| InitRequest::read(reader, version), expected);
        }
    }
    for version in 0..=3 {
        let mut out = Vec::new();
        let topics = vec![("a", vec![0, 1]), ("b", vec![2])];
        partitions_body(&mut Writer::new(&mut out), version, ("tx", BY), &topics);
        let expected = AddPartitions {
            id: "tx",
            by: BY,
            topics,
        };
        reads(
            &out,
            |reader| AddPartitions::read(reader, version, 3),
            expected,
        );
        let over = AddPartitions::read(&mut Reader::new(&out), version, 2);
        assert_eq!(over, Err(Malformed), "three partitions, two allowed");
        let mut out = Vec::new();
        offsets_body(&mut Writer::new(&mut out), version, ("tx", BY), "g");
        let expected = AddOffsets {
            id: "tx",
            by: BY,
            group: "g",
        };
        reads(&out, |reader| AddOffsets::read(reader, version), expected);
        for commit in [true, false] {
            let mut out = Vec::new();
            end_body(&mut Writer::new(&mut out), version, ("tx", BY), commit);
            let expected = End {
                id: "tx",
                by: BY,
                commit,
            };
            reads(&out, |reader| End::read(reader, version), expected);
        }
    }
}

#[test]
fn an_older_version_hears_of_an_old_epoch_instead_of_a_fence() {
    for version in 0..=5 {
        let mut out = Vec::new();
        write_init(&mut Writer::new(&mut out), version, Ok(BY));
        let read = init_answer(&mut Reader::new(&out), version);
        assert_eq!(read, (error::NONE, 258, 3));
        let mut out = Vec::new();
        write_init(
            &mut Writer::new(&mut out),
            version,
            Err(error::PRODUCER_FENCED),
        );
        let (code, producer, epoch) = init_answer(&mut Reader::new(&out), version);
        let known = if version < 4 { 47 } else { 90 };
        assert_eq!((code, producer, epoch), (known, -1, -1));
    }
    for version in 0..=3 {
        let mut out = Vec::new();
        write_code(
            &mut Writer::new(&mut out),
            Api::EndTxn,
            version,
            error::PRODUCER_FENCED,
        );
        let known = if version < 2 { 47 } else { 90 };
        assert_eq!(&out[..6], [0, 0, 0, 0, 0, known]);
        assert_eq!(out.len(), if version < 3 { 6 } else { 7 });
    }
}

/// Bytes as Kafka's message schemas lay them out.
#[test]
fn layouts_follow_the_schemas() {
    // InitProducerId 4: no transaction, 60 s, no current ID or epoch.
    #[rustfmt::skip]
    let init = [
        0x00, 0x00, 0x00, 0xea, 0x60,
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00,
    ];
    let read = InitRequest::read(&mut Reader::new(&init), 4).unwrap();
    assert_eq!((read.id, read.timeout_ms, read.by), (None, 60_000, None));
    let mut out = Vec::new();
    write_init(&mut Writer::new(&mut out), 4, Ok(By { epoch: 0, ..BY }));
    #[rustfmt::skip]
    let init_answer = [
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00,             // throttle time, no error
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, // producer ID 258
        0x00, 0x00, 0x00,                               // epoch 0, tags
    ];
    assert_eq!(out, init_answer);
    // AddPartitionsToTxn 3 for partition 1 of "a", and its answer.
    #[rustfmt::skip]
    let add = [
        0x03, b't', b'x',                               // transactional ID
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, // producer ID 258
        0x00, 0x03,                                     // epoch 3
        0x02, 0x02, b'a',                               // one topic, its name
        0x02, 0x00, 0x00, 0x00, 0x01,                   // one partition, 1
        0x00, 0x00,                                     // tags
    ];
    let read = AddPartitions::read(&mut Reader::new(&add), 3, 8).unwrap();
    assert_eq!((read.id, read.by), ("tx", BY));
    assert_eq!(read.topics, [("a", vec![1])]);
    let mut out = Vec::new();
    write_partitions(&mut Writer::new(&mut out), 3, &read.topics, |_| 48);
    #[rustfmt::skip]
    let answer = [
        0x00, 0x00, 0x00, 0x00,                         // throttle time
        0x02, 0x02, b'a',                               // one topic, its name
        0x02, 0x00, 0x00, 0x00, 0x01, 0x00, 0x30, 0x00, // partition 1, error 48, tags
        0x00, 0x00,                                     // tags
    ];
    assert_eq!(out, answer);
}
