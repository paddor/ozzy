//! `OffsetCommit` and `OffsetFetch` in every version, against hand-written
//! bytes from Kafka's schemas.

use super::*;
use crate::api::error;

/// An `OffsetCommit` request body as a client writes it.
pub(crate) fn commit_request(version: i16, commit: &Commit<'_>) -> Vec<u8> {
    let flexible = Api::OffsetCommit.flexible(version);
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.string(commit.group, flexible);
    writer.i32(commit.generation);
    writer.string(commit.member, flexible);
    if version >= 7 {
        writer.nullable_string(commit.instance, flexible);
    }
    if version <= 4 {
        writer.i64(sentinel::DEFAULT_RETENTION_TIME);
    }
    writer.count(Some(commit.topics.len()), flexible);
    for (name, partitions) in &commit.topics {
        writer.string(name, flexible);
        writer.count(Some(partitions.len()), flexible);
        for given in partitions {
            writer.i32(given.partition);
            writer.i64(given.offset);
            if version >= 6 {
                writer.i32(given.epoch);
            }
            writer.nullable_string(given.metadata, flexible);
            writer.tags(flexible);
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
    out
}

fn sample_commit(version: i16) -> Commit<'static> {
    Commit {
        group: "g",
        generation: 3,
        member: "m",
        instance: (version >= 7).then_some("i"),
        transaction: None,
        topics: vec![
            (
                "a",
                vec![CommitPartition {
                    partition: 0,
                    offset: 10,
                    epoch: if version >= 6 { 4 } else { sentinel::NO_EPOCH },
                    metadata: None,
                }],
            ),
            (
                "b",
                vec![
                    CommitPartition {
                        partition: 1,
                        offset: 11,
                        epoch: sentinel::NO_EPOCH,
                        metadata: Some("x"),
                    };
                    2
                ],
            ),
        ],
    }
}

#[test]
fn commit_requests_are_read_in_every_version() {
    for version in 2..=9 {
        let commit = sample_commit(version);
        let bytes = commit_request(version, &commit);
        let mut reader = Reader::new(&bytes);
        assert_eq!(
            Commit::read(&mut reader, version, 3),
            Ok(commit),
            "version {version}"
        );
        assert_eq!(reader.remaining(), 0);
        let read = Commit::read(&mut Reader::new(&bytes), version, 2);
        assert_eq!(read, Err(Malformed), "three partitions, two allowed");
        for cut in 0..bytes.len() {
            let read = Commit::read(&mut Reader::new(&bytes[..cut]), version, 3);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

/// The body of a `TxnOffsetCommit` request for the transactional ID `id`.
pub(crate) fn transactional_request(version: i16, id: &str, commit: &Commit<'_>) -> Vec<u8> {
    let flexible = version >= 3;
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    writer.string(id, flexible);
    writer.string(commit.group, flexible);
    let (producer, epoch) = commit.transaction.unwrap();
    writer.i64(producer);
    writer.i16(epoch);
    if version >= 3 {
        writer.i32(commit.generation);
        writer.string(commit.member, flexible);
        writer.nullable_string(commit.instance, flexible);
    }
    writer.count(Some(commit.topics.len()), flexible);
    for (name, partitions) in &commit.topics {
        writer.string(name, flexible);
        writer.count(Some(partitions.len()), flexible);
        for given in partitions {
            writer.i32(given.partition);
            writer.i64(given.offset);
            if version >= 2 {
                writer.i32(given.epoch);
            }
            writer.nullable_string(given.metadata, flexible);
            writer.tags(flexible);
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
    out
}

#[test]
fn transactional_commits_are_read_in_every_version() {
    for version in 0..=3 {
        let mut commit = sample_commit(9);
        commit.transaction = Some((77, 2));
        if version < 3 {
            (commit.generation, commit.member, commit.instance) =
                (sentinel::NO_GENERATION, "", None);
        }
        if version < 2 {
            let given = commit.topics.iter_mut().flat_map(|(_, given)| given);
            given.for_each(|given| given.epoch = sentinel::NO_EPOCH);
        }
        let bytes = transactional_request(version, "tx", &commit);
        let mut reader = Reader::new(&bytes);
        let read = Commit::read_transactional(&mut reader, version, 3);
        assert_eq!(read, Ok(("tx", commit)), "version {version}");
        assert_eq!(reader.remaining(), 0);
        for cut in 0..bytes.len() {
            let read = Commit::read_transactional(&mut Reader::new(&bytes[..cut]), version, 3);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
        let mut out = Vec::new();
        let topics = [("a", vec![(0, error::NONE), (1, error::ILLEGAL_GENERATION)])];
        write_transactional(&mut Writer::new(&mut out), version, &topics);
        let expected: &[u8] = if version >= 3 {
            &[
                0, 0, 0, 0, 2, 2, b'a', 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 22, 0, 0, 0,
            ]
        } else {
            &[
                0, 0, 0, 0, 0, 0, 0, 1, 0, 1, b'a', 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 22,
            ]
        };
        assert_eq!(out, expected, "version {version}");
    }
}

#[test]
fn a_version_2_commit_reads_as_kafka_lays_it_out() {
    let bytes: &[u8] = &[
        0, 1, b'g', // group
        0, 0, 0, 3, // generation
        0, 1, b'm', // member
        0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, // retention time
        0, 0, 0, 1, // topics
        0, 1, b't', // name
        0, 0, 0, 1, // partitions
        0, 0, 0, 2, // partition
        0, 0, 0, 0, 0, 0, 0, 9, // offset
        0xff, 0xff, // no metadata
    ];
    let read = Commit::read(&mut Reader::new(bytes), 2, 8).unwrap();
    let expected = CommitPartition {
        partition: 2,
        offset: 9,
        epoch: sentinel::NO_EPOCH,
        metadata: None,
    };
    assert_eq!((read.group, read.generation, read.member), ("g", 3, "m"));
    assert_eq!(read.topics, [("t", vec![expected])]);
}

#[test]
fn commit_answers_have_kafkas_layout() {
    let topics = [("t", vec![(2, error::UNKNOWN_MEMBER_ID)])];
    let answer = |version| {
        let mut out = Vec::new();
        write_commit(&mut Writer::new(&mut out), version, &topics);
        out
    };
    let v2: &[u8] = &[0, 0, 0, 1, 0, 1, b't', 0, 0, 0, 1, 0, 0, 0, 2, 0, 25];
    assert_eq!(answer(2), v2);
    let v3 = [&[0, 0, 0, 0][..], v2].concat();
    assert_eq!(answer(3), v3);
    let v8: &[u8] = &[0, 0, 0, 0, 2, 2, b't', 2, 0, 0, 0, 2, 0, 25, 0, 0, 0];
    assert_eq!(answer(8), v8);
    // Version 9 changes only who may use it: the new group protocol.
    assert_eq!(answer(9), v8);
}

/// An `OffsetFetch` request body as a client writes it.
pub(crate) fn fetch_request(version: i16, groups: &[FetchGroup<'_>]) -> Vec<u8> {
    let flexible = Api::OffsetFetch.flexible(version);
    let mut out = Vec::new();
    let mut writer = Writer::new(&mut out);
    let topics = |writer: &mut Writer<'_>, topics: &Option<Vec<(&str, Vec<i32>)>>| {
        writer.count(topics.as_ref().map(Vec::len), flexible);
        for (name, partitions) in topics.iter().flatten() {
            writer.string(name, flexible);
            writer.i32s(partitions, flexible);
            writer.tags(flexible);
        }
    };
    if version <= 7 {
        writer.string(groups[0].group, flexible);
        topics(&mut writer, &groups[0].topics);
    } else {
        writer.count(Some(groups.len()), flexible);
        for group in groups {
            writer.string(group.group, flexible);
            if version >= 9 {
                // A classic member: no member ID, epoch -1.
                writer.nullable_string(None, flexible);
                writer.i32(sentinel::NO_MEMBER_EPOCH);
            }
            topics(&mut writer, &group.topics);
            writer.tags(flexible);
        }
    }
    if version >= 7 {
        writer.bool(groups.iter().any(|group| group.stable));
    }
    writer.tags(flexible);
    out
}

#[test]
fn fetch_requests_are_read_in_every_version() {
    let mut named = FetchGroup {
        group: "g",
        topics: Some(vec![("a", vec![0, 1]), ("b", vec![])]),
        stable: false,
    };
    let mut all = FetchGroup {
        group: "h",
        topics: None,
        stable: false,
    };
    for version in 1..=9 {
        (named.stable, all.stable) = (version >= 7, version >= 7);
        let cases = match version {
            1 => vec![vec![named.clone()]],
            2..=7 => vec![vec![named.clone()], vec![all.clone()]],
            _ => vec![vec![named.clone(), all.clone()], Vec::new()],
        };
        for asked in cases {
            let bytes = fetch_request(version, &asked);
            let mut reader = Reader::new(&bytes);
            let read = read_fetch(&mut reader, version, 8);
            assert_eq!(read, Ok(asked.clone()), "version {version}");
            assert_eq!(reader.remaining(), 0);
            for cut in 0..bytes.len() {
                let read = read_fetch(&mut Reader::new(&bytes[..cut]), version, 8);
                assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
            }
        }
    }
    let bytes = fetch_request(8, std::slice::from_ref(&named));
    assert_eq!(
        read_fetch(&mut Reader::new(&bytes), 8, 3),
        Err(Malformed),
        "over the bound"
    );
    // Version 1 cannot ask for every offset.
    let bytes: &[u8] = &[0, 1, b'g', 0xff, 0xff, 0xff, 0xff];
    assert_eq!(read_fetch(&mut Reader::new(bytes), 1, 8), Err(Malformed));
    assert_eq!(
        read_fetch(&mut Reader::new(bytes), 2, 8),
        Ok(vec![FetchGroup {
            group: "g",
            topics: None,
            stable: false,
        }])
    );
}

fn fetched(error: i16) -> FetchedGroup {
    FetchedGroup {
        group: "g".to_owned(),
        error,
        topics: vec![(
            "t".to_owned(),
            vec![FetchedPartition {
                partition: 1,
                offset: 5,
                epoch: 2,
                metadata: "m".to_owned(),
                error: error::NONE,
            }],
        )],
    }
}

#[test]
fn fetch_answers_have_kafkas_layout() {
    let answer = |version, error| {
        let mut out = Vec::new();
        write_fetch(&mut Writer::new(&mut out), version, &[fetched(error)]);
        out
    };
    let partition: &[u8] = &[0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 5];
    let topics = [&[0, 0, 0, 1, 0, 1, b't', 0, 0, 0, 1][..], partition].concat();
    let v1 = [&topics[..], &[0, 1, b'm', 0, 0]].concat();
    assert_eq!(answer(1, error::NONE), v1);
    let v2 = [&v1[..], &[0, 14]].concat();
    assert_eq!(answer(2, error::COORDINATOR_LOAD_IN_PROGRESS), v2);
    let v5 = [
        &[0, 0, 0, 0][..],
        &topics,
        &[0, 0, 0, 2, 0, 1, b'm', 0, 0, 0, 0],
    ]
    .concat();
    assert_eq!(answer(5, error::NONE), v5);
    let v8: &[u8] = &[
        0, 0, 0, 0, // throttle
        2, 2, b'g', // groups, group
        2, 2, b't', // topics, name
        2, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 5, // partition, offset
        0, 0, 0, 2, // epoch
        2, b'm', 0, 0, 0, // metadata, error, tags
        0, // topic tags
        0, 16, 0, // group error, tags
        0, // tags
    ];
    assert_eq!(answer(8, error::NOT_COORDINATOR), v8);
}
