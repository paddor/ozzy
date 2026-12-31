//! `CreateTopics`, `DeleteTopics`, and `CreatePartitions` against hand-written
//! bytes from Kafka's schemas.

use super::*;
use crate::api::error;

fn joined(parts: &[&[u8]]) -> Vec<u8> {
    parts.concat()
}

/// Topic "t": 3 partitions, the default replication factor, partition 0
/// placed on broker 1, `retention.ms` 60000 and a null `x`; a 5 s timeout
/// and, from version 1, validation only.
fn create_request(version: i16) -> Vec<u8> {
    let assignment: &[u8] = &[0, 0, 0, 0];
    let mut bytes = if version >= 5 {
        joined(&[
            &[2, 2, b't', 0, 0, 0, 3, 0xff, 0xff, 2],
            assignment,
            &[2, 0, 0, 0, 1, 0, 3, 13],
            b"retention.ms",
            &[6],
            b"60000",
            &[0, 2, b'x', 0, 0, 0],
        ])
    } else {
        joined(&[
            &[0, 0, 0, 1, 0, 1, b't', 0, 0, 0, 3, 0xff, 0xff, 0, 0, 0, 1],
            assignment,
            &[0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0, 12],
            b"retention.ms",
            &[0, 5],
            b"60000",
            &[0, 1, b'x', 0xff, 0xff],
        ])
    };
    bytes.extend_from_slice(&[0, 0, 0x13, 0x88]);
    if version >= 1 {
        bytes.push(1);
    }
    if version >= 5 {
        bytes.push(0);
    }
    bytes
}

#[test]
fn create_topics_requests_are_read_in_every_version() {
    for version in 0..=7 {
        let bytes = create_request(version);
        let mut reader = Reader::new(&bytes);
        let read = Create::read(&mut reader, version, 3).unwrap();
        let expected = Create {
            topics: vec![Creatable {
                name: "t",
                partitions: 3,
                replication: sentinel::NO_REPLICATION,
                assigned: true,
                configs: vec![("retention.ms", Some("60000")), ("x", None)],
            }],
            timeout_ms: 5000,
            validate_only: version >= 1,
        };
        assert_eq!(read, expected, "version {version}");
        assert_eq!(reader.remaining(), 0, "version {version}");
        // One assignment and two configs are three.
        let over = Create::read(&mut Reader::new(&bytes), version, 2);
        assert_eq!(over, Err(Malformed), "over the bound");
        for cut in 0..bytes.len() {
            let read = Create::read(&mut Reader::new(&bytes[..cut]), version, 3);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

/// Topic "t" created with ID 9s, 3 partitions, one copy, `retention.ms`
/// set for it; topic "u" refused with error 36.
fn created() -> [Created<'static>; 2] {
    let entry = Entry {
        name: "retention.ms",
        value: "60000".to_owned(),
        source: 1,
        kind: 5,
        read_only: false,
    };
    let made = Created {
        name: "t",
        id: [9; 16],
        error: error::NONE,
        message: None,
        partitions: 3,
        replication: 1,
        configs: Some(vec![entry]),
    };
    [
        made,
        Created::refused("u", error::TOPIC_ALREADY_EXISTS, "exists"),
    ]
}

fn create_answer(version: i16) -> Vec<u8> {
    let mut out = Vec::new();
    write_create(&mut Writer::new(&mut out), version, &created());
    out
}

#[test]
fn create_topics_answers_have_kafkas_layout() {
    let v0 = [0, 0, 0, 2, 0, 1, b't', 0, 0, 0, 1, b'u', 0, 36];
    assert_eq!(create_answer(0), v0);
    // A message after each code.
    let v1 = joined(&[
        &[
            0, 0, 0, 2, 0, 1, b't', 0, 0, 0xff, 0xff, 0, 1, b'u', 0, 36, 0, 6,
        ],
        b"exists",
    ]);
    assert_eq!(create_answer(1), v1);
    // Throttle time first.
    let v2 = joined(&[&[0, 0, 0, 0], &v1]);
    assert_eq!(create_answer(2), v2);
    assert_eq!(create_answer(3), v2);
    assert_eq!(create_answer(4), v2);
    // Compact, with partitions, replication factor, and configs, which a
    // refused topic has none of.
    let made: &[u8] = &[2, b't'];
    let made_rest = joined(&[
        &[0, 0, 0, 0, 0, 0, 3, 0, 1, 2, 13],
        b"retention.ms",
        &[6],
        b"60000",
        // Not read-only, set for the topic, not sensitive.
        &[0, 1, 0, 0, 0],
    ]);
    let refused: &[u8] = &[2, b'u'];
    let refused_rest = joined(&[&[0, 36, 7], b"exists", &[0xff; 6], &[0, 0]]);
    let v5 = joined(&[
        &[0, 0, 0, 0, 3],
        made,
        &made_rest,
        refused,
        &refused_rest,
        &[0],
    ]);
    assert_eq!(create_answer(5), v5);
    assert_eq!(create_answer(6), v5);
    // The topic ID after each name.
    let v7 = joined(&[
        &[0, 0, 0, 0, 3],
        made,
        &[9; 16],
        &made_rest,
        refused,
        &[0; 16],
        &refused_rest,
        &[0],
    ]);
    assert_eq!(create_answer(7), v7);
}

/// Topics "a" and "bb" by name, or from version 6 "a" by name and the
/// topic of ID 7s; a 1 s timeout.
fn delete_request(version: i16) -> Vec<u8> {
    let timeout: &[u8] = &[0, 0, 3, 0xe8];
    match version {
        0..=3 => joined(&[&[0, 0, 0, 2, 0, 1, b'a', 0, 2, b'b', b'b'], timeout]),
        4 | 5 => joined(&[&[3, 2, b'a', 3, b'b', b'b'], timeout, &[0]]),
        _ => joined(&[
            &[3, 2, b'a'],
            &[0; 16],
            &[0, 0],
            &[7; 16],
            &[0],
            timeout,
            &[0],
        ]),
    }
}

#[test]
fn delete_topics_requests_are_read_in_every_version() {
    for version in 0..=6 {
        let bytes = delete_request(version);
        let mut reader = Reader::new(&bytes);
        let read = Delete::read(&mut reader, version, 2).unwrap();
        let second = if version >= 6 {
            Deletable {
                name: None,
                id: [7; 16],
            }
        } else {
            Deletable {
                name: Some("bb"),
                id: [0; 16],
            }
        };
        let first = Deletable {
            name: Some("a"),
            id: [0; 16],
        };
        let expected = Delete {
            topics: vec![first, second],
            timeout_ms: 1000,
        };
        assert_eq!(read, expected, "version {version}");
        assert_eq!(reader.remaining(), 0, "version {version}");
        let over = Delete::read(&mut Reader::new(&bytes), version, 1);
        assert_eq!(over, Err(Malformed), "over the bound");
        for cut in 0..bytes.len() {
            let read = Delete::read(&mut Reader::new(&bytes[..cut]), version, 2);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

fn delete_answer(version: i16) -> Vec<u8> {
    let deleted = [
        Deleted {
            name: Some("a".to_owned()),
            id: [5; 16],
            error: error::NONE,
            message: None,
        },
        Deleted {
            name: Some("bb".to_owned()),
            id: [0; 16],
            error: error::UNKNOWN_TOPIC_OR_PARTITION,
            message: Some("unknown".to_owned()),
        },
    ];
    let mut out = Vec::new();
    write_delete(&mut Writer::new(&mut out), version, &deleted);
    out
}

#[test]
fn delete_topics_answers_have_kafkas_layout() {
    let v0 = [0, 0, 0, 2, 0, 1, b'a', 0, 0, 0, 2, b'b', b'b', 0, 3];
    assert_eq!(delete_answer(0), v0);
    let v1 = joined(&[&[0, 0, 0, 0], &v0]);
    for version in 1..=3 {
        assert_eq!(delete_answer(version), v1);
    }
    let v4 = [0, 0, 0, 0, 3, 2, b'a', 0, 0, 0, 3, b'b', b'b', 0, 3, 0, 0];
    assert_eq!(delete_answer(4), v4);
    // A message after each code.
    let v5 = joined(&[
        &[0, 0, 0, 0, 3, 2, b'a', 0, 0, 0, 0, 3, b'b', b'b', 0, 3, 8],
        b"unknown",
        &[0, 0],
    ]);
    assert_eq!(delete_answer(5), v5);
    // The topic ID after each name.
    let v6 = joined(&[
        &[0, 0, 0, 0, 3, 2, b'a'],
        &[5; 16],
        &[0, 0, 0, 0, 3, b'b', b'b'],
        &[0; 16],
        &[0, 3, 8],
        b"unknown",
        &[0, 0],
    ]);
    assert_eq!(delete_answer(6), v6);
}

/// Topic "t" to 5 partitions and "uu" to 6, both added ones of the second
/// placed on broker 1; a 1 s timeout, and validation only.
fn grow_request(version: i16) -> Vec<u8> {
    let end: &[u8] = &[0, 0, 3, 0xe8, 1];
    let broker: &[u8] = &[0, 0, 0, 1];
    if version >= 2 {
        let placed = joined(&[&[2], broker, &[0]]);
        joined(&[
            &[3, 2, b't', 0, 0, 0, 5, 0, 0],
            &[3, b'u', b'u', 0, 0, 0, 6, 3],
            &placed,
            &placed,
            &[0],
            end,
            &[0],
        ])
    } else {
        let placed = joined(&[&[0, 0, 0, 1], broker]);
        joined(&[
            &[0, 0, 0, 2, 0, 1, b't', 0, 0, 0, 5, 0xff, 0xff, 0xff, 0xff],
            &[0, 2, b'u', b'u', 0, 0, 0, 6, 0, 0, 0, 2],
            &placed,
            &placed,
            end,
        ])
    }
}

#[test]
fn create_partitions_requests_are_read_in_every_version() {
    for version in 0..=3 {
        let bytes = grow_request(version);
        let mut reader = Reader::new(&bytes);
        let read = Grow::read(&mut reader, version, 2).unwrap();
        let topic = |name, partitions, assigned| Growable {
            name,
            partitions,
            assigned,
        };
        let expected = Grow {
            topics: vec![topic("t", 5, false), topic("uu", 6, true)],
            timeout_ms: 1000,
            validate_only: true,
        };
        assert_eq!(read, expected, "version {version}");
        assert_eq!(reader.remaining(), 0, "version {version}");
        let over = Grow::read(&mut Reader::new(&bytes), version, 1);
        assert_eq!(over, Err(Malformed), "over the bound");
        for cut in 0..bytes.len() {
            let read = Grow::read(&mut Reader::new(&bytes[..cut]), version, 2);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

#[test]
fn create_partitions_answers_have_kafkas_layout() {
    let grown = [
        Grown {
            name: "t",
            error: error::NONE,
            message: None,
        },
        Grown {
            name: "uu",
            error: error::INVALID_PARTITIONS,
            message: Some("fewer".to_owned()),
        },
    ];
    let answer = |version| {
        let mut out = Vec::new();
        write_grow(&mut Writer::new(&mut out), version, &grown);
        out
    };
    let v0 = joined(&[
        &[0, 0, 0, 0, 0, 0, 0, 2],
        &[0, 1, b't', 0, 0, 0xff, 0xff],
        &[0, 2, b'u', b'u', 0, 37, 0, 5],
        b"fewer",
    ]);
    assert_eq!(answer(0), v0);
    assert_eq!(answer(1), v0);
    let v2 = joined(&[
        &[0, 0, 0, 0, 3],
        &[2, b't', 0, 0, 0, 0],
        &[3, b'u', b'u', 0, 37, 6],
        b"fewer",
        &[0, 0],
    ]);
    assert_eq!(answer(2), v2);
    assert_eq!(answer(3), v2);
}
