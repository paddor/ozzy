use super::*;
use crate::api::error;

/// A request body as a client writes it, for each API.
fn written(body: impl FnOnce(&mut Writer<'_>)) -> Vec<u8> {
    let mut out = Vec::new();
    body(&mut Writer::new(&mut out));
    out
}

pub(crate) fn join_request(version: i16, join: &Join<'_>) -> Vec<u8> {
    let flexible = Api::JoinGroup.flexible(version);
    written(|writer| {
        writer.string(join.group, flexible);
        writer.i32(join.session_ms);
        if version >= 1 {
            writer.i32(join.rebalance_ms);
        }
        writer.string(join.member, flexible);
        if version >= 5 {
            writer.nullable_string(join.instance, flexible);
        }
        writer.string(join.protocol_type, flexible);
        writer.count(Some(join.protocols.len()), flexible);
        for (name, metadata) in &join.protocols {
            writer.string(name, flexible);
            writer.nullable_bytes(Some(metadata), flexible);
            writer.tags(flexible);
        }
        if version >= 8 {
            writer.nullable_string(Some("why"), flexible);
        }
        writer.tags(flexible);
    })
}

fn sample_join(version: i16) -> Join<'static> {
    Join {
        group: "orders",
        session_ms: 45_000,
        rebalance_ms: if version >= 1 { 300_000 } else { 45_000 },
        member: "m-1",
        instance: (version >= 5).then_some("i-1"),
        protocol_type: "consumer",
        protocols: vec![("range", b"r"), ("cooperative-sticky", b"cs")],
    }
}

#[test]
fn join_requests_are_read_in_every_version() {
    for version in 0..=9 {
        let join = sample_join(version);
        let bytes = join_request(version, &join);
        let mut reader = Reader::new(&bytes);
        assert_eq!(
            Join::read(&mut reader, version),
            Ok(join),
            "version {version}"
        );
        assert_eq!(reader.remaining(), 0, "version {version}");
        for cut in 0..bytes.len() {
            let read = Join::read(&mut Reader::new(&bytes[..cut]), version);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

/// A `JoinGroup` answer read back as a client reads it.
pub(crate) fn read_join_answer(bytes: &[u8], version: i16) -> JoinAnswer {
    let flexible = Api::JoinGroup.flexible(version);
    let mut reader = Reader::new(bytes);
    if version >= 2 {
        assert_eq!(reader.i32(), Ok(0));
    }
    let error = reader.i16().unwrap();
    let generation = reader.i32().unwrap();
    let protocol_type = if version >= 7 {
        reader.nullable_string(flexible).unwrap().map(str::to_owned)
    } else {
        None
    };
    let protocol = reader.nullable_string(flexible).unwrap().map(str::to_owned);
    let leader = reader.string(flexible).unwrap().to_owned();
    if version >= 9 {
        assert_eq!(reader.bool(), Ok(false));
    }
    let member = reader.string(flexible).unwrap().to_owned();
    let count = reader.count(flexible, 1).unwrap().unwrap();
    let members = (0..count)
        .map(|_| {
            let member = reader.string(flexible).unwrap().to_owned();
            let instance = if version >= 5 {
                reader.nullable_string(flexible).unwrap().map(str::to_owned)
            } else {
                None
            };
            let metadata = reader.nullable_bytes(flexible).unwrap().unwrap();
            reader.tags(flexible).unwrap();
            Joined {
                member,
                instance,
                metadata: Bytes::copy_from_slice(metadata),
            }
        })
        .collect();
    reader.tags(flexible).unwrap();
    assert_eq!(reader.remaining(), 0);
    JoinAnswer {
        error,
        generation,
        protocol_type,
        protocol,
        leader,
        member,
        members,
    }
}

#[test]
fn join_answers_are_written_in_every_version() {
    for version in 0..=9 {
        let answer = JoinAnswer {
            error: error::NONE,
            generation: 3,
            protocol_type: (version >= 7).then(|| "consumer".to_owned()),
            protocol: Some("range".to_owned()),
            leader: "m-1".to_owned(),
            member: "m-1".to_owned(),
            members: vec![Joined {
                member: "m-1".to_owned(),
                instance: (version >= 5).then(|| "i-1".to_owned()),
                metadata: Bytes::from_static(b"meta"),
            }],
        };
        let mut out = Vec::new();
        write_join(&mut Writer::new(&mut out), version, &answer);
        assert_eq!(read_join_answer(&out, version), answer, "version {version}");
    }
    // An error answer: no protocol, which old versions send empty.
    for version in 0..=9 {
        let mut out = Vec::new();
        let refused = JoinAnswer::error(error::MEMBER_ID_REQUIRED, "given");
        write_join(&mut Writer::new(&mut out), version, &refused);
        let read = read_join_answer(&out, version);
        let protocol = if version >= 7 {
            None
        } else {
            Some(String::new())
        };
        assert_eq!((read.error, read.protocol), (79, protocol));
        assert_eq!(
            (read.member.as_str(), read.generation),
            ("given", sentinel::NO_GENERATION)
        );
    }
}

pub(crate) fn sync_request(version: i16, sync: &Sync<'_>) -> Vec<u8> {
    let flexible = Api::SyncGroup.flexible(version);
    written(|writer| {
        writer.string(sync.group, flexible);
        writer.i32(sync.generation);
        writer.string(sync.member, flexible);
        if version >= 3 {
            writer.nullable_string(sync.instance, flexible);
        }
        if version >= 5 {
            writer.nullable_string(sync.protocol_type, flexible);
            writer.nullable_string(sync.protocol, flexible);
        }
        writer.count(Some(sync.assignments.len()), flexible);
        for (member, assignment) in &sync.assignments {
            writer.string(member, flexible);
            writer.nullable_bytes(Some(assignment), flexible);
            writer.tags(flexible);
        }
        writer.tags(flexible);
    })
}

#[test]
fn sync_requests_and_answers_round_trip_in_every_version() {
    for version in 0..=5 {
        let sync = Sync {
            group: "orders",
            generation: 4,
            member: "m-1",
            instance: (version >= 3).then_some("i-1"),
            protocol_type: (version >= 5).then_some("consumer"),
            protocol: (version >= 5).then_some("range"),
            assignments: vec![("m-1", b"a1"), ("m-2", b"")],
        };
        let bytes = sync_request(version, &sync);
        let mut reader = Reader::new(&bytes);
        assert_eq!(
            Sync::read(&mut reader, version),
            Ok(sync),
            "version {version}"
        );
        assert_eq!(reader.remaining(), 0);
        for cut in 0..bytes.len() {
            let read = Sync::read(&mut Reader::new(&bytes[..cut]), version);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }

        let flexible = Api::SyncGroup.flexible(version);
        let answer = SyncAnswer {
            error: error::NONE,
            protocol_type: Some("consumer".to_owned()),
            protocol: Some("range".to_owned()),
            assignment: Bytes::from_static(b"parts"),
        };
        let mut out = Vec::new();
        write_sync(&mut Writer::new(&mut out), version, &answer);
        let mut reader = Reader::new(&out);
        if version >= 1 {
            assert_eq!(reader.i32(), Ok(0));
        }
        assert_eq!(reader.i16(), Ok(error::NONE));
        if version >= 5 {
            assert_eq!(reader.nullable_string(flexible), Ok(Some("consumer")));
            assert_eq!(reader.nullable_string(flexible), Ok(Some("range")));
        }
        assert_eq!(reader.nullable_bytes(flexible), Ok(Some(&b"parts"[..])));
        reader.tags(flexible).unwrap();
        assert_eq!(reader.remaining(), 0, "version {version}");
    }
}

#[test]
fn heartbeats_round_trip_in_every_version() {
    for version in 0..=4 {
        let flexible = Api::Heartbeat.flexible(version);
        let beat = Heartbeat {
            group: "orders",
            generation: 2,
            member: "m-1",
            instance: (version >= 3).then_some("i-1"),
        };
        let bytes = written(|writer| {
            writer.string(beat.group, flexible);
            writer.i32(beat.generation);
            writer.string(beat.member, flexible);
            if version >= 3 {
                writer.nullable_string(beat.instance, flexible);
            }
            writer.tags(flexible);
        });
        let mut reader = Reader::new(&bytes);
        assert_eq!(Heartbeat::read(&mut reader, version), Ok(beat));
        assert_eq!(reader.remaining(), 0);
        for cut in 0..bytes.len() {
            let read = Heartbeat::read(&mut Reader::new(&bytes[..cut]), version);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
        let mut out = Vec::new();
        write_heartbeat(
            &mut Writer::new(&mut out),
            version,
            error::REBALANCE_IN_PROGRESS,
        );
        let mut expected = if version >= 1 {
            vec![0, 0, 0, 0]
        } else {
            vec![]
        };
        expected.extend([0, 27]);
        if flexible {
            expected.push(0);
        }
        assert_eq!(out, expected, "version {version}");
    }
}

#[test]
fn leaves_round_trip_in_every_version() {
    for version in 0..=5 {
        let flexible = Api::LeaveGroup.flexible(version);
        let members = if version >= 3 {
            vec![
                Leaving {
                    member: "m-1",
                    instance: None,
                },
                Leaving {
                    member: "",
                    instance: Some("i-2"),
                },
            ]
        } else {
            vec![Leaving {
                member: "m-1",
                instance: None,
            }]
        };
        let bytes = written(|writer| {
            writer.string("orders", flexible);
            if version <= 2 {
                writer.string("m-1", flexible);
            } else {
                writer.count(Some(members.len()), flexible);
                for leaving in &members {
                    writer.string(leaving.member, flexible);
                    writer.nullable_string(leaving.instance, flexible);
                    if version >= 5 {
                        writer.nullable_string(None, flexible);
                    }
                    writer.tags(flexible);
                }
            }
            writer.tags(flexible);
        });
        let mut reader = Reader::new(&bytes);
        let read = Leave::read(&mut reader, version, 8).unwrap();
        assert_eq!(read.members, members);
        assert_eq!(reader.remaining(), 0);
        if version >= 3 {
            let read = Leave::read(&mut Reader::new(&bytes), version, 1);
            assert_eq!(read, Err(Malformed), "more members than allowed");
        }
        for cut in 0..bytes.len() {
            let read = Leave::read(&mut Reader::new(&bytes[..cut]), version, 8);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

#[test]
fn find_coordinator_round_trips_in_every_version() {
    for version in 0..=4 {
        let flexible = Api::FindCoordinator.flexible(version);
        let bytes = written(|writer| {
            if version <= 3 {
                writer.string("orders", flexible);
            }
            if version >= 1 {
                writer.i8(GROUP_KEY);
            }
            if version >= 4 {
                writer.count(Some(2), flexible);
                writer.string("orders", flexible);
                writer.string("audit", flexible);
            }
            writer.tags(flexible);
        });
        let mut reader = Reader::new(&bytes);
        let find = Find::read(&mut reader, version, 8).unwrap();
        let keys = if version >= 4 {
            vec!["orders", "audit"]
        } else {
            vec!["orders"]
        };
        assert_eq!(find, Find { key_type: 0, keys });
        assert_eq!(reader.remaining(), 0);
        for cut in 0..bytes.len() {
            let read = Find::read(&mut Reader::new(&bytes[..cut]), version, 8);
            assert_eq!(read, Err(Malformed), "version {version} cut at {cut}");
        }
    }
}

/// Bytes written out by hand from Kafka's message schemas, so the reader
/// and the writer are not only checked against each other.
#[test]
fn the_layouts_match_kafka_byte_for_byte() {
    // FindCoordinator v0 for group "g".
    let mut reader = Reader::new(&[0x00, 0x01, b'g']);
    let find = Find::read(&mut reader, 0, 8).unwrap();
    assert_eq!(find.keys, ["g"]);
    let found = [Found {
        key: "g",
        error: error::NONE,
        node: 2,
        host: "h",
        port: 9092,
    }];
    let mut out = Vec::new();
    write_find(&mut Writer::new(&mut out), 0, &found);
    #[rustfmt::skip]
    let version_0 = [
        0x00, 0x00,             // error
        0x00, 0x00, 0x00, 0x02, // node
        0x00, 0x01, b'h',       // host
        0x00, 0x00, 0x23, 0x84, // port 9092
    ];
    assert_eq!(out, version_0);
    out.clear();
    write_find(&mut Writer::new(&mut out), 4, &found);
    #[rustfmt::skip]
    let version_4 = [
        0x00, 0x00, 0x00, 0x00, // throttle
        0x02,                   // one coordinator, compact
        0x02, b'g',             // key
        0x00, 0x00, 0x00, 0x02, // node
        0x02, b'h',             // host
        0x00, 0x00, 0x23, 0x84, // port
        0x00, 0x00,             // error
        0x00,                   // null message
        0x00,                   // tags of the coordinator
        0x00,                   // tags
    ];
    assert_eq!(out, version_4);

    // JoinGroup v0: group "g", session 6000, member "", type "consumer",
    // one protocol "range" with metadata [1].
    #[rustfmt::skip]
    let join_0 = [
        0x00, 0x01, b'g',
        0x00, 0x00, 0x17, 0x70,
        0x00, 0x00,
        0x00, 0x08, b'c', b'o', b'n', b's', b'u', b'm', b'e', b'r',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x05, b'r', b'a', b'n', b'g', b'e',
        0x00, 0x00, 0x00, 0x01, 0x01,
    ];
    let join = Join::read(&mut Reader::new(&join_0), 0).unwrap();
    assert_eq!((join.session_ms, join.rebalance_ms), (6000, 6000));
    assert_eq!(join.protocols, [("range", &[1][..])]);

    // JoinGroup v6 answer: error 79, generation -1, empty protocol name,
    // leader "", member "m", no members.
    let mut out = Vec::new();
    write_join(
        &mut Writer::new(&mut out),
        6,
        &JoinAnswer::error(error::MEMBER_ID_REQUIRED, "m"),
    );
    #[rustfmt::skip]
    let answer_6 = [
        0x00, 0x00, 0x00, 0x00, // throttle
        0x00, 0x4f,             // error 79
        0xff, 0xff, 0xff, 0xff, // generation -1
        0x01,                   // protocol name "", compact
        0x01,                   // leader ""
        0x02, b'm',             // member
        0x01,                   // no members
        0x00,                   // tags
    ];
    assert_eq!(out, answer_6);

    // LeaveGroup v3 answer for one member.
    let left = [Left {
        member: "m".to_owned(),
        instance: None,
        error: error::UNKNOWN_MEMBER_ID,
    }];
    let mut out = Vec::new();
    write_leave(&mut Writer::new(&mut out), 3, &left);
    #[rustfmt::skip]
    let leave_3 = [
        0x00, 0x00, 0x00, 0x00, // throttle
        0x00, 0x00,             // error
        0x00, 0x00, 0x00, 0x01, // one member
        0x00, 0x01, b'm',       // member
        0xff, 0xff,             // null instance
        0x00, 0x19,             // error 25
    ];
    assert_eq!(out, leave_3);
    // Before version 3 the member's error is the answer's.
    let mut out = Vec::new();
    write_leave(&mut Writer::new(&mut out), 2, &left);
    assert_eq!(out, [0, 0, 0, 0, 0x00, 0x19]);
}

#[test]
fn hostile_counts_are_refused_before_allocation() {
    // A JoinGroup that claims two billion protocols in a few bytes.
    let bytes = written(|writer| {
        writer.string("g", false);
        writer.i32(6000);
        writer.i32(6000);
        writer.string("", false);
        writer.string("consumer", false);
        writer.i32(i32::MAX);
    });
    assert_eq!(Join::read(&mut Reader::new(&bytes), 1), Err(Malformed));
    // A FindCoordinator v4 with more keys than allowed.
    let bytes = written(|writer| {
        writer.i8(0);
        writer.count(Some(3), true);
        for key in ["a", "b", "c"] {
            writer.string(key, true);
        }
        writer.tags(true);
    });
    assert_eq!(Find::read(&mut Reader::new(&bytes), 4, 2), Err(Malformed));
}
