use super::*;
use crate::{ConsumerMemberId, GroupId, NodeId, access::PublicKey};
use std::num::NonZeroU64;

fn policy() -> TopicPolicy {
    TopicPolicy {
        retention_age_secs: 3600,
        retention_bytes: 1 << 30,
        dedup_window_millis: 0,
        dedup_entries: 0,
        dedup_bytes: 0,
        delay_secs: 60,
        delay_entries: 1000,
    }
}

fn replies() -> Vec<Reply> {
    let node = NodeId::from_bytes([3; 16]);
    let group = GroupId::from_bytes([4; 16]);
    vec![
        Reply::Broker(Broker {
            name: "b1".into(),
            id: node,
            pid: 77,
            uptime_ms: 1234,
            max_clients: 64,
            shards: 2,
            keys: true,
            brokers: vec![
                ("b1".into(), node),
                ("b2".into(), NodeId::from_bytes([5; 16])),
            ],
            partitions: vec![PartitionName {
                group,
                topic: "orders".into(),
                partition: 7,
                shard: 1,
            }],
        }),
        Reply::Counters(Counters {
            uptime_ms: 99,
            events: vec![
                ("io_sync".into(), EventKind::Count),
                ("peak".into(), EventKind::Peak),
            ],
            totals: vec![10, u64::MAX],
            threads: vec![
                ("ozzy/shard/0".into(), vec![4, 5]),
                ("ozzy/shard/0".into(), vec![6, 0]),
            ],
        }),
        Reply::Partitions(Partitions {
            uptime_ms: 77,
            missing_shards: 1,
            topics: 5,
            replacing: true,
            rows: vec![
                PartitionStatus {
                    group,
                    state: PartitionState::Normal,
                    ready: true,
                    disk_pending: false,
                    view: 3,
                    leader: Some(node),
                    accepted: 10,
                    committed: 9,
                    applied: 8,
                    pending_operations: 2,
                    pending_body_bytes: 4096,
                    reclaimed_bytes: 1 << 30,
                    written: 10,
                    durable: 9,
                    leader_commit: 9,
                    followers: vec![
                        (NodeId::from_bytes([5; 16]), 9),
                        (NodeId::from_bytes([7; 16]), 4),
                    ],
                    log: Some(PartitionLog {
                        first_offset: 100,
                        next_offset: 250,
                        producers: 3,
                        retention_age_millis: NonZeroU64::new(86_400_000),
                        retention_bytes: NonZeroU64::new(1 << 34),
                        policy_revision: 2,
                        segments: 5,
                        segment_bytes: 5 << 28,
                        damaged_segments: 2,
                        dedup_entries: 1200,
                        dedup_limit: NonZeroU64::new(100_000),
                        groups: vec![GroupStatus {
                            id: ConsumerGroupId::from_bytes([8; 16]),
                            name: "billing".into(),
                            revision: 4,
                            members: vec![(ConsumerMemberId::from_bytes([9; 16]), node)],
                        }],
                        cursors: vec![
                            GroupCursor {
                                group: ConsumerGroupId::from_bytes([8; 16]),
                                member: Some(ConsumerMemberId::from_bytes([9; 16])),
                                offset: Some(200),
                            },
                            GroupCursor {
                                group: ConsumerGroupId::from_bytes([10; 16]),
                                member: None,
                                offset: None,
                            },
                        ],
                    }),
                },
                PartitionStatus {
                    group: GroupId::from_bytes([6; 16]),
                    state: PartitionState::Local,
                    ready: false,
                    disk_pending: true,
                    view: 0,
                    leader: None,
                    accepted: 0,
                    committed: 0,
                    applied: 0,
                    pending_operations: 0,
                    pending_body_bytes: 0,
                    reclaimed_bytes: 0,
                    written: 0,
                    durable: 0,
                    leader_commit: 0,
                    followers: Vec::new(),
                    log: None,
                },
            ],
        }),
        Reply::Connections(Connections {
            brokers: vec![(node, true), (NodeId::from_bytes([5; 16]), false)],
            clients: 12,
            clock_paused: true,
            clock_offsets: vec![(node, -3_600_000), (NodeId::from_bytes([5; 16]), 7)],
        }),
        Reply::Clients(vec![
            ClientRow {
                node,
                holder: Some("principal billing".into()),
                address: Some("2001:db8::7".parse().unwrap()),
                connected_ms: 61_000,
                produces: true,
                consumes: false,
            },
            ClientRow {
                node: NodeId::from_bytes([6; 16]),
                holder: None,
                address: None,
                connected_ms: 0,
                produces: true,
                consumes: true,
            },
        ]),
        Reply::Devices(vec![
            DeviceRow {
                name: "ssd".into(),
                root: "/data".into(),
                shards: vec![0, 2],
                space: Some(Space {
                    total: 1 << 40,
                    available: 1 << 30,
                }),
            },
            DeviceRow {
                name: "spare".into(),
                root: "/spare".into(),
                shards: Vec::new(),
                space: None,
            },
        ]),
        Reply::refused(RefusalKind::Failed, "no space"),
        Reply::refused(RefusalKind::Busy, "later"),
        Reply::refused(RefusalKind::Invalid, "unknown request"),
        Reply::refused(RefusalKind::NotAllowed, "not allowed"),
        Reply::refused(RefusalKind::Unknown, "no such topic"),
        Reply::refused(RefusalKind::Exists, "taken"),
        Reply::refused(RefusalKind::Full, "64 topics"),
        Reply::GroupDeleted(Some(ConsumerGroupId::from_bytes([11; 16]))),
        Reply::GroupDeleted(None),
        Reply::GroupReset(Some(vec![(0, Offset::new(7)), (3, Offset::ZERO)])),
        Reply::GroupReset(None),
        Reply::Topics(Topics {
            revision: 3,
            max_topics: 64,
            max_partitions: 1024,
            rows: vec![
                TopicRow {
                    id: TopicId::from_bytes([8; 16]),
                    name: "orders".into(),
                    partitions: 16,
                    origin: TopicOrigin::Configured,
                    state: TopicState::Ready,
                    policy: TopicPolicy::default(),
                },
                TopicRow {
                    id: TopicId::from_bytes([9; 16]),
                    name: "created".into(),
                    partitions: 3,
                    origin: TopicOrigin::Created,
                    state: TopicState::Deleting,
                    policy: policy(),
                },
            ],
        }),
        Reply::TopicCreated(TopicId::from_bytes([9; 16])),
        Reply::TopicDeleted { live: true },
        Reply::TopicDeleted { live: false },
        Reply::Principals(vec![PrincipalRow {
            version: 7,
            principal: principal(),
        }]),
        Reply::PrincipalSet,
        Reply::PrincipalRemoved,
        Reply::PrincipalsReset,
        Reply::LeaderMoving,
        Reply::RetentionSet,
        Reply::PartitionsAdded,
        Reply::Logs(vec![
            LogEntry {
                uptime_ms: 0,
                level: LogLevel::Info,
                thread: "ozzy/admin".into(),
                message: "admin deleted consumer group orders/billing".into(),
            },
            LogEntry {
                uptime_ms: 5_000,
                level: LogLevel::Error,
                thread: "ozzy/shard/0".into(),
                message: "replica journal fault".into(),
            },
        ]),
    ]
}

fn principal() -> Principal {
    let key = |byte| PublicKey::from_bytes([byte; 32]).unwrap();
    Principal {
        name: "billing".into(),
        password: Some(Box::new(crate::access::password::sample(7))),
        groups: vec!["billing-*".parse().unwrap()],
        gateway: true,
        keys: vec![key(1), key(2)],
        read: vec!["invoices.*".parse().unwrap(), "orders".parse().unwrap()],
        write: vec!["*".parse().unwrap()],
        manage: Vec::new(),
        observe: true,
    }
}

/// A key or pattern that is none never reaches the broker's own checks.
#[test]
fn malformed_keys_and_patterns_are_rejected() {
    let request = Request::SetPrincipal {
        principal: principal(),
        replaces: None,
    };
    let bytes = encode_request(1, &request).unwrap();
    let at = |needle: &[u8]| {
        let mut windows = bytes.windows(needle.len());
        windows.position(|window| window == needle).unwrap()
    };
    let mut pattern = bytes.clone();
    // A star inside a pattern matches nothing.
    pattern[at(b"invoices.*")] = b'*';
    assert!(decode_request(&pattern).is_err());
    let mut key = bytes.clone();
    key[at(&[1; 32])..][..32].fill(0);
    assert!(decode_request(&key).is_err());
    // The flags after the groups: observe, gateway, and a password follows.
    let flags = at(b"billing-*") + b"billing-*".len();
    for flag in flags..flags + 3 {
        let mut neither = bytes.clone();
        neither[flag] = 2;
        assert!(decode_request(&neither).is_err());
    }
}

fn reset_group(partition: Option<u32>, to: Start) -> Request {
    Request::ResetGroup {
        topic: "orders".into(),
        name: "billing".into(),
        partition,
        to,
    }
}

#[test]
fn a_reset_names_one_partition_or_all_and_a_known_start() {
    let bytes = encode_request(1, &reset_group(Some(3), Start::Latest)).unwrap();
    let target = bytes.len() - 14;
    assert_eq!(bytes[target..target + 6], [1, 0, 0, 0, 3, 1]);
    for (index, value) in [(0, 0), (0, 2), (5, 3), (13, 1)] {
        let mut malformed = bytes.clone();
        malformed[target + index] = value;
        assert!(
            decode_request(&malformed).is_err(),
            "byte {index} = {value}"
        );
    }
}

#[test]
fn requests_round_trip_and_unknown_kinds_keep_their_id() {
    for request in [
        Request::Broker,
        Request::Counters,
        Request::Partitions,
        Request::Connections,
        Request::Clients,
        Request::Devices,
        Request::Logs,
        Request::DeleteGroup {
            topic: "orders".into(),
            name: "billing".into(),
        },
        Request::Topics,
        Request::CreateTopic(NewTopic {
            name: "created".into(),
            partitions: 3,
            policy: policy(),
        }),
        Request::DeleteTopic(TopicId::from_bytes([9; 16])),
        Request::Principals,
        Request::SetPrincipal {
            principal: principal(),
            replaces: None,
        },
        Request::SetPrincipal {
            principal: Principal::default(),
            replaces: Some(7),
        },
        Request::RemovePrincipal {
            name: "billing".into(),
            replaces: 7,
        },
        Request::ResetPrincipals,
        Request::MoveLeader {
            group: GroupId::from_bytes([1; 16]),
            to: NodeId::from_bytes([2; 16]),
        },
        Request::SetRetention {
            topic: TopicId::from_bytes([9; 16]),
            age_secs: Some(60),
            bytes: None,
        },
        Request::SetRetention {
            topic: TopicId::from_bytes([9; 16]),
            age_secs: None,
            bytes: Some(0),
        },
        Request::AddPartitions {
            topic: TopicId::from_bytes([9; 16]),
            partitions: 12,
        },
        Request::Version,
        reset_group(None, Start::Earliest),
        reset_group(Some(3), Start::Offset(Offset::new(9))),
    ] {
        let bytes = encode_request(42, &request).unwrap();
        assert_eq!(decode_request(&bytes).unwrap(), (42, request));
    }
    let mut unknown = encode_request(43, &Request::Broker).unwrap();
    unknown[0] = 99;
    assert!(matches!(decode_request(&unknown), Err(CodecError::Command)));
    assert_eq!(request_id(&unknown), Some(43));
    assert!(decode_request(&unknown[..8]).is_err());
    assert_eq!(request_id(&unknown[..8]), None);
    unknown.push(0);
    assert!(decode_request(&unknown).is_err());
}

#[test]
fn replies_round_trip_and_reject_every_truncation_and_trailing_byte() {
    for reply in replies() {
        let bytes = encode_reply(u64::MAX, &reply).unwrap();
        assert_eq!(decode_reply(&bytes).unwrap(), (u64::MAX, reply));
        for end in 0..bytes.len() {
            assert!(decode_reply(&bytes[..end]).is_err(), "{end}");
        }
        let mut trailing = bytes;
        trailing.push(0);
        assert!(decode_reply(&trailing).is_err());
    }
}

#[test]
fn counters_need_one_value_per_event() {
    let Reply::Counters(mut counters) = replies().swap_remove(1) else {
        unreachable!()
    };
    counters.threads[1].1.pop();
    assert!(encode_reply(1, &Reply::Counters(counters)).is_err());
}

#[test]
fn oversized_counts_fail_before_allocating() {
    let mut bytes = encode_reply(1, &replies().swap_remove(2)).unwrap();
    bytes[30..34].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(matches!(decode_reply(&bytes), Err(CodecError::Length)));
}

#[test]
fn unknown_flags_and_kinds_are_rejected() {
    let bytes = encode_reply(1, &replies().swap_remove(2)).unwrap();
    // Kind, ID, uptime, missing shards, revision, replacing, count, first group,
    // then its state and flags.
    let row = 9 + 8 + 4 + 8 + 1 + 4 + 16;
    for (offset, value) in [(9 + 8 + 4 + 8, 2), (row, 7), (row + 1, 0x80)] {
        let mut bytes = bytes.clone();
        bytes[offset] = value;
        assert!(matches!(decode_reply(&bytes), Err(CodecError::Profile)));
    }
    let mut bytes = encode_reply(1, &replies().swap_remove(1)).unwrap();
    // Kind, ID, uptime, count, name length and "io_sync".
    bytes[9 + 8 + 4 + 2 + 7] = 3;
    assert!(matches!(decode_reply(&bytes), Err(CodecError::Profile)));
    let mut bytes = encode_reply(1, &replies().swap_remove(3)).unwrap();
    // Kind, ID, count, first ID, then its link state.
    bytes[9 + 4 + 16] = 2;
    assert!(matches!(decode_reply(&bytes), Err(CodecError::Profile)));
    let mut bytes = encode_reply(1, &replies().swap_remove(4)).unwrap();
    bytes[0] = 99;
    assert!(matches!(decode_reply(&bytes), Err(CodecError::Command)));
}

#[test]
fn unknown_cursor_flags_are_rejected() {
    let Reply::Partitions(mut partitions) = replies().swap_remove(2) else {
        unreachable!()
    };
    // The first row ends with a cursor that has neither member nor offset.
    partitions.rows.truncate(1);
    let mut bytes = encode_reply(1, &Reply::Partitions(partitions)).unwrap();
    let flags = bytes.len() - 1;
    assert_eq!(bytes[flags], 0);
    bytes[flags] = 4;
    assert!(matches!(decode_reply(&bytes), Err(CodecError::Profile)));
}

#[test]
fn unset_limits_travel_as_zero() {
    let Reply::Partitions(mut partitions) = replies().swap_remove(2) else {
        unreachable!()
    };
    partitions.rows.truncate(1);
    let log = partitions.rows[0].log.as_mut().unwrap();
    log.retention_age_millis = None;
    log.retention_bytes = None;
    log.segments = 0;
    log.segment_bytes = 0;
    log.dedup_entries = 0;
    log.dedup_limit = None;
    let reply = Reply::Partitions(partitions);
    let bytes = encode_reply(1, &reply).unwrap();
    assert_eq!(decode_reply(&bytes).unwrap(), (1, reply));
}

#[test]
fn delete_group_requests_reject_truncation_and_long_names() {
    let request = Request::DeleteGroup {
        topic: "orders".into(),
        name: "billing".into(),
    };
    let bytes = encode_request(7, &request).unwrap();
    for end in 9..bytes.len() {
        assert!(decode_request(&bytes[..end]).is_err(), "{end}");
    }
    let long = Request::DeleteGroup {
        topic: "orders".into(),
        name: "n".repeat(usize::from(u16::MAX) + 1),
    };
    assert!(encode_request(7, &long).is_err());
}

#[test]
fn unknown_log_levels_are_rejected() {
    let reply = Reply::Logs(vec![LogEntry {
        uptime_ms: 1,
        level: LogLevel::Warn,
        thread: String::new(),
        message: String::new(),
    }]);
    let mut bytes = encode_reply(1, &reply).unwrap();
    // Kind, ID, count, uptime, then the level.
    bytes[21] = 3;
    assert!(matches!(decode_reply(&bytes), Err(CodecError::Profile)));
}

#[test]
fn unknown_deletion_flags_are_rejected() {
    let mut bytes = encode_reply(1, &Reply::GroupDeleted(None)).unwrap();
    bytes[9] = 2;
    assert!(matches!(decode_reply(&bytes), Err(CodecError::Profile)));
}

#[test]
fn topic_requests_and_rows_reject_truncation_and_unknown_states() {
    let create = Request::CreateTopic(NewTopic {
        name: "created".into(),
        partitions: 3,
        policy: policy(),
    });
    let topic = TopicId::from_bytes([9; 16]);
    let retain = Request::SetRetention {
        topic,
        age_secs: Some(60),
        bytes: Some(0),
    };
    let grow = Request::AddPartitions {
        topic,
        partitions: 12,
    };
    for request in [create, Request::DeleteTopic(topic), retain, grow] {
        let bytes = encode_request(1, &request).unwrap();
        for end in 0..bytes.len() {
            assert!(decode_request(&bytes[..end]).is_err(), "{end}");
        }
    }
    let topics = Topics {
        revision: 1,
        max_topics: 1,
        max_partitions: 1,
        rows: vec![TopicRow {
            id: TopicId::from_bytes([9; 16]),
            name: "t".into(),
            partitions: 1,
            origin: TopicOrigin::Created,
            state: TopicState::Deleting,
            policy: policy(),
        }],
    };
    let bytes = encode_reply(1, &Reply::Topics(topics)).unwrap();
    // After the reply header, the three counts, the row count, the ID, the
    // name and the partition count come the origin and the state.
    let origin = 9 + 16 + 4 + 16 + 3 + 4;
    for (at, value) in [(origin, 2), (origin + 1, 3)] {
        let mut unknown = bytes.clone();
        unknown[at] = value;
        assert!(matches!(decode_reply(&unknown), Err(CodecError::Profile)));
    }
}

/// `doc/PROTOCOL.md` names the value of each state.
#[test]
fn a_partition_row_says_what_its_copy_waits_for() {
    use PartitionState::CatchingUp;
    let states = [
        PartitionState::Local,
        PartitionState::Normal,
        PartitionState::Electing,
        CatchingUp(None),
        CatchingUp(Some(CheckpointWait::Room)),
        CatchingUp(Some(CheckpointWait::Memory)),
        CatchingUp(Some(CheckpointWait::Unfit)),
    ];
    let row = |state| PartitionStatus {
        group: GroupId::from_bytes([6; 16]),
        state,
        ready: false,
        disk_pending: false,
        view: 0,
        leader: None,
        accepted: 0,
        committed: 0,
        applied: 0,
        pending_operations: 0,
        pending_body_bytes: 0,
        reclaimed_bytes: 0,
        written: 0,
        durable: 0,
        leader_commit: 0,
        followers: Vec::new(),
        log: None,
    };
    let reply = |state| {
        Reply::Partitions(Partitions {
            uptime_ms: 1,
            missing_shards: 0,
            topics: 0,
            replacing: false,
            rows: vec![row(state)],
        })
    };
    for (value, state) in (0u8..).zip(states) {
        let mut encoded = encode_reply(7, &reply(state)).unwrap();
        assert_eq!(decode_reply(&encoded).unwrap(), (7, reply(state)));
        let group = encoded.windows(16).position(|bytes| bytes == [6; 16]);
        let at = group.unwrap() + 16;
        assert_eq!(encoded[at], value);
        encoded[at] = states.len() as u8;
        assert!(decode_reply(&encoded).is_err());
    }
}
