//! Requests and replies of the admin console.

use super::{Examples, node};
use ozzy::admin::*;
use ozzy_proto::{
    ConsumerGroupId, ConsumerMemberId, GroupId, Offset, TopicId,
    access::{Password, Principal, PublicKey, ScramKeys},
    admin::{decode_reply, decode_request, encode_reply, encode_request},
    data::CodecError,
    group::Start,
};
use std::num::NonZeroU64;

pub(super) fn add(all: &mut Examples) {
    let mut kinds = Vec::new();
    for (what, request) in requests() {
        let bytes = encode_request(7, &request).unwrap();
        assert_eq!(decode_request(&bytes).unwrap(), (7, request.clone()));
        kinds.push(bytes[0]);
        all.add(format!("admin {}", name(&request, what)), bytes);
    }
    let mut answers = Vec::new();
    for (what, reply) in replies() {
        let bytes = encode_reply(7, &reply).unwrap();
        assert_eq!(decode_reply(&bytes).unwrap(), (7, reply.clone()));
        answers.push(bytes[0]);
        all.add(format!("admin reply {}", name(&reply, what)), bytes);
    }
    for kind in 0..=u8::MAX {
        let bytes = [&[kind][..], &7_u64.to_be_bytes()].concat();
        let known = |failed: Option<CodecError>| failed != Some(CodecError::Command);
        if known(decode_request(&bytes).err()) {
            assert!(kinds.contains(&kind), "add an example of request {kind}");
        }
        if known(decode_reply(&bytes).err()) {
            assert!(answers.contains(&kind), "add an example of reply {kind}");
        }
    }
}

/// The name of the variant, then `what` is special about it.
fn name(value: &impl std::fmt::Debug, what: &str) -> String {
    let shown = format!("{value:?}");
    let variant = shown.split(|c: char| !c.is_alphanumeric()).next();
    format!("{} {what}", variant.unwrap()).trim_end().to_owned()
}

fn topic() -> TopicId {
    TopicId::from_bytes([0xb1; 16])
}

fn group() -> ConsumerGroupId {
    ConsumerGroupId::from_bytes([0xb2; 16])
}

fn policy() -> TopicPolicy {
    TopicPolicy {
        retention_age_secs: 1,
        retention_bytes: 2,
        dedup_window_millis: 3,
        dedup_entries: 4,
        dedup_bytes: 5,
        delay_secs: 6,
        delay_entries: 7,
    }
}

pub(super) fn principal() -> Principal {
    Principal {
        name: "billing".into(),
        password: Some(Box::new(Password {
            salt: [1; 16],
            iterations: 4096,
            sha256: ScramKeys {
                stored: [2; 32],
                server: [3; 32],
            },
            sha512: ScramKeys {
                stored: [4; 64],
                server: [5; 64],
            },
        })),
        groups: vec!["billing-*".parse().unwrap()],
        gateway: true,
        keys: vec![PublicKey::from_bytes([6; 32]).unwrap()],
        read: vec!["invoices.*".parse().unwrap()],
        write: vec!["orders".parse().unwrap()],
        manage: vec!["*".parse().unwrap()],
        observe: true,
    }
}

fn requests() -> Vec<(&'static str, Request)> {
    let reset = |partition, to| Request::ResetGroup {
        topic: "orders".into(),
        name: "billing".into(),
        partition,
        to,
    };
    vec![
        ("", Request::Broker),
        ("", Request::Counters),
        ("", Request::Partitions),
        ("", Request::Connections),
        ("", Request::Clients),
        ("", Request::Devices),
        ("", Request::Logs),
        ("", Request::Topics),
        ("", Request::Principals),
        ("", Request::ResetPrincipals),
        ("", Request::Version),
        (
            "",
            Request::DeleteGroup {
                topic: "orders".into(),
                name: "billing".into(),
            },
        ),
        (
            "",
            Request::CreateTopic(NewTopic {
                name: "orders".into(),
                partitions: 3,
                policy: policy(),
            }),
        ),
        ("", Request::DeleteTopic(topic())),
        (
            "",
            Request::SetPrincipal {
                principal: principal(),
                replaces: Some(8),
            },
        ),
        (
            "",
            Request::RemovePrincipal {
                name: "billing".into(),
                replaces: 8,
            },
        ),
        (
            "",
            Request::MoveLeader {
                group: GroupId::from_bytes([0xb3; 16]),
                to: node(2),
            },
        ),
        (
            "",
            Request::SetRetention {
                topic: topic(),
                age_secs: Some(60),
                bytes: None,
            },
        ),
        (
            "",
            Request::AddPartitions {
                topic: topic(),
                partitions: 12,
            },
        ),
        ("earliest", reset(None, Start::Earliest)),
        ("latest", reset(None, Start::Latest)),
        ("offset", reset(Some(3), Start::Offset(Offset::new(9)))),
    ]
}

fn replies() -> Vec<(&'static str, Reply)> {
    let refused = |kind| Reply::refused(kind, "why");
    vec![
        ("failed", refused(RefusalKind::Failed)),
        ("busy", refused(RefusalKind::Busy)),
        ("invalid", refused(RefusalKind::Invalid)),
        ("not allowed", refused(RefusalKind::NotAllowed)),
        ("unknown", refused(RefusalKind::Unknown)),
        ("exists", refused(RefusalKind::Exists)),
        ("full", refused(RefusalKind::Full)),
        (
            "",
            Reply::Broker(Broker {
                name: "b1".into(),
                id: node(1),
                pid: 1,
                uptime_ms: 2,
                max_clients: 3,
                shards: 4,
                keys: true,
                brokers: vec![("b1".into(), node(1))],
                partitions: vec![PartitionName {
                    group: GroupId::from_bytes([0xb3; 16]),
                    topic: "orders".into(),
                    partition: 5,
                    shard: 6,
                }],
            }),
        ),
        (
            "",
            Reply::Counters(Counters {
                uptime_ms: 1,
                events: vec![
                    ("io_sync".into(), EventKind::Count),
                    ("peak".into(), EventKind::Peak),
                ],
                totals: vec![2, 3],
                threads: vec![("ozzy/shard/0".into(), vec![4, 5])],
            }),
        ),
        ("", partitions()),
        (
            "",
            Reply::Connections(Connections {
                brokers: vec![(node(1), true)],
                clients: 2,
                clock_paused: true,
                clock_offsets: vec![(node(1), -3)],
            }),
        ),
        (
            "",
            Reply::Clients(vec![ClientRow {
                node: node(7),
                holder: Some("principal billing".into()),
                address: Some("2001:db8::7".parse().unwrap()),
                connected_ms: 1,
                produces: true,
                consumes: false,
            }]),
        ),
        (
            "",
            Reply::Devices(vec![DeviceRow {
                name: "ssd".into(),
                root: "/data".into(),
                shards: vec![1],
                space: Some(Space {
                    total: 2,
                    available: 1,
                }),
            }]),
        ),
        (
            "",
            Reply::Logs(vec![LogEntry {
                uptime_ms: 1,
                level: LogLevel::Warn,
                thread: "ozzy/admin".into(),
                message: "text".into(),
            }]),
        ),
        ("", Reply::GroupDeleted(Some(group()))),
        ("", Reply::GroupReset(Some(vec![(3, Offset::new(7))]))),
        (
            "",
            Reply::Topics(Topics {
                revision: 1,
                max_topics: 2,
                max_partitions: 3,
                rows: vec![TopicRow {
                    id: topic(),
                    name: "orders".into(),
                    partitions: 4,
                    origin: TopicOrigin::Created,
                    state: TopicState::Deleting,
                    policy: policy(),
                }],
            }),
        ),
        ("", Reply::TopicCreated(topic())),
        ("", Reply::TopicDeleted { live: true }),
        (
            "",
            Reply::Principals(vec![PrincipalRow {
                version: 8,
                principal: principal(),
            }]),
        ),
        ("", Reply::PrincipalSet),
        ("", Reply::PrincipalRemoved),
        ("", Reply::PrincipalsReset),
        ("", Reply::LeaderMoving),
        ("", Reply::RetentionSet),
        ("", Reply::PartitionsAdded),
        (
            "",
            Reply::Version {
                protocol: 1,
                release: "1.2.3".into(),
            },
        ),
    ]
}

fn partitions() -> Reply {
    Reply::Partitions(Partitions {
        uptime_ms: 1,
        missing_shards: 2,
        topics: 3,
        replacing: true,
        rows: vec![PartitionStatus {
            group: GroupId::from_bytes([0xb3; 16]),
            state: PartitionState::Normal,
            ready: true,
            disk_pending: false,
            view: 1,
            leader: Some(node(1)),
            accepted: 2,
            committed: 3,
            applied: 4,
            pending_operations: 5,
            pending_body_bytes: 6,
            reclaimed_bytes: 7,
            written: 8,
            durable: 9,
            leader_commit: 10,
            followers: vec![(node(2), 11)],
            log: Some(PartitionLog {
                first_offset: 12,
                next_offset: 13,
                producers: 14,
                retention_age_millis: NonZeroU64::new(15),
                retention_bytes: NonZeroU64::new(16),
                policy_revision: 17,
                segments: 18,
                segment_bytes: 19,
                damaged_segments: 20,
                dedup_entries: 21,
                dedup_limit: NonZeroU64::new(22),
                groups: vec![GroupStatus {
                    id: group(),
                    name: "billing".into(),
                    revision: 23,
                    members: vec![(ConsumerMemberId::from_bytes([0xb4; 16]), node(7))],
                }],
                cursors: vec![GroupCursor {
                    group: group(),
                    member: Some(ConsumerMemberId::from_bytes([0xb4; 16])),
                    offset: Some(24),
                }],
            }),
        }],
    })
}
