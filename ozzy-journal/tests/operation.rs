#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

use std::num::NonZeroU64;

#[path = "operation/dedup_policy.rs"]
mod dedup_policy;
#[path = "operation/group.rs"]
mod group;
#[path = "operation/resolved.rs"]
mod resolved;
#[path = "operation/validation.rs"]
mod validation;
#[path = "operation/watermark.rs"]
mod watermark;
#[path = "operation/wire.rs"]
mod wire;

use ozzy_journal::operation::{
    Append, AppendBatch, AppendRecord, Assign, Barrier, Carry, CreatePartition, HeldPosition,
    OpenProducer, OperationBody, OperationCodecError, OperationKind, OperationLimits,
    PartitionPolicy, ProducerResultFloor, Progress, ProgressAssignment, ProgressOwner,
    RELEASE_FRAME_BYTES, Release, ReleaseKey, RetentionPolicy, RetireProducer, Schedule, Trim,
    append_operation_body, decode_operation_body, encode_operation_body, encoded_record_bytes,
};
use ozzy_proto::{
    ConsumerGroupId, ConsumerMemberId, MessageId, Offset, OperationId, OwnerEpoch, PartitionId,
    PartitionIncarnation, ProducerEpoch, ProducerId, ProducerSequence, SubscriptionId,
};

const FIXTURES: [&str; 13] = [
    concat!(
        "10101010101010101010101010101010",
        "0000000673747265616d00000005746f706963",
        "000000070000000000000009",
        "0000000000000000",
        "00000000001b7740",
        "0000000000000011",
        "01030000000000000000ea6000000000000f4240",
    ),
    concat!(
        "10101010101010101010101010101010",
        "20202020202020202020202020202020",
        "0100000000000000080000000000000009",
        "30303030303030303030303030303030",
    ),
    concat!(
        "00000001",
        "10101010101010101010101010101010",
        "0000000000000009",
        "20202020202020202020202020202020",
        "000000000000000900000000000000040000000000000028",
        "0000018bcfe5687b00000002",
        "4141414141414141414141414141414100000003",
        "000000020000000000000001",
        "424242424242424242424242424242420000000100000003",
        "61626378797a",
    ),
    concat!(
        "02",
        "50505050505050505050505050505050",
        "10101010101010101010101010101010",
        "020000000000000007",
        "60606060606060606060606060606060",
        "010000000000000027",
        "0000000000000029",
        "31313131313131313131313131313131",
    ),
    concat!(
        "02",
        "50505050505050505050505050505050",
        "10101010101010101010101010101010",
        "00000000000000070000000000000008",
        "00000000000000090000000000000029",
        "0160606060606060606060606060606060",
        "32323232323232323232323232323232",
    ),
    concat!(
        "10101010101010101010101010101010",
        "00000000000000020000000000000004",
        "0000000000000003000000000000000b",
        "33333333333333333333333333333333",
    ),
    concat!(
        "10101010101010101010101010101010",
        "00000000000000010000000000000002",
        "010100000000000005265c000000000000000000",
        "34343434343434343434343434343434",
    ),
    "35353535353535353535353535353535",
    concat!(
        "10101010101010101010101010101010",
        "20202020202020202020202020202020",
        "000000000000000900000000000000020000000000000004",
        "36363636363636363636363636363636",
    ),
    concat!(
        "10101010101010101010101010101010",
        "20202020202020202020202020202020",
        "00000000000000090000000000000004",
    ),
    concat!(
        "00000001",
        "10101010101010101010101010101010",
        "0000000000000009",
        "20202020202020202020202020202020",
        "000000000000000900000000000000040000000000000000",
        "0000018bcfe5687b80000002",
        "4343434343434343434343434343434344444444444444444444444444444444",
        "0201646566",
        "000000000000000c",
        "0000018bcfe652db0000018bcfe56800",
    ),
    concat!(
        "00000001",
        "10101010101010101010101010101010",
        "0000000000000009",
        "00000000000000000000000000000000",
        "00000000000000000000000000000000000000000000002a",
        "0000018bcfe652db80000001",
        "43434343434343434343434343434343",
        "026465",
        "0000018bcfe652db000000000000000c",
    ),
    concat!(
        "00000001",
        "10101010101010101010101010101010",
        "0000000000000009",
        "00000000000000000000000000000000",
        "000000000000000000000000000000000000000000000000",
        "0000018bcfe73d3b80000001",
        "44444444444444444444444444444444",
        "0166",
        "000000000000000700000001",
        "000000000000000900000000",
        "0000018bcfe5687b000000000000000d",
    ),
];

fn bodies() -> Vec<OperationBody<'static>> {
    let partition = PartitionIncarnation::from_bytes([0x10; 16]);
    let producer = ProducerId::from_bytes([0x20; 16]);
    vec![
        OperationBody::CreatePartition(CreatePartition {
            partition,
            stream: "stream",
            topic: "topic",
            partition_id: PartitionId::new(7),
            owner_epoch: OwnerEpoch::new(9),
            policy_revision: NonZeroU64::new(17),
            delay_max_millis: NonZeroU64::new(1_800_000),
            dedup_window_millis: None,
            retention: RetentionPolicy {
                max_age_millis: NonZeroU64::new(60_000),
                max_bytes: NonZeroU64::new(1_000_000),
            },
        }),
        OperationBody::OpenProducer(OpenProducer {
            partition,
            producer_id: producer,
            expected_epoch: Some(ProducerEpoch::new(8)),
            new_epoch: ProducerEpoch::new(9),
            operation_id: OperationId::from_bytes([0x30; 16]),
        }),
        OperationBody::Append(Append {
            batches: vec![AppendBatch {
                partition,
                owner_epoch: OwnerEpoch::new(9),
                producer_id: producer,
                producer_epoch: ProducerEpoch::new(9),
                first_sequence: ProducerSequence::new(4),
                first_offset: Offset::new(40),
                append_timestamp_millis: 1_700_000_000_123,
                records: vec![
                    AppendRecord {
                        encoding: ozzy_proto::data::Encoding::Raw,
                        message_id: MessageId::from_bytes([0x41; 16]),
                        parts: vec![b"ab".as_slice(), b"".as_slice(), b"c".as_slice()].into(),
                    },
                    AppendRecord {
                        encoding: ozzy_proto::data::Encoding::Raw,
                        message_id: MessageId::from_bytes([0x42; 16]),
                        parts: vec![b"xyz".as_slice()].into(),
                    },
                ]
                .into(),
            }],
        }),
        OperationBody::Progress(Progress {
            owner: ProgressOwner::ConsumerGroup(ConsumerGroupId::from_bytes([0x50; 16])),
            partition,
            assignment: Some(ProgressAssignment {
                epoch: 7,
                member: ConsumerMemberId::from_bytes([0x60; 16]),
            }),
            expected_progress: Some(Offset::new(39)),
            new_progress: Offset::new(41),
            operation_id: OperationId::from_bytes([0x31; 16]),
        }),
        OperationBody::Assign(Assign {
            consumer_group_id: ConsumerGroupId::from_bytes([0x50; 16]),
            partition,
            expected_assignment_epoch: 7,
            new_assignment_epoch: 8,
            plan_revision: 9,
            resume_cursor: Offset::new(41),
            new_member: Some(ConsumerMemberId::from_bytes([0x60; 16])),
            operation_id: OperationId::from_bytes([0x32; 16]),
            reset: false,
        }),
        OperationBody::Trim(Trim {
            partition,
            expected_floor: Offset::new(2),
            new_floor: Offset::new(4),
            expected_operation_floor: 3,
            new_operation_floor: 11,
            operation_id: OperationId::from_bytes([0x33; 16]),
        }),
        OperationBody::PartitionPolicy(PartitionPolicy {
            partition,
            expected_revision: 1,
            new_revision: 2,
            retention: RetentionPolicy {
                max_age_millis: NonZeroU64::new(86_400_000),
                max_bytes: None,
            },
            operation_id: OperationId::from_bytes([0x34; 16]),
        }),
        OperationBody::Barrier(Barrier {
            operation_id: OperationId::from_bytes([0x35; 16]),
        }),
        OperationBody::ProducerResultFloor(ProducerResultFloor {
            partition,
            producer_id: producer,
            producer_epoch: ProducerEpoch::new(9),
            expected_floor: ProducerSequence::new(2),
            new_floor: ProducerSequence::new(4),
            operation_id: OperationId::from_bytes([0x36; 16]),
        }),
        OperationBody::RetireProducer(RetireProducer {
            partition,
            producer_id: producer,
            producer_epoch: ProducerEpoch::new(9),
            next_sequence: ProducerSequence::new(4),
        }),
        OperationBody::Schedule(Schedule {
            batch: AppendBatch {
                partition,
                owner_epoch: OwnerEpoch::new(9),
                producer_id: producer,
                producer_epoch: ProducerEpoch::new(9),
                first_sequence: ProducerSequence::new(4),
                first_offset: Offset::ZERO,
                append_timestamp_millis: 1_700_000_000_123,
                records: vec![
                    AppendRecord {
                        encoding: ozzy_proto::data::Encoding::Raw,
                        message_id: MessageId::from_bytes([0x43; 16]),
                        parts: vec![b"de".as_slice()].into(),
                    },
                    AppendRecord {
                        encoding: ozzy_proto::data::Encoding::Raw,
                        message_id: MessageId::from_bytes([0x44; 16]),
                        parts: vec![b"f".as_slice()].into(),
                    },
                ]
                .into(),
            },
            first_schedule: 12,
            due_millis: vec![1_700_000_060_123, 1_700_000_000_000],
        }),
        OperationBody::Release(Release {
            batch: AppendBatch {
                partition,
                owner_epoch: OwnerEpoch::new(9),
                producer_id: ProducerId::from_bytes([0; 16]),
                producer_epoch: ProducerEpoch::new(0),
                first_sequence: ProducerSequence::ZERO,
                first_offset: Offset::new(42),
                append_timestamp_millis: 1_700_000_060_123,
                records: vec![AppendRecord {
                    encoding: ozzy_proto::data::Encoding::Raw,
                    message_id: MessageId::from_bytes([0x43; 16]),
                    parts: vec![b"de".as_slice()].into(),
                }]
                .into(),
            },
            through: ReleaseKey {
                millis: 1_700_000_060_123,
                schedule: 12,
            },
        }),
        OperationBody::Carry(Carry {
            batch: AppendBatch {
                partition,
                owner_epoch: OwnerEpoch::new(9),
                producer_id: ProducerId::from_bytes([0; 16]),
                producer_epoch: ProducerEpoch::new(0),
                first_sequence: ProducerSequence::ZERO,
                first_offset: Offset::ZERO,
                append_timestamp_millis: 1_700_000_120_123,
                records: vec![AppendRecord {
                    encoding: ozzy_proto::data::Encoding::Raw,
                    message_id: MessageId::from_bytes([0x44; 16]),
                    parts: vec![b"f".as_slice()].into(),
                }]
                .into(),
            },
            from: HeldPosition {
                operation: 7,
                index: 1,
            },
            through: HeldPosition {
                operation: 9,
                index: 0,
            },
            keys: vec![ReleaseKey {
                millis: 1_700_000_000_123,
                schedule: 13,
            }],
        }),
    ]
}

fn unhex(input: &str) -> Vec<u8> {
    assert!(input.len().is_multiple_of(2));
    input
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            let high = (pair[0] as char).to_digit(16).unwrap() as u8;
            let low = (pair[1] as char).to_digit(16).unwrap() as u8;
            high << 4 | low
        })
        .collect()
}

#[test]
fn every_operation_matches_frozen_bytes_and_round_trips() {
    let bodies = bodies();
    for (body, fixture) in bodies.iter().zip(FIXTURES) {
        let fixture = unhex(fixture);
        assert_eq!(
            encode_operation_body(body, OperationLimits::default()).unwrap(),
            fixture,
            "{:?} encoding changed",
            body.kind()
        );
        let decoded =
            decode_operation_body(body.kind(), &fixture, OperationLimits::default()).unwrap();
        assert_eq!(decoded.kind(), body.kind());
        assert_eq!(
            decoded.operation_id().is_some(),
            body.kind().has_operation_id()
        );
        assert_eq!(
            encode_operation_body(&decoded, OperationLimits::default()).unwrap(),
            fixture
        );
        drop(decoded);
        for length in 0..fixture.len() {
            assert!(
                decode_operation_body(body.kind(), &fixture[..length], OperationLimits::default(),)
                    .is_err(),
                "{:?} accepted {length} truncated bytes",
                body.kind()
            );
        }
    }
}

#[test]
fn assignment_rejects_the_previous_body_format() {
    let current = unhex(FIXTURES[4]);
    assert_eq!(current.len(), 98);
    let mut old = current[1..49].to_vec();
    old.extend_from_slice(&current[65..]);
    assert_eq!(
        decode_operation_body(OperationKind::Assign, &old, OperationLimits::default()),
        Err(OperationCodecError::UnsupportedAssignmentFormat(0x50))
    );
    for tag in [0, 1, 3, u8::MAX] {
        let mut unsupported = current.clone();
        unsupported[0] = tag;
        assert_eq!(
            decode_operation_body(
                OperationKind::Assign,
                &unsupported,
                OperationLimits::default()
            ),
            Err(OperationCodecError::UnsupportedAssignmentFormat(tag))
        );
    }
}

#[test]
fn a_reset_assignment_names_no_member() {
    let mut bodies = bodies().into_iter();
    let assign = bodies.find_map(|body| match body {
        OperationBody::Assign(assign) => Some(assign),
        _ => None,
    });
    let reset = Assign {
        new_member: None,
        reset: true,
        ..assign.unwrap()
    };
    let limits = OperationLimits::default();
    let bytes = encode_operation_body(&OperationBody::Assign(reset), limits).unwrap();
    // The tag of the member, before the operation ID.
    let tag = bytes.len() - 17;
    assert_eq!(bytes[tag], 2);
    let decoded = decode_operation_body(OperationKind::Assign, &bytes, limits);
    assert_eq!(decoded.unwrap(), OperationBody::Assign(reset));
    let mut unknown = bytes;
    unknown[tag] = 3;
    assert_eq!(
        decode_operation_body(OperationKind::Assign, &unknown, limits),
        Err(OperationCodecError::InvalidOptionTag(3))
    );
    let named = OperationBody::Assign(Assign {
        new_member: Some(ConsumerMemberId::from_bytes([1; 16])),
        ..reset
    });
    assert_eq!(
        encode_operation_body(&named, limits),
        Err(OperationCodecError::ResetNamesMember)
    );
}

#[test]
fn operation_bodies_append_to_a_reusable_arena() {
    let bodies = bodies();
    let mut arena = Vec::with_capacity(4_096);
    arena.extend_from_slice(b"prefix");

    let first = append_operation_body(&mut arena, &bodies[0], OperationLimits::default()).unwrap();
    let second = append_operation_body(&mut arena, &bodies[1], OperationLimits::default()).unwrap();

    assert_eq!(&arena[..first.start], b"prefix");
    assert_eq!(&arena[first], unhex(FIXTURES[0]));
    assert_eq!(&arena[second], unhex(FIXTURES[1]));

    // Whichever limit an operation passes, it leaves the arena as it was.
    let stable = arena.clone();
    let defaults = OperationLimits::default();
    for limits in [
        OperationLimits {
            max_records: 1,
            ..defaults
        },
        OperationLimits {
            max_parts: 3,
            ..defaults
        },
        OperationLimits {
            max_payload_bytes: 4,
            ..defaults
        },
        OperationLimits {
            max_body_bytes: unhex(FIXTURES[2]).len() - 1,
            ..defaults
        },
    ] {
        assert!(matches!(
            append_operation_body(&mut arena, &bodies[2], limits),
            Err(OperationCodecError::LimitExceeded { .. })
        ));
        assert_eq!(arena, stable);
    }
}

#[test]
fn append_limits_apply_to_encoding_and_decoding() {
    let body = bodies().remove(2);
    let fixture = unhex(FIXTURES[2]);
    let limits = OperationLimits {
        max_records: 1,
        ..OperationLimits::default()
    };
    assert!(matches!(
        encode_operation_body(&body, limits),
        Err(OperationCodecError::LimitExceeded {
            kind: "append record count",
            ..
        })
    ));
    assert!(matches!(
        decode_operation_body(OperationKind::Append, &fixture, limits),
        Err(OperationCodecError::LimitExceeded {
            kind: "append record count",
            ..
        })
    ));
}

#[test]
fn progress_owner_and_assignment_epoch_must_agree() {
    let progress = OperationBody::Progress(Progress {
        owner: ProgressOwner::Subscription(SubscriptionId::from_bytes([1; 16])),
        partition: PartitionIncarnation::from_bytes([2; 16]),
        assignment: Some(ProgressAssignment {
            epoch: 1,
            member: ConsumerMemberId::from_bytes([0x60; 16]),
        }),
        expected_progress: None,
        new_progress: Offset::ZERO,
        operation_id: OperationId::from_bytes([3; 16]),
    });
    assert_eq!(
        encode_operation_body(&progress, OperationLimits::default()),
        Err(OperationCodecError::UnexpectedProgressAssignment)
    );
}

#[test]
fn group_progress_rejects_the_epoch_only_format_and_missing_assignment() {
    let mut bytes = unhex(FIXTURES[3]);
    // Owner tag and ID plus partition ID precede the assignment tag.
    assert_eq!(bytes[33], 2);
    bytes[33] = 1;
    assert_eq!(
        decode_operation_body(OperationKind::Progress, &bytes, OperationLimits::default()),
        Err(OperationCodecError::InvalidOptionTag(1))
    );
    bytes[33] = 0;
    assert_eq!(
        decode_operation_body(OperationKind::Progress, &bytes, OperationLimits::default()),
        Err(OperationCodecError::MissingProgressAssignment)
    );
}

#[test]
fn body_decoder_rejects_trailing_bytes_and_unknown_kinds() {
    let mut fixture = unhex(FIXTURES[7]);
    fixture.push(0);
    assert_eq!(
        decode_operation_body(OperationKind::Barrier, &fixture, OperationLimits::default()),
        Err(OperationCodecError::TrailingBytes(1))
    );
    assert_eq!(
        OperationKind::try_from(u16::MAX),
        Err(OperationCodecError::UnsupportedOperationKind(u16::MAX))
    );
}

#[test]
fn release_body_is_its_frame_plus_each_record_size() {
    use ozzy_proto::data::Encoding;
    static LONG: [u8; 300] = [7; 300];
    let bodies = bodies();
    let [.., OperationBody::Release(release), _] = bodies.as_slice() else {
        unreachable!()
    };
    let long = &LONG;
    let records = [
        (Encoding::Raw, vec![long.as_slice()]),
        (
            Encoding::Raw,
            vec![b"ab".as_slice(), long.as_slice(), b"c".as_slice()],
        ),
        (Encoding::Lz4 { decoded_bytes: 900 }, vec![long.as_slice()]),
    ];
    for count in 1..=records.len() {
        let mut release = release.clone();
        release.batch.records = records[..count]
            .iter()
            .map(|(encoding, parts)| AppendRecord {
                encoding: *encoding,
                message_id: MessageId::from_bytes([0x43; 16]),
                parts: parts.iter().copied().collect(),
            })
            .collect::<Vec<_>>()
            .into();
        let body =
            encode_operation_body(&OperationBody::Release(release), OperationLimits::default())
                .unwrap();
        let sizes = records[..count]
            .iter()
            .map(|(encoding, parts)| encoded_record_bytes(*encoding, parts.iter().copied()))
            .sum::<usize>();
        assert_eq!(body.len(), RELEASE_FRAME_BYTES + sizes, "{count} records");
    }
    // Tiny records take fewer bytes than the general layout.
    let body = encode_operation_body(
        &OperationBody::Release(release.clone()),
        OperationLimits::default(),
    )
    .unwrap();
    assert!(
        body.len() < RELEASE_FRAME_BYTES + encoded_record_bytes(Encoding::Raw, [b"de".as_slice()])
    );
}

#[test]
fn schedule_and_release_need_one_nonempty_batch_and_matching_due_times() {
    let limits = OperationLimits::default();
    let bodies = bodies();
    let [
        ..,
        OperationBody::Schedule(schedule),
        OperationBody::Release(release),
        _,
    ] = bodies.as_slice()
    else {
        unreachable!()
    };
    let mut short = schedule.clone();
    short.due_millis.pop();
    assert_eq!(
        encode_operation_body(&OperationBody::Schedule(short), limits),
        Err(OperationCodecError::InvalidSchedule)
    );
    let mut empty = release.clone();
    empty.batch.records = Vec::<AppendRecord<'_>>::new().into();
    assert_eq!(
        encode_operation_body(&OperationBody::Release(empty), limits),
        Err(OperationCodecError::InvalidSchedule)
    );
    let mut overflow = schedule.clone();
    overflow.first_schedule = u64::MAX;
    assert_eq!(
        encode_operation_body(&OperationBody::Schedule(overflow), limits),
        Err(OperationCodecError::AppendPositionOverflow)
    );
    // A second batch makes the body invalid.
    let mut bytes =
        encode_operation_body(&OperationBody::Release(release.clone()), limits).unwrap();
    bytes[..4].copy_from_slice(&2_u32.to_be_bytes());
    assert_eq!(
        decode_operation_body(OperationKind::Release, &bytes, limits),
        Err(OperationCodecError::InvalidSchedule)
    );
}

#[test]
fn carry_may_be_empty_but_needs_one_batch_and_a_key_per_record() {
    let limits = OperationLimits::default();
    let bodies = bodies();
    let Some(OperationBody::Carry(carry)) = bodies.last() else {
        unreachable!()
    };
    let mut empty = carry.clone();
    empty.batch.records = Vec::<AppendRecord<'_>>::new().into();
    empty.keys.clear();
    let bytes = encode_operation_body(&OperationBody::Carry(empty), limits).unwrap();
    let Ok(OperationBody::Carry(decoded)) =
        decode_operation_body(OperationKind::Carry, &bytes, limits)
    else {
        panic!("an empty carry decodes")
    };
    assert!(decoded.batch.records.is_empty() && decoded.keys.is_empty());
    assert_eq!((decoded.from, decoded.through), (carry.from, carry.through));
    let view = ozzy_journal::operation::decode_carry_batch(&bytes, limits).unwrap();
    assert_eq!(view.summary.record_count, 0);
    assert_eq!(view.append_timestamp_millis, 1_700_000_120_123);
    let mut short = carry.clone();
    short.keys.clear();
    assert_eq!(
        encode_operation_body(&OperationBody::Carry(short), limits),
        Err(OperationCodecError::InvalidSchedule)
    );
    let mut bytes = encode_operation_body(&OperationBody::Carry(carry.clone()), limits).unwrap();
    bytes[..4].copy_from_slice(&2_u32.to_be_bytes());
    assert_eq!(
        decode_operation_body(OperationKind::Carry, &bytes, limits),
        Err(OperationCodecError::InvalidSchedule)
    );
}
