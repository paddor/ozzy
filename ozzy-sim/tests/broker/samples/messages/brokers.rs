//! What brokers send each other, and what they read in each other's logs.

use super::{Examples, node, request_id, session};
use ozzy_config::{
    CatalogEntry, LogSizes, RecordedTopic, RetentionChange, TopicDeduplication, TopicDelay,
    TopicRetention, TopicRoom,
};
use ozzy_journal::operation::{
    Append, AppendBatch, AppendRecord, AppendResults, Assign, Barrier, CanonicalOperation, Carry,
    CreatePartition, DedupWatermark, GroupDelete, GroupMember, GroupPlan, GroupTarget,
    HeldPosition, OpenProducer, OperationBody, OperationKind, OperationLimits, PartitionPolicy,
    ProducerResultFloor, Progress, ProgressAssignment, ProgressOwner, Release, ReleaseKey,
    ResolvedAppend, RetentionPolicy, RetireProducer, RetryFingerprint, Schedule, Trim,
    canonical_body_digest, encode_operation_body,
};
use ozzy_proto::{
    ConsumerGroupId, ConsumerMemberId, Envelope, EnvelopeLimits, GroupId, MessageId, Offset,
    Opcode, OperationId, OwnerEpoch, PartitionId, PartitionIncarnation, ProducerEpoch, ProducerId,
    ProducerSequence, SubscriptionId,
    append::{AppendDisposition, AppendOutcome},
    beat::{self, ShardEpoch},
    clock, group,
};
use ozzy_replication::{
    Commit, Configuration, Digest, DoViewChange, FrozenLog, JournalGeneration, LogSource, OpNumber,
    Prefix, PrepareOk, Scope, StartView, StartViewChange,
    flow::{Channel, ReceiveEpoch, Report},
    recovery::{CheckpointAnchor, RecoveryLog, RecoveryResponse},
    wire::*,
};
use std::num::{NonZeroU32, NonZeroU64};
use uuid::Uuid;

pub(super) fn add(all: &mut Examples) {
    links(all);
    controls(all);
    transfers(all);
    prepares(all);
    operations(all);
    for (name, entry) in catalog() {
        all.add(format!("catalog {name}"), entry.encode().unwrap());
    }
    // A digest of the layout of a partition's state, which a checkpoint names.
    let schema = ozzy_core::state::canonical_state_schema_digest();
    all.add("checkpoint", *schema.as_bytes());
}

fn scope() -> Scope {
    let voters = [node(1), node(2), node(3)];
    let digest = Digest::from_bytes([0xe2; 32]);
    let configuration = Configuration::new(GroupId::from_bytes([0xe1; 16]), 1, digest, voters);
    Scope {
        view: 3,
        ..configuration.unwrap().scope()
    }
}

fn prefix(op: u64) -> Prefix {
    Prefix {
        op: OpNumber(op),
        digest: Digest::from_bytes([op as u8; 32]),
    }
}

fn links(all: &mut Examples) {
    let envelope = |opcode| Envelope {
        opcode,
        response: false,
        request_id: None,
        sender: node(1),
        session: Some(session()),
    };
    let limits = EnvelopeLimits::default();
    let (header, sample) = clock::encode_sample(envelope(Opcode::ClockSample), 1, limits).unwrap();
    all.message("", header, &sample, &[]);
    let (shard, mut metadata) = (ShardEpoch { shard: 1, epoch: 2 }, Vec::new());
    let header = beat::encode(envelope(Opcode::Beat), &[shard], limits, &mut metadata).unwrap();
    all.message("", header, &metadata, &[]);
}

/// Add a message of brokers without a payload.
fn plain(
    all: &mut Examples,
    what: &str,
    encode: impl FnOnce(&mut [u8]) -> Result<ControlEncoding, WireError>,
) {
    let mut metadata = [0; 512];
    let encoded = encode(&mut metadata).unwrap();
    let metadata = &metadata[..encoded.metadata_bytes];
    all.message(what, encoded.header, metadata, &[]);
}

fn controls(all: &mut Examples) {
    let scope = scope();
    let source = ShardEpoch { shard: 1, epoch: 2 };
    let ack = PrepareOk {
        scope,
        durable: prefix(5),
    };
    let commit = Commit {
        scope,
        committed: prefix(4),
    };
    for control in [
        Control::PrepareOk { ack },
        Control::Commit(commit),
        Control::Rest { commit, source },
        Control::RestOk { ack, source },
        Control::ExitView(scope),
        Control::StartViewChange(StartViewChange { scope }),
        Control::DoViewChange(DoViewChange {
            scope,
            generation: JournalGeneration(6),
            log: FrozenLog {
                last_normal_view: 2,
                accepted: prefix(5),
                committed: prefix(4),
            },
        }),
    ] {
        plain(all, "", |out| {
            encode_control(node(2), session(), control, out)
        });
    }
    // Node 1 leads view 3.
    let start = Control::StartView(StartView {
        scope,
        generation: JournalGeneration(6),
        accepted: prefix(5),
        committed: prefix(4),
    });
    plain(all, "", |out| {
        encode_control(node(1), session(), start, out)
    });
}

fn transfers(all: &mut Examples) {
    let (scope, limits) = (scope(), WireLimits::default());
    let request = RecoveryRequest {
        scope,
        request_id: request_id(),
        nonce: request_id(),
        nonvoting: false,
        newcomer: false,
    };
    for (what, nonvoting, newcomer) in [
        ("voter", false, false),
        ("nonvoting", true, false),
        ("newcomer", true, true),
    ] {
        let request = RecoveryRequest {
            nonvoting,
            newcomer,
            ..request
        };
        plain(all, what, |out| {
            encode_recovery(node(2), session(), request, out, limits)
        });
    }
    let anchor = CheckpointAnchor {
        predecessor: prefix(1),
        position: prefix(2),
        schema: Digest::from_bytes([0xe3; 32]),
        state_digest: Digest::from_bytes([0xe4; 32]),
        state_bytes: 4096,
        chunk_bytes: 1024,
    };
    for (what, sender, log) in [
        ("backup", node(2), None),
        ("primary", node(1), Some(None)),
        ("checkpoint", node(1), Some(Some(anchor))),
    ] {
        let state = RecoveryState {
            request_id: request_id(),
            response: RecoveryResponse {
                scope,
                nonce: request_id(),
                primary: log.map(|checkpoint| RecoveryLog {
                    checkpoint,
                    generation: JournalGeneration(6),
                    accepted: prefix(5),
                    committed: prefix(4),
                }),
            },
        };
        plain(all, what, |out| {
            encode_recovery_state(sender, session(), state, out, limits)
        });
    }
    let source = LogSource {
        voter: node(1),
        generation: JournalGeneration(6),
        accepted: prefix(5),
    };
    let request = CheckpointRequest {
        scope,
        request_id: request_id(),
        nonce: request_id(),
        source,
        offset: 1024,
        max_bytes: 5,
    };
    let message = CheckpointMessage::Request(request);
    plain(all, "", |out| {
        encode_checkpoint(node(2), session(), message, out, limits)
    });
    let chunk = b"state";
    let message = CheckpointMessage::Chunk {
        request,
        bytes: chunk,
    };
    let mut metadata = [0; 512];
    let encoded = encode_checkpoint(node(1), session(), message, &mut metadata, limits).unwrap();
    let metadata = &metadata[..encoded.metadata_bytes];
    all.message("", encoded.header, metadata, chunk);
    for (what, fence) in [
        ("receive", HistoryFence::Receive(epoch())),
        ("fetch", HistoryFence::Fetch(request_id())),
    ] {
        let notice = HistoryRetired {
            scope,
            fence,
            before: prefix(4),
        };
        plain(all, what, |out| {
            encode_history_retired(node(1), session(), notice, out, limits)
        });
    }
    let notice = HistoryPending {
        scope,
        request_id: request_id(),
    };
    plain(all, "", |out| {
        encode_history_pending(node(1), session(), notice, out, limits)
    });
    let probe = FlowProbe {
        scope,
        request_id: request_id(),
        tail: prefix(5),
    };
    plain(all, "", |out| {
        encode_flow_probe(node(1), session(), probe, out, limits)
    });
    let state = FlowState {
        request_id: Some(request_id()),
        report: Report {
            channel: Channel {
                scope,
                epoch: epoch(),
            },
            revision: 7,
            base: prefix(2),
            received: prefix(5),
            received_bytes: 8,
        },
        repair_limit: Some(OpNumber(9)),
    };
    plain(all, "", |out| {
        encode_flow_state(node(2), session(), state, out, limits)
    });
}

fn epoch() -> ReceiveEpoch {
    ReceiveEpoch::new(20).unwrap()
}

/// History from the leader: sent, published, and asked for.
fn prepares(all: &mut Examples) {
    let (scope, limits) = (scope(), WireLimits::default());
    let body = encode_operation_body(
        &OperationBody::Barrier(Barrier {
            operation_id: id(OperationId::from_bytes, 0xf1),
        }),
        OperationLimits::default(),
    )
    .unwrap();
    let operation = Operation::from_verified(
        CanonicalOperation {
            group_id: scope.group_id,
            configuration_epoch: scope.configuration_epoch,
            original_view: scope.view,
            op_number: 1,
            previous_digest: Prefix::GENESIS.digest,
            kind: OperationKind::Barrier,
            body: &body,
        },
        canonical_body_digest(&body),
    );
    let prepare = Prepare {
        scope,
        committed: Prefix::GENESIS,
        operations: &[operation],
    };
    let context = EncodeContext {
        sender: node(1),
        session: session(),
        limits,
    };
    let (mut metadata, mut payload) = ([0; 512], [0; 64]);
    let mut add = |encoded: Result<Encoded, WireError>, metadata: &[u8], payload: &[u8]| {
        let encoded = encoded.unwrap();
        let metadata = &metadata[..encoded.metadata_bytes];
        all.message(
            "",
            encoded.header,
            metadata,
            &payload[..encoded.payload_bytes],
        );
    };
    let encoded = encode_flow_prepare(context, epoch(), prepare, &mut metadata, &mut payload);
    add(encoded, &metadata, &payload);
    let request = FetchOps {
        scope,
        request_id: request_id(),
        source: LogSource {
            voter: node(1),
            generation: JournalGeneration(6),
            accepted: operation.prefix(),
        },
        predecessor: Prefix::GENESIS,
        max_operations: 2,
        max_body_bytes: 1024,
    };
    let encoded = encode_ops(context, request, &[operation], &mut metadata, &mut payload);
    add(encoded, &metadata, &payload);
    let mut template = [0; 512];
    let length = encode_prepare_template(node(1), prepare, &mut template, limits).unwrap();
    let template = (&template[..length], body.len());
    let encoded = encode_publication(node(1), template, Prefix::GENESIS, &mut metadata, limits);
    add(encoded, &metadata, &body);
    all.add("topic of PreparePub", publication_topic(scope.group_id));
    plain(all, "", |out| {
        encode_fetch(node(2), session(), request, out, limits)
    });
}

/// An ID that is this byte sixteen times.
fn id<T>(from: impl Fn([u8; 16]) -> T, byte: u8) -> T {
    from([byte; 16])
}

fn operations(all: &mut Examples) {
    let limits = OperationLimits::default();
    let outcomes = [
        (AppendDisposition::Stored, 40),
        (AppendDisposition::Duplicate, 8),
    ];
    let outcomes = outcomes.map(|(disposition, offset)| AppendOutcome {
        disposition,
        offset: Offset::new(offset),
    });
    let proofs = [RetryFingerprint::from_bytes([0xa1; 32])];
    let results = AppendResults::classified(123, &outcomes, &proofs, limits).unwrap();
    let resolved = OperationBody::ResolvedAppend(ResolvedAppend {
        batch: batch(1),
        results,
    });
    let mut kinds = Vec::new();
    let (records, control, groups) = (of_records(), of_partitions(), of_groups());
    for (what, body) in [vec![("", resolved)], records, control, groups].concat() {
        kinds.push(body.kind());
        let name = format!("operation {:?} {what}", body.kind());
        let bytes = encode_operation_body(&body, limits).unwrap();
        all.add(name.trim_end(), bytes);
    }
    for kind in 0..=u16::MAX {
        if let Ok(kind) = OperationKind::try_from(kind) {
            assert!(kinds.contains(&kind), "add an example of {kind:?}");
        }
    }
}

fn partition() -> PartitionIncarnation {
    id(PartitionIncarnation::from_bytes, 0xf2)
}

fn producer() -> ProducerId {
    id(ProducerId::from_bytes, 0xf3)
}

fn operation_id() -> OperationId {
    id(OperationId::from_bytes, 0xf1)
}

/// This many records, the first with two parts.
fn batch<'a>(records: u8) -> AppendBatch<'a> {
    let record = |index| AppendRecord::<'a> {
        message_id: MessageId::from_bytes([0xc0 + index; 16]),
        parts: if index == 0 {
            vec![b"ab".as_slice(), b"c"].into()
        } else {
            vec![b"def".as_slice()].into()
        },
    };
    AppendBatch {
        partition: partition(),
        owner_epoch: OwnerEpoch::new(9),
        producer_id: producer(),
        producer_epoch: ProducerEpoch::new(3),
        first_sequence: ProducerSequence::new(4),
        first_offset: Offset::new(40),
        append_timestamp_millis: 1_700_000_000_123,
        records: (0..records).map(record).collect::<Vec<_>>().into(),
    }
}

/// A batch the broker writes itself.
fn own_batch<'a>(first_offset: u64) -> AppendBatch<'a> {
    AppendBatch {
        producer_id: id(ProducerId::from_bytes, 0),
        producer_epoch: ProducerEpoch::new(0),
        first_sequence: ProducerSequence::ZERO,
        first_offset: Offset::new(first_offset),
        ..batch(1)
    }
}

type Bodies<'a> = Vec<(&'static str, OperationBody<'a>)>;

fn of_records<'a>() -> Bodies<'a> {
    let key = ReleaseKey {
        millis: 1_700_000_000_123,
        schedule: 12,
    };
    vec![
        (
            "",
            OperationBody::Append(Append {
                batches: vec![batch(2)],
            }),
        ),
        (
            "",
            OperationBody::Schedule(Schedule {
                batch: AppendBatch {
                    first_offset: Offset::ZERO,
                    ..batch(1)
                },
                first_schedule: 12,
                due_millis: vec![1_700_000_060_123],
            }),
        ),
        (
            "",
            OperationBody::Release(Release {
                batch: own_batch(42),
                through: key,
            }),
        ),
        (
            "",
            OperationBody::Carry(Carry {
                batch: own_batch(0),
                from: HeldPosition {
                    operation: 7,
                    index: 1,
                },
                through: HeldPosition {
                    operation: 9,
                    index: 0,
                },
                keys: vec![key],
            }),
        ),
    ]
}

fn of_partitions<'a>() -> Bodies<'a> {
    let retention = RetentionPolicy {
        max_age_millis: NonZeroU64::new(60_000),
        max_bytes: NonZeroU64::new(1_000_000),
    };
    let epoch = ProducerEpoch::new(3);
    vec![
        (
            "",
            OperationBody::CreatePartition(CreatePartition {
                partition: partition(),
                stream: "stream",
                topic: "topic",
                partition_id: PartitionId::new(7),
                owner_epoch: OwnerEpoch::new(9),
                dedup_window_millis: NonZeroU64::new(5),
                delay_max_millis: NonZeroU64::new(6),
                retention,
                policy_revision: NonZeroU64::new(1),
            }),
        ),
        (
            "",
            OperationBody::OpenProducer(OpenProducer {
                partition: partition(),
                producer_id: producer(),
                expected_epoch: Some(ProducerEpoch::new(2)),
                new_epoch: epoch,
                operation_id: operation_id(),
            }),
        ),
        (
            "",
            OperationBody::Trim(Trim {
                partition: partition(),
                expected_floor: Offset::new(2),
                new_floor: Offset::new(4),
                expected_operation_floor: 3,
                new_operation_floor: 11,
                operation_id: operation_id(),
            }),
        ),
        (
            "",
            OperationBody::PartitionPolicy(PartitionPolicy {
                partition: partition(),
                expected_revision: 1,
                new_revision: 2,
                retention,
                operation_id: operation_id(),
            }),
        ),
        (
            "",
            OperationBody::Barrier(Barrier {
                operation_id: operation_id(),
            }),
        ),
        (
            "",
            OperationBody::ProducerResultFloor(ProducerResultFloor {
                partition: partition(),
                producer_id: producer(),
                producer_epoch: epoch,
                expected_floor: ProducerSequence::new(2),
                new_floor: ProducerSequence::new(4),
                operation_id: operation_id(),
            }),
        ),
        (
            "",
            OperationBody::DedupWatermark(DedupWatermark {
                partition: partition(),
                owner_epoch: OwnerEpoch::new(9),
                logical_time: 8,
            }),
        ),
        (
            "",
            OperationBody::RetireProducer(RetireProducer {
                partition: partition(),
                producer_id: producer(),
                producer_epoch: epoch,
                next_sequence: ProducerSequence::new(4),
            }),
        ),
    ]
}

fn of_groups<'a>() -> Bodies<'a> {
    let group = id(ConsumerGroupId::from_bytes, 0xd2);
    let member = id(ConsumerMemberId::from_bytes, 0xd1);
    let progress = Progress {
        owner: ProgressOwner::ConsumerGroup(group),
        partition: partition(),
        assignment: Some(ProgressAssignment { epoch: 7, member }),
        expected_progress: Some(Offset::new(39)),
        new_progress: Offset::new(41),
        operation_id: operation_id(),
    };
    let subscription = Progress {
        owner: ProgressOwner::Subscription(id(SubscriptionId::from_bytes, 0xc8)),
        assignment: None,
        ..progress
    };
    let planned = GroupMember {
        id: member,
        node: node(7),
        join: id(OperationId::from_bytes, 0xd3),
    };
    // Since 0.18.0 a plan says how many partitions the topic had at first.
    let plan = |original, partitions: u8| {
        OperationBody::GroupPlan(GroupPlan {
            coordinator: id(PartitionIncarnation::from_bytes, 1),
            group,
            name: "billing",
            expected_revision: 2,
            revision: 3,
            initial: group::Start::Offset(Offset::new(4)),
            original,
            members: vec![planned],
            targets: (1..=partitions)
                .map(|number| GroupTarget {
                    partition: id(PartitionIncarnation::from_bytes, number),
                    plan_revision: 3,
                    member: Some(planned),
                    prior_member: None,
                })
                .collect(),
            operation_id: operation_id(),
        })
    };
    vec![
        ("group", OperationBody::Progress(progress)),
        ("subscription", OperationBody::Progress(subscription)),
        (
            "",
            OperationBody::Assign(Assign {
                consumer_group_id: group,
                partition: partition(),
                expected_assignment_epoch: 7,
                new_assignment_epoch: 8,
                plan_revision: 9,
                resume_cursor: Offset::new(41),
                new_member: Some(member),
                reset: false,
                operation_id: operation_id(),
            }),
        ),
        ("first", plan(1, 1)),
        ("grown", plan(1, 2)),
        (
            "",
            OperationBody::GroupDelete(GroupDelete {
                coordinator: partition(),
                group,
                revision: 3,
                operation_id: operation_id(),
            }),
        ),
    ]
}

fn catalog() -> Vec<(&'static str, CatalogEntry)> {
    let topic = Uuid::from_bytes([0xb1; 16]);
    let room = TopicRoom {
        max_topics: 64,
        max_partitions: 1024,
    };
    let entries = [
        CatalogEntry::Create {
            segment_bytes: Some(1 << 30),
            class: LogSizes {
                segment_bytes: 1 << 28,
                max_append_bytes: 1 << 20,
            },
            single: true,
            room,
            topic: RecordedTopic {
                id: topic,
                name: "orders".into(),
                partitions: 4,
                first_partitions: NonZeroU32::new(3),
                number: 0,
                partitioner_seed: 5,
                producer_idle_secs: 6,
                retention: TopicRetention {
                    max_age_secs: Some(7),
                    max_bytes: Some(8),
                },
                retention_revision: NonZeroU64::MIN,
                deduplication: Some(TopicDeduplication {
                    window_millis: 9,
                    max_entries: 10,
                    max_bytes: 11,
                }),
                delay: Some(TopicDelay {
                    max_secs: 12,
                    max_entries: 13,
                }),
            },
        },
        CatalogEntry::Delete(topic),
        CatalogEntry::SetRetention {
            topic,
            retention: RetentionChange {
                max_age_secs: Some(0),
                max_bytes: Some(8),
            },
        },
        CatalogEntry::AddPartitions {
            topic,
            partitions: 12,
            single: true,
            room,
        },
        CatalogEntry::SetPrincipal {
            replaces: Some(8),
            principal: super::admin::principal(),
        },
        CatalogEntry::RemovePrincipal {
            name: "billing".into(),
            replaces: 8,
        },
        CatalogEntry::ResetPrincipals {},
    ];
    entries.map(|entry| (variant(&entry), entry)).into()
}

/// A new kind of entry belongs into `catalog` too.
const fn variant(entry: &CatalogEntry) -> &'static str {
    match entry {
        CatalogEntry::Create { .. } => "Create",
        CatalogEntry::Delete(_) => "Delete",
        CatalogEntry::SetRetention { .. } => "SetRetention",
        CatalogEntry::AddPartitions { .. } => "AddPartitions",
        CatalogEntry::SetPrincipal { .. } => "SetPrincipal",
        CatalogEntry::RemovePrincipal { .. } => "RemovePrincipal",
        CatalogEntry::ResetPrincipals {} => "ResetPrincipals",
    }
}
