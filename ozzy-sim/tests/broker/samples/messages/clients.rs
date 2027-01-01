//! What clients and brokers send each other.

use super::{Examples, node, request_id, session};
use bytes::Bytes;
use ozzy_proto::{
    ConsumerGroupId, ConsumerMemberId, ENVELOPE_BYTES, Envelope, EnvelopeLimits, Frames, GroupId,
    MessageId, Offset, Opcode, OperationId, PartitionIncarnation, ProducerId, SubscriptionId,
    TopicId,
    append::{
        self, Append, AppendDisposition, AppendKey, Authority, PayloadEncoding, Policy,
        PreparedPayload, encode_append,
    },
    data::{CodecError, DataLimits, Record},
    directory, group,
    handshake::{self, FormerOrigins, Handshake, StoreReplacement},
    nack, producer, progress, reader,
};
use std::num::NonZeroU64;

const LIMITS: EnvelopeLimits = EnvelopeLimits {
    max_metadata_bytes: 4096,
    max_payload_bytes: 4096,
};

const fn data_limits() -> DataLimits {
    DataLimits {
        envelope: LIMITS,
        max_records: 16,
        max_parts: 16,
        max_record_bytes: 1024,
    }
}

const ROUTES: directory::Limits = directory::Limits {
    partitions: 16,
    members: 3,
};

pub(super) fn add(all: &mut Examples) {
    handshakes(all);
    nacks(all);
    lookups(all);
    producers(all);
    readers(all);
    groups(all);
}

fn envelope(opcode: Opcode, response: bool) -> Envelope {
    Envelope {
        opcode,
        response,
        request_id: Some(request_id()),
        sender: node(7),
        session: (opcode != Opcode::Hello).then(session),
    }
}

/// Add the message whose header and metadata `encode` writes.
fn plain<E: std::fmt::Debug>(
    all: &mut Examples,
    (what, opcode, response): (&str, Opcode, bool),
    encode: impl FnOnce(Envelope, &mut Vec<u8>) -> Result<[u8; ENVELOPE_BYTES], E>,
) {
    let mut metadata = Vec::with_capacity(LIMITS.max_metadata_bytes);
    let header = encode(envelope(opcode, response), &mut metadata).unwrap();
    all.message(what, header, &metadata, &[]);
}

fn authority() -> Authority {
    Authority {
        group_id: GroupId::from_bytes([0xc1; 16]),
        config_epoch: 1,
        view: 2,
    }
}

fn partition() -> PartitionIncarnation {
    PartitionIncarnation::from_bytes([0xc2; 16])
}

fn key() -> AppendKey {
    AppendKey {
        producer_id: ProducerId::from_bytes([0xc3; 16]),
        producer_epoch: 3,
        first_sequence: 4,
    }
}

fn handshakes(all: &mut Examples) {
    let capabilities = handshake::OWNER_APPEND
        | handshake::OWNER_GROUPS
        | handshake::OWNER_ROUTING
        | handshake::OWNER_READ
        | handshake::OWNER_PROGRESS
        | handshake::OWNER_STREAM;
    let hello = Handshake {
        superseded_hello: None,
        instance_id: 1,
        hello_nonce: 2,
        origin: Some(3),
        replacement: Some(StoreReplacement::Whole),
        parameters: handshake::Parameters {
            capabilities,
            required_capabilities: handshake::OWNER_APPEND,
            receive: data_limits(),
            roles: handshake::PRODUCER | handshake::CONSUMER,
        },
    };
    let partial = Handshake {
        replacement: FormerOrigins::new([4, 5]).map(StoreReplacement::Partial),
        ..hello
    };
    let welcome = Handshake {
        superseded_hello: Some(6),
        parameters: handshake::Parameters {
            roles: handshake::OWNER,
            ..hello.parameters
        },
        ..hello
    };
    for (what, opcode, handshake) in [
        ("", Opcode::Hello, hello),
        ("partial", Opcode::Hello, partial),
        ("", Opcode::Welcome, welcome),
    ] {
        let response = opcode == Opcode::Welcome;
        plain(all, (what, opcode, response), |envelope, out| {
            handshake::encode(envelope, handshake, out, LIMITS)
        });
    }
}

fn nacks(all: &mut Examples) {
    let hint = nack::AuthorityHint {
        authority: authority(),
        primary: node(1),
    };
    let expired = progress::HistoryExpired {
        cursor: Offset::new(5),
        retained_from: Offset::new(6),
    };
    let (hint, expired) = (hint.encode().unwrap(), expired.encode().unwrap());
    for (what, code, retry, detail) in [
        (
            "hint",
            nack::code::STALE_AUTHORITY,
            nack::RetryClass::AfterAuthorityRefresh,
            &hint[..],
        ),
        (
            "expired",
            nack::code::HISTORY_EXPIRED,
            nack::RetryClass::Permanent,
            &expired[..],
        ),
        (
            "busy",
            nack::code::CAPACITY,
            nack::RetryClass::AfterBackoff,
            &[],
        ),
        (
            "uncertain",
            nack::code::UNCERTAIN,
            nack::RetryClass::UnknownOutcome,
            &[],
        ),
    ] {
        let nack = nack::Nack {
            code,
            retry,
            detail,
            diagnostic: "why",
        };
        plain(all, (what, Opcode::Nack, true), |envelope, out| {
            nack::encode(envelope, nack, out, LIMITS)
        });
    }
}

fn lookups(all: &mut Examples) {
    let asked = directory::TopicRequest {
        name: "orders".into(),
        first: 1,
        maximum: 2,
    };
    plain(
        all,
        ("topic", Opcode::StateSnapshotRequest, false),
        |envelope, out| directory::encode_topic_request(envelope, &asked, out, LIMITS, ROUTES),
    );
    let page = directory::TopicPage {
        id: TopicId::from_bytes([0xc4; 16]),
        name: "orders".into(),
        partitioner_seed: 5,
        total: 3,
        coordinators: 2,
        policy: Policy::QuorumDurable,
        max_delay_millis: NonZeroU64::new(6),
        brokers: [1, 2, 3]
            .map(|index| directory::BrokerEndpoint {
                node: node(index),
                peer: format!("tcp://10.0.0.{index}:7100"),
                reader_pub: format!("tcp://10.0.0.{index}:7102"),
            })
            .into(),
        first: 1,
        partitions: vec![directory::TopicPartition {
            number: 1,
            group: authority().group_id,
            config_epoch: 1,
            incarnation: partition(),
            members: vec![node(1), node(2), node(3)],
        }],
    };
    plain(
        all,
        ("topic", Opcode::StateSnapshot, true),
        |envelope, out| directory::encode_topic_page(envelope, &page, out, LIMITS, ROUTES),
    );

    let watch = request_id();
    let request = directory::SnapshotRequest {
        watch,
        groups: vec![authority().group_id],
    };
    plain(
        all,
        ("routes", Opcode::StateSnapshotRequest, false),
        |envelope, out| directory::encode_request(envelope, &request, out, LIMITS, ROUTES),
    );
    let route = directory::RouteState {
        group: authority().group_id,
        config_epoch: 1,
        partition: partition(),
        members: vec![node(1), node(2), node(3)].into(),
        view: 2,
        leader: Some(node(3)),
    };
    let snapshot = directory::Snapshot {
        watch,
        partitions: 3,
        routes: vec![route.clone()],
    };
    plain(
        all,
        ("routes", Opcode::StateSnapshot, true),
        |envelope, out| directory::encode_snapshot(envelope, &snapshot, out, LIMITS, ROUTES),
    );
    let update = directory::Update {
        watch,
        partitions: 3,
        route,
    };
    let notice = |envelope| Envelope {
        request_id: None,
        ..envelope
    };
    plain(all, ("", Opcode::StateUpdate, false), |envelope, out| {
        directory::encode_update(notice(envelope), &update, out, LIMITS, ROUTES)
    });
    plain(all, ("", Opcode::StateResync, false), |envelope, out| {
        directory::encode_resync(notice(envelope), directory::Resync { watch }, out, LIMITS)
    });
}

fn producers(all: &mut Examples) {
    let open = producer::Open {
        authority: authority(),
        partition: partition(),
        producer: key().producer_id,
        mode: producer::Mode::Fence,
        expected_epoch: Some(3),
        operation: OperationId::from_bytes([0xc5; 16]),
    };
    for (what, mode, expected_epoch) in [
        ("resume", producer::Mode::Resume, None),
        ("fence", producer::Mode::Fence, Some(3)),
        ("create", producer::Mode::Create, None),
    ] {
        let open = producer::Open {
            mode,
            expected_epoch,
            ..open
        };
        plain(all, (what, Opcode::OpenProducer, false), |envelope, out| {
            producer::encode_open(envelope, open, out, LIMITS)
        });
    }
    let opened = producer::Opened {
        authority: authority(),
        partition: partition(),
        producer: key().producer_id,
        epoch: 3,
        next_sequence: 9,
        retry_floor: 4,
        policy: Policy::LocalDurable,
    };
    plain(all, ("", Opcode::ProducerOpened, true), |envelope, out| {
        producer::encode_opened(envelope, opened, out, LIMITS)
    });

    let records = records();
    for (what, encoding, due_millis) in [
        ("raw", PayloadEncoding::Raw, None),
        ("lz4", PayloadEncoding::Lz4, None),
        ("zstd", PayloadEncoding::Zstd, None),
        ("delayed", PayloadEncoding::Raw, Some(&[7, 8][..])),
    ] {
        let append = Append {
            authority: authority(),
            partition: partition(),
            owner_epoch: 5,
            key: key(),
            policy: Policy::QuorumDurable,
            records: &records,
            due_millis,
        };
        // Only what says how the payload is packed: the block is LZ4's or Zstd's.
        let payload: &[u8] = match encoding {
            PayloadEncoding::Raw => b"abcdef",
            _ => b"block",
        };
        let prepared = PreparedPayload {
            encoding,
            encoded_bytes: payload.len(),
        };
        let mut metadata = Vec::with_capacity(LIMITS.max_metadata_bytes);
        let header = encode_append(
            envelope(Opcode::Append, false),
            append,
            &mut metadata,
            prepared,
            data_limits(),
        );
        all.message(what, header.unwrap(), &metadata, payload);
    }
    for (what, disposition) in [
        ("stored", AppendDisposition::Stored),
        ("duplicate", AppendDisposition::Duplicate),
        ("scheduled", AppendDisposition::Scheduled),
    ] {
        let confirmed = append::stream::Confirmed {
            authority: authority(),
            partition: partition(),
            owner_epoch: 5,
            key: key(),
            end_sequence: 6,
            first_offset: 7,
            disposition,
            policy: Policy::QuorumDurable,
        };
        plain(all, (what, Opcode::Appended, true), |envelope, out| {
            append::stream::encode_confirmed(envelope, confirmed, out, LIMITS)
        });
    }
}

/// Add the message whose three frames `encode` writes.
fn with_payload(
    all: &mut Examples,
    what: &str,
    encode: impl FnOnce(Frames<&mut Vec<u8>>) -> Result<[u8; ENVELOPE_BYTES], CodecError>,
) {
    let (mut metadata, mut payload) = (Vec::with_capacity(4096), Vec::with_capacity(4096));
    let header = encode(Frames {
        metadata: &mut metadata,
        payload: &mut payload,
    });
    all.message(what, header.unwrap(), &metadata, &payload);
}

/// Two records, one of two parts. Their payload is `abcdef`.
fn records() -> [Record<'static>; 2] {
    [
        Record {
            message_id: MessageId::from_bytes([0xc6; 16]),
            parts: &[b"ab", b"c"],
        },
        Record {
            message_id: MessageId::from_bytes([0xc7; 16]),
            parts: &[b"def"],
        },
    ]
}

fn readers(all: &mut Examples) {
    let subscription = reader::Subscription {
        id: SubscriptionId::from_bytes([0xc8; 16]),
        generation: 1,
    };
    let source = reader::Source {
        authority: authority(),
        partition: partition(),
        owner_epoch: 5,
    };
    let id = MessageId::from_bytes([0xc6; 16]);
    let by_id = |policy| reader::Start::RecordId { id, policy };
    for (what, start) in [
        ("earliest", reader::Start::Earliest),
        ("latest", reader::Start::Latest),
        ("offset", reader::Start::Offset(7)),
        ("time", reader::Start::Timestamp(8)),
        ("unique", by_id(reader::IdPolicy::RequireUnique)),
        ("first", by_id(reader::IdPolicy::FirstRetained)),
        ("last", by_id(reader::IdPolicy::LastRetained)),
    ] {
        let subscribe = reader::Subscribe {
            subscription,
            source,
            start,
        };
        plain(all, (what, Opcode::Subscribe, false), |envelope, out| {
            reader::encode_subscribe(envelope, &subscribe, out, LIMITS)
        });
    }
    let selected = reader::Subscribed {
        subscription,
        source,
        resolved_offset: 7,
        confirmed_end: 9,
    };
    plain(all, ("", Opcode::Subscribed, true), |envelope, out| {
        reader::encode_subscribed(envelope, selected, out, LIMITS)
    });
    for (what, cancel) in [
        ("subscription", reader::Cancel::Subscription),
        ("replay", reader::Cancel::Replay),
    ] {
        let unsubscribe = reader::Unsubscribe { selected, cancel };
        plain(all, (what, Opcode::Unsubscribe, false), |envelope, out| {
            reader::encode_unsubscribe(envelope, unsubscribe, out, LIMITS)
        });
        plain(all, (what, Opcode::Unsubscribed, true), |envelope, out| {
            reader::encode_unsubscribed(envelope, unsubscribe, out, LIMITS)
        });
    }
    let notice = |opcode| Envelope {
        request_id: None,
        ..envelope(opcode, false)
    };
    let ack = reader::Ack {
        subscription,
        source,
        received: Some(8),
        processed: Some(7),
    };
    plain(all, ("", Opcode::Ack, false), |envelope, out| {
        let envelope = Envelope {
            request_id: None,
            ..envelope
        };
        reader::encode_ack(envelope, ack, out, LIMITS)
    });
    let header = reader::RecordHeader {
        subscription,
        source,
        first_offset: 7,
    };
    let records = records();
    let envelope = notice(Opcode::Records);
    with_payload(all, "", |frames| {
        reader::encode_records(envelope, header, &records, frames, data_limits())
    });
    let header = reader::PublicationHeader {
        source,
        first_offset: 7,
    };
    let envelope = Envelope {
        session: None,
        ..notice(Opcode::RecordsPub)
    };
    // Raw records, then in the second one also a batch as its producer packed it.
    let mut descriptor = [0xc9; 24];
    descriptor[16..20].copy_from_slice(&1_u32.to_be_bytes());
    descriptor[20..].copy_from_slice(&3_u32.to_be_bytes());
    let block = reader::PreparedBlock {
        descriptors: &descriptor,
        decoded_bytes: 3,
        body: &Bytes::from_static(b"block"),
        encoded: 0..5,
    };
    for (what, block) in [("", None), ("batches", Some(block))] {
        with_payload(all, what, |Frames { metadata, payload }| {
            let limits = data_limits();
            let mut encoder =
                reader::RecordsEncoder::publication(envelope, header, metadata, payload, limits)?;
            let raw = records
                .iter()
                .map(|one| (one.message_id, one.parts.iter().copied()));
            encoder.extend(raw)?;
            if let Some(block) = block {
                assert!(encoder.push_batch(PayloadEncoding::Zstd, block, 1)?);
            }
            encoder.finish()
        });
    }
    all.add("topic of RecordsPub", reader::publication_topic(source));
}

fn groups(all: &mut Examples) {
    let member = ConsumerMemberId::from_bytes([0xd1; 16]);
    let group = ConsumerGroupId::from_bytes([0xd2; 16]);
    let join = group::JoinRequest {
        authority: authority(),
        coordinator: partition(),
        name: "billing".into(),
        member,
        join: OperationId::from_bytes([0xd3; 16]),
        group: None,
        mode: group::Mode::Join,
        initial: group::Start::Latest,
        owned: Vec::new(),
    };
    let heartbeat = group::JoinRequest {
        group: Some(group),
        mode: group::Mode::Heartbeat,
        owned: vec![group::Owned {
            partition: partition(),
            plan_revision: 1,
            epoch: 2,
        }],
        ..join.clone()
    };
    let leave = group::JoinRequest {
        group: Some(group),
        mode: group::Mode::Leave,
        ..join.clone()
    };
    for (what, request) in [("join", join), ("heartbeat", heartbeat), ("leave", leave)] {
        plain(all, (what, Opcode::GroupJoin, false), |envelope, out| {
            group::encode_join(envelope, &request, out, LIMITS)
        });
    }
    let reply = group::JoinReply {
        authority: authority(),
        coordinator: partition(),
        group,
        revision: 3,
        status: group::Status::Member,
        targets: vec![group::Target {
            partition: partition(),
            number: 1,
            plan_revision: 3,
            activatable: false,
            added: true,
            prior_member: Some(member),
        }],
    };
    plain(
        all,
        ("member", Opcode::GroupJoined, true),
        |envelope, out| group::encode_joined(envelope, &reply, out, LIMITS),
    );
    for (what, status) in [
        ("joining", group::Status::Joining),
        ("unknown", group::Status::Unknown),
        ("deleted", group::Status::Deleted),
    ] {
        let reply = group::JoinReply {
            status,
            targets: Vec::new(),
            ..reply.clone()
        };
        plain(all, (what, Opcode::GroupJoined, true), |envelope, out| {
            group::encode_joined(envelope, &reply, out, LIMITS)
        });
    }
    let assign = group::AssignRequest {
        authority: authority(),
        partition: partition(),
        group,
        member: Some(member),
        plan_revision: 3,
        initial: group::Start::Offset(Offset::new(4)),
        reset: false,
        policy: Policy::QuorumDurable,
    };
    plain(all, ("", Opcode::GroupAssign, false), |envelope, out| {
        group::encode_assign(envelope, assign, out, LIMITS)
    });
    let assigned = group::AssignReply {
        authority: authority(),
        partition: partition(),
        group,
        member: Some(member),
        epoch: 2,
        plan_revision: 3,
        cursor: Offset::new(5),
        retained_from: Offset::new(4),
        end: Offset::new(6),
        policy: Policy::QuorumDurable,
    };
    plain(all, ("", Opcode::GroupAssigned, true), |envelope, out| {
        group::encode_assigned(envelope, assigned, out, LIMITS)
    });
    administration(all, group, member);
    let assignment = progress::Assignment {
        group,
        partition: partition(),
        member,
        epoch: 2,
    };
    let commit = progress::Request {
        authority: authority(),
        assignment,
        policy: Policy::QuorumDurable,
        cursor: Some(Offset::new(5)),
    };
    plain(all, ("", Opcode::ProgressCommit, false), |envelope, out| {
        progress::encode_request(envelope, commit, out, LIMITS)
    });
    let confirmed = progress::Confirmed {
        authority: authority(),
        assignment,
        policy: Policy::QuorumDurable,
        cursor: Offset::new(5),
        retained_from: Offset::new(4),
        end: Offset::new(6),
    };
    plain(
        all,
        ("", Opcode::ProgressCommitted, true),
        |envelope, out| progress::encode_confirmed(envelope, confirmed, out, LIMITS),
    );
}

/// Look at a group of `member`, and delete it.
fn administration(all: &mut Examples, group: ConsumerGroupId, member: ConsumerMemberId) {
    let inspect = group::InspectRequest {
        authority: authority(),
        coordinator: partition(),
        name: "billing".into(),
    };
    plain(all, ("", Opcode::GroupInspect, false), |envelope, out| {
        group::encode_inspect(envelope, &inspect, out, LIMITS)
    });
    let inspected = group::Inspection {
        authority: authority(),
        coordinator: partition(),
        group: Some(group),
        revision: 3,
        initial: group::Start::Earliest,
        members: vec![group::InspectedMember {
            id: member,
            node: node(7),
            join: OperationId::from_bytes([0xd3; 16]),
        }],
        targets: vec![group::InspectedTarget {
            partition: partition(),
            number: 1,
            plan_revision: 3,
            member: Some(member),
        }],
    };
    plain(all, ("", Opcode::GroupInspected, true), |envelope, out| {
        group::encode_inspected(envelope, &inspected, out, LIMITS)
    });
    let delete = group::DeleteRequest {
        authority: authority(),
        coordinator: partition(),
        group,
        name: "billing".into(),
    };
    plain(all, ("", Opcode::GroupDelete, false), |envelope, out| {
        group::encode_delete(envelope, &delete, out, LIMITS)
    });
    let deleted = group::DeleteReply {
        authority: authority(),
        coordinator: partition(),
        group,
        deleted: true,
    };
    plain(all, ("", Opcode::GroupDeleted, true), |envelope, out| {
        group::encode_deleted(envelope, deleted, out, LIMITS)
    });
}
