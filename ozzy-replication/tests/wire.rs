#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

use ozzy_journal::operation::{
    Barrier, CanonicalOperation, OperationBody, OperationLimits, canonical_body_digest,
    encode_operation_body,
};
use ozzy_proto::OperationId;
use ozzy_proto::{GroupId, LinkSessionId, NodeId};
use ozzy_replication::flow::ReceiveEpoch;
use ozzy_replication::wire::{
    Control, EncodeContext, FlowMessage, PeerBinding, ReplicaMessage, WireLimits, decode,
    encode_control,
};
use ozzy_replication::{
    Admission, JournalGeneration, NormalReplica, PipelineLimits, PreparedOperation,
};
use ozzy_replication::{Commit, Configuration, Digest, Prefix};

fn node(index: u8) -> NodeId {
    NodeId::from_bytes([index + 1; 16])
}

fn configuration() -> Configuration {
    Configuration::new(
        GroupId::from_bytes([7; 16]),
        1,
        Digest::from_bytes([8; 32]),
        [node(0), node(1), node(2)],
    )
    .unwrap()
}

fn epoch() -> ReceiveEpoch {
    ReceiveEpoch::new(20).unwrap()
}

fn session() -> LinkSessionId {
    LinkSessionId::from_bytes([9; 16])
}

#[test]
fn replica_routing_uses_fixed_scope_without_accepting_its_history() {
    use ozzy_proto::{EnvelopeLimits, Packet, decode_packet};
    use ozzy_replication::wire::route;
    let configuration = configuration();
    let mut scope = configuration.scope();
    scope.view = 7;
    let message = Control::Commit(Commit {
        scope,
        committed: Prefix::GENESIS,
    });
    let mut metadata = [0; 120];
    let encoded = encode_control(node(1), session(), message, &mut metadata).unwrap();
    let limits = EnvelopeLimits::default();
    let packet = decode_packet(&[&encoded.header, &metadata, &[]], limits).unwrap();
    assert_eq!(route(packet, limits).unwrap(), scope);
    for length in 0..80 {
        assert!(
            route(
                Packet {
                    metadata: &metadata[..length],
                    ..packet
                },
                limits
            )
            .is_err()
        );
    }
    let mut invalid = metadata;
    invalid[80..88].copy_from_slice(&1_u64.to_be_bytes());
    assert_eq!(
        route(
            Packet {
                metadata: &invalid,
                ..packet
            },
            limits
        )
        .unwrap(),
        scope
    );
    let binding = PeerBinding::new(configuration, node(1), session()).unwrap();
    assert!(
        decode(
            &[&encoded.header, &invalid, &[]],
            binding,
            WireLimits::default()
        )
        .is_err()
    );
    invalid = metadata;
    invalid[32..48].copy_from_slice(node(2).as_bytes());
    assert!(
        route(
            Packet {
                metadata: &invalid,
                ..packet
            },
            limits
        )
        .is_err()
    );
    for range in [0..16, 16..24, 48..80] {
        let mut invalid = metadata;
        invalid[range].fill(0);
        assert!(
            route(
                Packet {
                    metadata: &invalid,
                    ..packet
                },
                limits
            )
            .is_err()
        );
    }
}

#[test]
fn commit_uses_exact_scope_voter_and_prefix_bytes() {
    let mut scope = configuration().scope();
    scope.view = 2;
    let message = Control::Commit(Commit {
        scope,
        committed: Prefix::GENESIS,
    });
    let mut metadata = [0xff; 160];
    let encoded = encode_control(node(2), session(), message, &mut metadata).unwrap();
    // Independent fixed-field fixture. No native Rust layout or file padding.
    let mut golden = [0; 120];
    golden[..16].fill(7);
    golden[23] = 1;
    golden[31] = 2;
    golden[32..48].fill(3);
    golden[48..80].fill(8);
    assert_eq!(encoded.metadata_bytes, golden.len());
    assert_eq!(&metadata[..120], &golden);
    assert!(metadata[120..].iter().all(|&byte| byte == 0xff));
    assert_eq!(encoded.header[5], 0x34);
    let peer = PeerBinding::new(configuration(), node(2), session()).unwrap();
    assert_eq!(
        decode(
            &[&encoded.header, &golden, &[]],
            peer,
            WireLimits::default()
        )
        .unwrap(),
        ReplicaMessage::Control(message)
    );
}

#[test]
fn decoded_durable_ack_still_waits_for_the_primary_disk_boundary() {
    let scope = configuration().scope();
    let limits = PipelineLimits {
        max_operations: 2,
        max_body_bytes: 1024,
    };
    let mut primary =
        NormalReplica::bootstrap(configuration(), node(0), JournalGeneration(1), limits).unwrap();
    let mut backup =
        NormalReplica::bootstrap(configuration(), node(1), JournalGeneration(2), limits).unwrap();
    let body = OperationBody::Barrier(Barrier {
        operation_id: OperationId::from_bytes([10; 16]),
    });
    let bytes = encode_operation_body(&body, OperationLimits::default()).unwrap();
    let operation = CanonicalOperation {
        group_id: scope.group_id,
        configuration_epoch: scope.configuration_epoch,
        original_view: 0,
        op_number: 1,
        previous_digest: Digest::ZERO,
        kind: body.kind(),
        body: &bytes,
    };
    let prepared = PreparedOperation::from_verified(&operation, canonical_body_digest(&bytes));
    for replica in [&mut primary, &mut backup] {
        let Admission::Write { ticket, .. } = replica.prepare(node(0), scope, &[prepared]).unwrap()
        else {
            panic!("fresh prepare");
        };
        replica.complete_write(ticket).unwrap();
    }
    backup.complete_sync(backup.begin_sync().unwrap()).unwrap();
    let message = Control::PrepareOk {
        ack: backup.acknowledgment().unwrap(),
    };
    let mut metadata = [0; 120];
    let encoded = encode_control(node(1), session(), message, &mut metadata).unwrap();
    let binding = PeerBinding::new(configuration(), node(1), session()).unwrap();
    let ReplicaMessage::Control(Control::PrepareOk { ack }) = decode(
        &[&encoded.header, &metadata, &[]],
        binding,
        WireLimits::default(),
    )
    .unwrap() else {
        panic!("prepare ACK");
    };
    primary.receive_ack(node(1), ack).unwrap();
    assert_eq!(primary.snapshot().committed, Prefix::GENESIS);
    primary
        .complete_sync(primary.begin_sync().unwrap())
        .unwrap();
    assert_eq!(primary.snapshot().committed, prepared.prefix());
}

#[test]
fn prepare_roundtrip_preserves_canonical_bodies_views_and_hash_chain() {
    use ozzy_replication::wire::{Operation, Prepare, encode_flow_prepare};
    let mut scope = configuration().scope();
    scope.view = 2;
    let bodies: Vec<_> = [10, 11]
        .map(|value| {
            encode_operation_body(
                &OperationBody::Barrier(Barrier {
                    operation_id: OperationId::from_bytes([value; 16]),
                }),
                OperationLimits::default(),
            )
            .unwrap()
        })
        .into();
    let mut operations = Vec::new();
    let mut previous = Prefix::GENESIS;
    for (index, body) in bodies.iter().enumerate() {
        let canonical = CanonicalOperation {
            group_id: scope.group_id,
            configuration_epoch: 1,
            original_view: index as u64,
            op_number: index as u64 + 1,
            previous_digest: previous.digest,
            kind: ozzy_journal::operation::OperationKind::Barrier,
            body,
        };
        let operation = Operation::from_verified(canonical, canonical_body_digest(body));
        previous = operation.prefix();
        operations.push(operation);
    }
    let request = Prepare {
        scope,
        committed: operations[0].prefix(),
        operations: &operations,
    };
    let mut metadata = [0xff; 512];
    let mut payload = [0xff; 64];
    let encoded = encode_flow_prepare(
        EncodeContext {
            sender: node(2),
            session: session(),
            limits: WireLimits::default(),
        },
        epoch(),
        request,
        &mut metadata,
        &mut payload,
    )
    .unwrap();
    assert_eq!(encoded.metadata_bytes, 352);
    assert_eq!(encoded.payload_bytes, 32);
    assert_eq!(&metadata[96..104], &1_u64.to_be_bytes());
    assert_eq!(&metadata[104..136], &[0; 32]);
    assert_eq!(&metadata[176..180], &2_u32.to_be_bytes());
    assert_eq!(&metadata[196..198], &8_u16.to_be_bytes());
    assert_eq!(&metadata[198..202], &16_u32.to_be_bytes());
    let ReplicaMessage::Flow(FlowMessage::Prepare { batch: decoded, .. }) = decode(
        &[&encoded.header, &metadata[..352], &payload[..32]],
        PeerBinding::new(configuration(), node(2), session())
            .unwrap()
            .with_receive_epoch(epoch()),
        WireLimits::default(),
    )
    .unwrap() else {
        panic!("prepare");
    };
    assert_eq!(decoded.scope(), scope);
    assert_eq!(decoded.committed(), request.committed);
    assert_eq!(decoded.predecessor(), Prefix::GENESIS);
    assert_eq!(decoded.end(), previous);
    let decoded_operations: Vec<_> = decoded.operations().collect();
    assert_eq!(decoded_operations, operations);
    assert_eq!(
        decoded_operations[0].canonical().body.as_ptr(),
        payload.as_ptr()
    );
    assert_eq!(
        decoded_operations[1].canonical().body.as_ptr(),
        payload[16..].as_ptr()
    );
}

#[test]
fn a_prepare_template_is_sent_only_after_it_is_bound() {
    use ozzy_replication::wire::{
        Operation, Prepare, PrepareBinding, bind_prepare, encode_flow_prepare,
        encode_prepare_template, encode_publication,
    };
    let scope = configuration().scope();
    let body = [11; 16];
    let operation = Operation::from_verified(
        CanonicalOperation {
            group_id: scope.group_id,
            configuration_epoch: scope.configuration_epoch,
            original_view: 0,
            op_number: 1,
            previous_digest: Digest::ZERO,
            kind: ozzy_journal::operation::OperationKind::Barrier,
            body: &body,
        },
        canonical_body_digest(&body),
    );
    let operations = [operation];
    let prepare = Prepare {
        scope,
        committed: Prefix::GENESIS,
        operations: &operations,
    };
    let limits = WireLimits::default();
    let mut metadata = [0xff; 512];
    let length = encode_prepare_template(node(0), prepare, &mut metadata, limits).unwrap();
    let template = (&metadata[..length], body.len());
    let mut bound = [0xff; 512];
    let link = PrepareBinding {
        sender: node(0),
        session: session(),
        epoch: epoch(),
        committed: operation.prefix(),
    };
    let header = bind_prepare(template, link, &mut bound, limits).unwrap();
    // The same bytes as an encoder that knew the link from the start.
    let mut expected = ([0xff; 512], [0xff; 16]);
    let direct = encode_flow_prepare(
        EncodeContext {
            sender: node(0),
            session: session(),
            limits,
        },
        epoch(),
        Prepare {
            committed: operation.prefix(),
            ..prepare
        },
        &mut expected.0,
        &mut expected.1,
    )
    .unwrap();
    assert_eq!((header, length), (direct.header, direct.metadata_bytes));
    assert_eq!((bound, body), expected);
    let binding = PeerBinding::new(configuration(), node(0), session())
        .unwrap()
        .with_receive_epoch(epoch());
    assert!(decode(&[&[], template.0, &body], binding, limits).is_err());
    assert!(decode(&[&header, template.0, &body], binding, limits).is_err());
    assert!(decode(&[&header, &bound[..length], &body], binding, limits).is_ok());

    // A publication is the same whether its template was bound before or not.
    let mut published = [0xff; 512];
    let mut output = [0xff; 512];
    let committed = operation.prefix();
    let expected =
        encode_publication(node(0), template, committed, &mut published, limits).unwrap();
    let from_bound = (&bound[..length], body.len());
    assert_eq!(
        encode_publication(node(0), from_bound, committed, &mut output, limits).unwrap(),
        expected
    );
    assert_eq!(output, published);
    assert!(encode_publication(node(1), template, committed, &mut output, limits).is_err());

    for short in 0..length {
        let mut truncated = [0xab; 512];
        assert!(
            encode_prepare_template(node(0), prepare, &mut truncated[..short], limits).is_err()
        );
        assert_eq!(truncated, [0xab; 512]);
    }
    let mut invalid = [0xab; 512];
    assert!(
        encode_prepare_template(NodeId::from_bytes([0; 16]), prepare, &mut invalid, limits)
            .is_err()
    );
    assert_eq!(invalid, [0xab; 512]);
}

fn one_prepare() -> ([u8; 64], [u8; 266], [u8; 16]) {
    use ozzy_replication::wire::{Operation, Prepare, encode_flow_prepare};
    let scope = configuration().scope();
    let body = [10; 16];
    let canonical = CanonicalOperation {
        group_id: scope.group_id,
        configuration_epoch: 1,
        original_view: 0,
        op_number: 1,
        previous_digest: Digest::ZERO,
        kind: ozzy_journal::operation::OperationKind::Barrier,
        body: &body,
    };
    let operation = Operation::from_verified(canonical, canonical_body_digest(&body));
    let mut metadata = [0; 266];
    let mut payload = [0; 16];
    let encoded = encode_flow_prepare(
        EncodeContext {
            sender: node(0),
            session: session(),
            limits: WireLimits::default(),
        },
        epoch(),
        Prepare {
            scope,
            committed: Prefix::GENESIS,
            operations: &[operation],
        },
        &mut metadata,
        &mut payload,
    )
    .unwrap();
    (encoded.header, metadata, payload)
}

#[test]
fn prepare_rejects_malformed_counts_chains_digests_and_trailing_bytes() {
    use ozzy_replication::wire::WireError;
    let binding = PeerBinding::new(configuration(), node(0), session())
        .unwrap()
        .with_receive_epoch(epoch());
    let limits = WireLimits::default();
    let (header, metadata, payload) = one_prepare();
    for (offset, value, expected) in [
        (179, 0, WireError::Limit),    // Empty operation list.
        (176, 0xff, WireError::Limit), // Huge count, rejected before descriptor work.
        (187, 2, WireError::Chain),    // Operation number gap.
        (195, 1, WireError::Chain),    // Original view beyond active view.
        (197, 0xff, WireError::OperationKind(255)),
        (201, 0, WireError::Limit),   // Empty canonical body.
        (201, 17, WireError::Length), // Body extends past payload.
        (202, metadata[202] ^ 1, WireError::Digest),
        (234, metadata[234] ^ 1, WireError::Digest),
    ] {
        let mut bad = metadata;
        bad[offset] = value;
        assert_eq!(
            decode(&[&header, &bad, &payload], binding, limits),
            Err(expected),
            "offset {offset}"
        );
    }
    let mut bad_payload = payload;
    bad_payload[0] ^= 1;
    assert_eq!(
        decode(&[&header, &metadata, &bad_payload], binding, limits),
        Err(WireError::Digest)
    );
    for length in 0..metadata.len() {
        let mut short_header = header;
        short_header[56..60].copy_from_slice(&(length as u32).to_be_bytes());
        assert!(
            decode(
                &[&short_header, &metadata[..length], &payload],
                binding,
                limits
            )
            .is_err()
        );
    }
    let mut long_header = header;
    long_header[56..60].copy_from_slice(&267_u32.to_be_bytes());
    let mut trailing = metadata.to_vec();
    trailing.push(0);
    assert_eq!(
        decode(&[&long_header, &trailing, &payload], binding, limits),
        Err(WireError::Length)
    );
    assert_eq!(
        decode(
            &[&header, &metadata, &payload],
            binding,
            WireLimits {
                max_operations: 0,
                ..limits
            }
        ),
        Err(WireError::Limit)
    );
}

#[test]
fn peer_session_and_configuration_mismatches_cannot_reach_the_core() {
    use ozzy_replication::wire::WireError;
    let limits = WireLimits::default();
    let binding = PeerBinding::new(configuration(), node(1), session()).unwrap();
    let message = Control::PrepareOk {
        ack: ozzy_replication::PrepareOk {
            scope: configuration().scope(),
            durable: Prefix::GENESIS,
        },
    };
    let mut metadata = [0; 120];
    let encoded = encode_control(node(1), session(), message, &mut metadata).unwrap();
    for offset in [24, 40] {
        let mut bad = encoded.header;
        bad[offset] ^= 1;
        assert_eq!(
            decode(&[&bad, &metadata, &[]], binding, limits),
            Err(WireError::Peer)
        );
    }
    for (offset, expected) in [
        (0, WireError::Scope),
        (23, WireError::Scope),
        (32, WireError::Peer),
        (48, WireError::Scope),
    ] {
        let mut bad = metadata;
        bad[offset] ^= 1;
        assert_eq!(
            decode(&[&encoded.header, &bad, &[]], binding, limits),
            Err(expected)
        );
    }
    assert!(PeerBinding::new(configuration(), node(3), session()).is_err());
    assert!(
        PeerBinding::new(configuration(), node(1), LinkSessionId::from_bytes([0; 16])).is_err()
    );
}

#[test]
fn encoding_rejections_leave_reusable_output_buffers_unchanged() {
    use ozzy_replication::wire::{Operation, Prepare, WireError, encode_flow_prepare};
    let scope = configuration().scope();
    let body = [10; 16];
    let canonical = CanonicalOperation {
        group_id: scope.group_id,
        configuration_epoch: 1,
        original_view: 0,
        op_number: 1,
        previous_digest: Digest::ZERO,
        kind: ozzy_journal::operation::OperationKind::Barrier,
        body: &body,
    };
    let operations = [Operation::from_verified(
        canonical,
        canonical_body_digest(&body),
    )];
    let request = Prepare {
        scope,
        committed: Prefix::GENESIS,
        operations: &operations,
    };
    for (metadata_capacity, payload_capacity, max_operations, expected) in [
        (265, 16, 1, WireError::Capacity),
        (266, 15, 1, WireError::Capacity),
        (266, 16, 0, WireError::Limit),
    ] {
        let mut metadata = [0xaa; 266];
        let mut payload = [0xbb; 16];
        assert_eq!(
            encode_flow_prepare(
                EncodeContext {
                    sender: node(0),
                    session: session(),
                    limits: WireLimits {
                        max_operations,
                        ..WireLimits::default()
                    }
                },
                epoch(),
                request,
                &mut metadata[..metadata_capacity],
                &mut payload[..payload_capacity]
            ),
            Err(expected)
        );
        assert_eq!(metadata, [0xaa; 266]);
        assert_eq!(payload, [0xbb; 16]);
    }
    let mut metadata = [0xaa; 120];
    assert_eq!(
        encode_control(
            node(0),
            session(),
            Control::Commit(Commit {
                scope,
                committed: Prefix {
                    op: ozzy_replication::OpNumber(1),
                    digest: Digest::ZERO
                }
            }),
            &mut metadata
        ),
        Err(WireError::Prefix)
    );
    assert_eq!(metadata, [0xaa; 120]);
}

#[test]
fn rest_offers_and_acceptances_round_trip_their_beat_source() {
    use ozzy_replication::{BeatSource, PrepareOk};
    let source = BeatSource {
        shard: 0x0102_0304,
        epoch: 0x0506_0708_090a_0b0c,
    };
    let scope = configuration().scope();
    let prefix = Prefix::GENESIS;
    let binding = PeerBinding::new(configuration(), node(1), session()).unwrap();
    for message in [
        Control::Rest {
            commit: Commit {
                scope,
                committed: prefix,
            },
            source,
        },
        Control::RestOk {
            ack: PrepareOk {
                scope,
                durable: prefix,
            },
            source,
        },
    ] {
        assert_eq!(message.scope(), scope);
        let mut metadata = [0; 132];
        assert!(encode_control(node(1), session(), message, &mut metadata[..131]).is_err());
        let encoded = encode_control(node(1), session(), message, &mut metadata).unwrap();
        assert_eq!(encoded.metadata_bytes, 132);
        assert_eq!(metadata[120..], [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
        let frames: [&[u8]; 3] = [&encoded.header, &metadata, &[]];
        assert_eq!(
            decode(&frames, binding, WireLimits::default()),
            Ok(ReplicaMessage::Control(message))
        );
        // A short or padded source is not a rest.
        assert!(
            decode(
                &[&encoded.header, &metadata[..131], &[]],
                binding,
                WireLimits::default()
            )
            .is_err()
        );
    }
    let ack = Control::RestOk {
        ack: PrepareOk {
            scope,
            durable: prefix,
        },
        source,
    };
    assert_eq!(ack.acknowledged(), Some(prefix));
}
