use super::*;
use crate::frontend::{
    DataLaneLimits, DataPressure, Placement, Rejection, data_channel, dispatch::tests::fixture,
    test_support,
};
use omq_tokio::TrySendError;
use ozzy_proto::{Envelope, Opcode, RequestId};
use std::num::NonZeroU64;
use std::task::Poll;

mod lookups;
mod rights;

#[test]
fn full_backpressured_append_sends_no_admission_refusal() {
    let (mut service, _legacy_lanes, placements) = setup();
    let (sender, mut receiver) = data_channel(
        &omq_tokio::Context::new(),
        0,
        Kind::Client,
        crate::dispatch::Class::Data,
        DataLaneLimits {
            slots: 1,
            maximum_retained_bytes: 4096,
            retained_budget_bytes: 8192,
        },
    )
    .unwrap();
    service.dispatcher.install_data_lane(0, sender).unwrap();
    let peer = NodeId::from_bytes([1; 16]);
    let mut client = remote(1, handshake::PRODUCER);
    let (binding, _) = begin(&mut service, &mut client, peer);
    assert!(
        service
            .receive(test_support::append(placements[0], binding), 4096)
            .unwrap()
            .is_some()
    );
    assert!(matches!(
        service.receive(test_support::append(placements[0], binding), 4096),
        Err(ReceiveError::Dispatch(Rejection::Data(
            DataPressure::Full { shard: 0, .. }
        )))
    ));
    assert!(!service.dispatcher.has_replies());
    assert!(receiver.try_recv().unwrap().is_some());
    assert!(
        service
            .receive(test_support::append(placements[0], binding), 4096)
            .unwrap()
            .is_some()
    );
}

#[test]
fn publications_require_configured_source_and_group_but_no_dispatch_grant() {
    let (mut service, _legacy_lanes, placements) = setup();
    let (sender, mut receiver) = data_channel(
        &omq_tokio::Context::new(),
        0,
        Kind::Broker,
        crate::dispatch::Class::Data,
        DataLaneLimits {
            slots: 1,
            maximum_retained_bytes: 4096,
            retained_budget_bytes: 8192,
        },
    )
    .unwrap();
    service.dispatcher.install_data_lane(0, sender).unwrap();
    let (writer_lane, _writer_queue) = data_channel(
        &omq_tokio::Context::new(),
        0,
        Kind::Client,
        crate::dispatch::Class::Data,
        DataLaneLimits {
            slots: 1,
            maximum_retained_bytes: 4096,
            retained_budget_bytes: 8192,
        },
    )
    .unwrap();
    service
        .dispatcher
        .install_data_lane(0, writer_lane)
        .unwrap();
    let client = NodeId::from_bytes([1; 16]);
    let (writer, _) = begin(&mut service, &mut remote(1, handshake::PRODUCER), client);
    service
        .receive(test_support::append(placements[0], writer), 4096)
        .unwrap();
    let publisher = NodeId::from_bytes([8; 16]);
    let (binding, _) = begin(
        &mut service,
        &mut remote(8, handshake::OWNER | 8),
        publisher,
    );
    let original = test_support::control(
        placements[0],
        Binding {
            peer: NodeId::from_bytes([1; 16]),
            ..binding
        },
    );
    // Routing checks clear scope only. The partition actor owns canonical
    // payload validation, leader checks, and local retained-body accounting.
    let envelope = Envelope {
        opcode: Opcode::PreparePub,
        response: false,
        request_id: None,
        sender: publisher,
        session: None,
    };
    let mut metadata = original.part_bytes(2).unwrap().to_vec();
    metadata[32..48].copy_from_slice(publisher.as_bytes());
    let header = envelope
        .encode_header(metadata.len(), 0, service.envelope_limits())
        .unwrap();
    let message = Message::multipart([
        Bytes::copy_from_slice(placements[0].group.as_bytes()),
        Bytes::copy_from_slice(&header),
        Bytes::from(metadata),
        Bytes::new(),
    ]);
    assert!(
        service
            .receive_publication(NodeId::from_bytes([1; 16]), &message, 4096)
            .is_err()
    );
    let mut wrong_topic = message.clone();
    wrong_topic.pop_front_payload();
    wrong_topic = Message::with_prefix(
        Bytes::copy_from_slice(placements[1].group.as_bytes()),
        wrong_topic,
    );
    assert!(
        service
            .receive_publication(publisher, &wrong_topic, 4096)
            .is_err()
    );
    assert!(
        service
            .receive_publication(publisher, &message, 4096)
            .unwrap()
            .is_some()
    );
    assert!(matches!(
        service.receive_publication(publisher, &message, 4096),
        Err(ReceiveError::Dispatch(Rejection::Data(
            DataPressure::Full { shard: 0, .. }
        )))
    ));
    let queued = receiver.try_recv().unwrap().unwrap();
    assert_eq!(queued.binding, binding);
    assert_eq!(queued.route.placement, placements[0]);
    assert!(
        service.receive(queued.message, 4096).is_err(),
        "ordinary PEER must refuse PUB framing"
    );
    service.disconnect(binding);
    assert!(
        service
            .receive_publication(publisher, &message, 4096)
            .is_err()
    );
}
fn ids(seed: u64) -> LinkIds {
    LinkIds::deterministic(NonZeroU64::new(seed).unwrap())
}

fn profile(roles: u32) -> handshake::Parameters {
    let mut parameters = handshake::Parameters::streaming(DataLimits::default(), roles).unwrap();
    parameters.capabilities |= handshake::OWNER_READ | (1 << 3) | (1 << 8);
    parameters.required_capabilities = 0;
    parameters
}

#[test]
fn configured_broker_bulk_replies_preserve_native_client_limits() {
    let (mut dispatcher, _lanes, _, original) = fixture();
    dispatcher.disconnect(original.peer);
    let mut native = profile(handshake::OWNER | 8);
    native.receive.envelope.max_payload_bytes = 1024;
    native.receive.max_record_bytes = 1024;
    let mut bulk = native.receive;
    bulk.envelope.max_payload_bytes = 4096;
    let access = [
        Access {
            peer: original.peer,
            kind: Kind::Client,
        },
        Access {
            peer: NodeId::from_bytes([8; 16]),
            kind: Kind::Broker,
        },
    ];
    let mut service =
        Service::new_with_broker_limits(dispatcher, native, bulk, &access, ids(99)).unwrap();
    let (client, _) = begin(
        &mut service,
        &mut remote(1, handshake::PRODUCER),
        original.peer,
    );
    let (broker, _) = begin(
        &mut service,
        &mut remote(8, handshake::OWNER | 8),
        access[1].peer,
    );
    for (binding, opcode, expected) in [
        (client, Opcode::Records, Err(ReplyError::Size)),
        (broker, Opcode::Ops, Ok(())),
    ] {
        let envelope = Envelope {
            opcode,
            response: false,
            request_id: None,
            sender: service.local(),
            session: Some(binding.session),
        };
        let header = envelope.encode_header(0, 2048, bulk.envelope).unwrap();
        let message = Message::multipart([
            Bytes::copy_from_slice(binding.peer.as_bytes()),
            Bytes::copy_from_slice(&header),
            Bytes::new(),
            Bytes::from(vec![7; 2048]),
        ]);
        assert_eq!(
            service
                .try_reply(Class::Data, message)
                .map_err(|(error, _)| error),
            expected
        );
        assert_eq!(service.links().get(binding.peer).unwrap().binding, binding);
    }
    assert_eq!(
        service.links().get(client.peer).unwrap().send.envelope,
        native.receive.envelope
    );
    assert_eq!(
        service.links().get(broker.peer).unwrap().send.envelope,
        bulk.envelope
    );
    let mut forged = remote(1, handshake::OWNER | 8);
    let hello = Message::with_prefix(
        Bytes::copy_from_slice(original.peer.as_bytes()),
        Message::multipart(forged.start(service.local()).unwrap()),
    );
    assert!(
        service.receive(hello, 4096).is_err(),
        "role claim widened a client profile"
    );
    assert_eq!(service.links().get(client.peer).unwrap().binding, client);
}

#[test]
fn links_outliving_the_service_see_every_link_gone() {
    let (mut service, _, _) = setup();
    let peer = NodeId::from_bytes([1; 16]);
    let mut client = remote(1, handshake::PRODUCER);
    begin(&mut service, &mut client, peer);
    let links = service.links();
    assert!(links.get(peer).is_some());
    drop(service);
    assert!(links.get(peer).is_none());
}

#[test]
fn trusted_clients_keep_membership_capacity_and_disconnect_fences_separate() {
    let (mut dispatcher, _lanes, _, original) = fixture();
    dispatcher.disconnect(original.peer);
    let mut service = Service::new(
        dispatcher,
        profile(handshake::OWNER | 8),
        &[Access {
            peer: NodeId::from_bytes([8; 16]),
            kind: Kind::Broker,
        }],
        ids(99),
    )
    .unwrap()
    .with_clients(1, None)
    .unwrap();
    let local = service.dispatcher.local;
    let packet = |id: u8, remote: &mut LinkSessions| {
        Message::with_prefix(
            Bytes::copy_from_slice(NodeId::from_bytes([id; 16]).as_bytes()),
            Message::multipart(remote.start(local).unwrap()),
        )
    };
    let mut forged = remote(2, handshake::OWNER | 8);
    assert!(matches!(
        service.receive(packet(2, &mut forged), 4096),
        Err(ReceiveError::Role)
    ));
    assert!(service.links().get(NodeId::from_bytes([2; 16])).is_none());
    let mut claimant = remote(8, handshake::PRODUCER);
    assert!(matches!(
        service.receive(packet(8, &mut claimant), 4096),
        Err(ReceiveError::Role)
    ));
    let mut client = remote(1, handshake::PRODUCER);
    let (binding, old_hello) = begin(&mut service, &mut client, NodeId::from_bytes([1; 16]));
    assert_eq!(binding.kind, Kind::Client);
    let mut broker = remote(8, handshake::OWNER | 8);
    let (broker_binding, _) = begin(&mut service, &mut broker, NodeId::from_bytes([8; 16]));
    assert_eq!(broker_binding.kind, Kind::Broker);
    let mut extra = remote(2, handshake::CONSUMER);
    assert!(matches!(
        service.receive(packet(2, &mut extra), 4096),
        Err(ReceiveError::Peer)
    ));
    assert!(service.disconnect(binding));
    assert!(service.links().get(binding.peer).is_none());
    service.receive(old_hello, 4096).unwrap();
    assert!(
        service.links().get(binding.peer).is_none(),
        "old HELLO resurrected the link"
    );
    // Retain the metadata fence rather than admitting an unbounded identity list.
    assert!(matches!(
        service.receive(packet(2, &mut extra), 4096),
        Err(ReceiveError::Peer)
    ));
    client.disconnect(local);
    let (current, _) = begin(&mut service, &mut client, binding.peer);
    assert_ne!(current.session, binding.session);
    assert!(!service.disconnect(binding));
    assert_eq!(service.links().get(binding.peer).unwrap().binding, current);
    assert_eq!(
        service.links().get(broker_binding.peer).unwrap().binding,
        broker_binding
    );
    // Only an independently retired physical source authorizes tombstone removal.
    assert!(!service.retire_transport_client(broker_binding.peer));
    assert!(service.retire_transport_client(current.peer));
    assert!(!service.retire_transport_client(current.peer));
    assert!(service.admission().accepts(NodeId::from_bytes([2; 16])));
    let (replacement, _) = begin(&mut service, &mut extra, NodeId::from_bytes([2; 16]));
    assert_eq!(replacement.kind, Kind::Client);
    assert_eq!(service.admission.peers().count(), 2);
    assert_eq!(service.sessions.session(current.peer), None);
}

pub(in crate::frontend) fn setup() -> (Service, [crate::frontend::DataReceiver; 2], [Placement; 2])
{
    let (mut dispatcher, lanes, placements, binding) = fixture();
    dispatcher.disconnect(binding.peer);
    let access = [
        Access {
            peer: binding.peer,
            kind: Kind::Client,
        },
        Access {
            peer: NodeId::from_bytes([8; 16]),
            kind: Kind::Broker,
        },
    ];
    let service =
        Service::new(dispatcher, profile(handshake::OWNER | 8), &access, ids(99)).unwrap();
    (service, lanes, placements)
}

pub(in crate::frontend) fn remote(id: u8, roles: u32) -> LinkSessions {
    LinkSessions::with_ids(
        NodeId::from_bytes([id; 16]),
        profile(roles),
        handshake::OWNER,
        1,
        ids(u64::from(id)),
    )
    .unwrap()
}

pub(in crate::frontend) fn begin(
    service: &mut Service,
    remote: &mut LinkSessions,
    peer: NodeId,
) -> (Binding, Message) {
    let local = service.dispatcher.local;
    let hello = Message::with_prefix(
        Bytes::copy_from_slice(peer.as_bytes()),
        Message::multipart(remote.start(local).unwrap()),
    );
    service.receive(hello.clone(), 4096).unwrap();
    (service.links().get(peer).unwrap().binding, hello)
}

pub(in crate::frontend) fn reply(binding: Binding, opcode: Opcode) -> Message {
    let envelope = Envelope {
        opcode,
        response: false,
        request_id: None,
        sender: NodeId::from_bytes([9; 16]),
        session: Some(binding.session),
    };
    let header = envelope
        .encode_header(0, 0, DataLimits::default().envelope)
        .unwrap();
    Message::multipart([
        Bytes::copy_from_slice(binding.peer.as_bytes()),
        Bytes::copy_from_slice(&header),
        Bytes::new(),
        Bytes::new(),
    ])
}

#[test]
fn claimed_broker_role_cannot_promote_authorized_client_or_fence_live_link() {
    let (mut service, _lanes, _) = setup();
    let peer = NodeId::from_bytes([1; 16]);
    let mut client = remote(1, handshake::PRODUCER);
    let (binding, _) = begin(&mut service, &mut client, peer);
    let mut forged = remote(1, 8);
    let message = Message::with_prefix(
        Bytes::copy_from_slice(peer.as_bytes()),
        Message::multipart(forged.start(service.dispatcher.local).unwrap()),
    );
    assert!(matches!(
        service.receive(message, 4096),
        Err(ReceiveError::Role)
    ));
    assert_eq!(service.links().get(peer).unwrap().binding, binding);
    assert!(matches!(
        service.receive(Message::multipart([Bytes::from_static(b"unknown")]), 4096),
        Err(ReceiveError::Peer)
    ));
}

#[test]
fn stalled_handshake_and_recurring_hello_leave_other_links_and_data_runnable() {
    let (mut service, _lanes, _) = setup();
    let mut client = remote(1, handshake::PRODUCER);
    let (binding, hello) = begin(&mut service, &mut client, NodeId::from_bytes([1; 16]));
    let stalled = NodeId::from_bytes([8; 16]);
    service.start(stalled).unwrap();
    let mut sent = [0; 2];
    for _ in 0..24 {
        service.receive(hello.clone(), 4096).unwrap();
        if service
            .dispatcher
            .queued_replies(binding.peer, Class::Data)
            .unwrap()
            .0
            == 0
        {
            service
                .try_reply(Class::Data, reply(binding, Opcode::Records))
                .unwrap();
        }
        let mut available = true;
        service
            .flush(|message| {
                if message.part_slice(0) == Some(stalled.as_bytes().as_slice()) || !available {
                    return Err(TrySendError::Full(message));
                }
                available = false;
                sent[usize::from(message.part_slice(1).unwrap()[5] == Opcode::Records as u8)] += 1;
                Ok(())
            })
            .unwrap();
    }
    assert!(
        sent[0] > 0 && sent[1] > 0,
        "handshake/data starvation: {sent:?}"
    );
    assert!(service.handshakes.holds(stalled));
    assert!(service.links().get(stalled).is_none());
    service.retry(binding.peer).unwrap();
    assert_eq!(service.links().get(binding.peer).unwrap().binding, binding);
}

#[test]
fn application_replies_wait_for_the_new_sessions_welcome_submission() {
    let (mut service, _lanes, _) = setup();
    let mut client = remote(1, handshake::PRODUCER);
    let (binding, hello) = begin(&mut service, &mut client, NodeId::from_bytes([1; 16]));
    service
        .try_reply(Class::Control, reply(binding, Opcode::Commit))
        .unwrap();
    service.handshakes.first = false;
    for _ in 0..4 {
        service
            .flush(|message| {
                assert_eq!(message.part_slice(1).unwrap()[5], Opcode::Welcome as u8);
                Err(TrySendError::Full(message))
            })
            .unwrap();
    }
    let mut opcodes = Vec::new();
    for _ in 0..4 {
        service
            .flush(|message| {
                opcodes.push(message.part_slice(1).unwrap()[5]);
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(opcodes, [Opcode::Welcome as u8, Opcode::Commit as u8]);
    // A duplicate HELLO does not close the already opened application path.
    service.receive(hello, 4096).unwrap();
    service
        .try_reply(Class::Control, reply(binding, Opcode::Commit))
        .unwrap();
    service.handshakes.first = false;
    service
        .flush(|message| {
            if message.part_slice(1).unwrap()[5] == Opcode::Welcome as u8 {
                return Err(TrySendError::Full(message));
            }
            assert_eq!(message.part_slice(1).unwrap()[5], Opcode::Commit as u8);
            Ok(())
        })
        .unwrap();
    assert!(!service.dispatcher.has_replies());
}

#[tokio::test]
async fn unroutable_welcome_waits_for_retry_without_ready_socket_spinning() {
    let (mut service, _lanes, _) = setup();
    let mut client = remote(1, handshake::PRODUCER);
    let (binding, hello) = begin(&mut service, &mut client, NodeId::from_bytes([1; 16]));
    service
        .try_reply(Class::Control, reply(binding, Opcode::Commit))
        .unwrap();
    service
        .flush(|message| {
            assert_eq!(message.part_slice(1).unwrap()[5], Opcode::Welcome as u8);
            Err(TrySendError::Error(omq_tokio::Error::Unroutable))
        })
        .unwrap();
    let context = omq_tokio::Context::new();
    let socket = context.socket(
        omq_tokio::SocketType::Peer,
        omq_tokio::Options::default().router_mandatory(true),
    );
    let socket = socket.identity_routing().unwrap();
    let mut send = |message| crate::transport::try_send_peer(&socket, message);
    let mut wait = |probe: Message| -> progress::Wait {
        let socket = socket.clone();
        Box::pin(async move { crate::transport::wait_send_peer(&socket, &probe).await })
    };
    assert!(!service.flush_turn(&mut send).await.unwrap());
    service.watch_blocked(&mut wait);
    let mut replies = service.reply_progress(&mut wait).await;
    let ready = std::future::poll_fn(|cx| {
        Poll::Ready(replies.poll_ready(&mut service, cx, &mut send, &mut wait))
    });
    assert!(ready.await.is_pending());
    service.receive(hello, 4096).unwrap();
    let mut opcodes = Vec::new();
    for _ in 0..4 {
        service
            .flush(|message| {
                opcodes.push(message.part_slice(1).unwrap()[5]);
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(opcodes, [Opcode::Welcome as u8, Opcode::Commit as u8]);
    socket.into_inner().close().await.unwrap();
}
