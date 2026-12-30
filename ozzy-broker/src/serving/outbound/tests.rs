use super::publications::WAIT;
use super::*;
use bytes::Bytes;
use ozzy_proto::{Envelope, LinkSessionId, RequestId};
use ozzy_runtime::frontend::PUBLICATION_PATIENCE;

fn limits() -> EnvelopeLimits {
    EnvelopeLimits {
        max_metadata_bytes: 64 * 1024,
        max_payload_bytes: 2 * 1024 * 1024,
    }
}

/// Send for a partition that nothing wakes.
fn send(outbound: &mut Outbound, message: Message) -> Result<(), TrySendError> {
    let to = To::of(&message, limits()).unwrap();
    outbound.send(&Context::from_waker(Waker::noop()), to, message)
}

/// Whether no reply waits or is on its way.
fn settled(outbound: &Outbound) -> bool {
    outbound.control.is_empty() && outbound.data.is_empty()
}

fn frame(opcode: Opcode, bytes: usize) -> Message {
    frame_id(opcode, bytes, 1)
}

fn frame_id(opcode: Opcode, bytes: usize, id: u8) -> Message {
    let envelope = Envelope {
        opcode,
        response: false,
        request_id: (opcode != Opcode::PreparePub).then_some(RequestId::from_bytes([id; 16])),
        sender: NodeId::from_bytes([2; 16]),
        session: (opcode != Opcode::PreparePub).then_some(LinkSessionId::from_bytes([3; 16])),
    };
    let header = envelope.encode_header(0, bytes, limits()).unwrap();
    Message::with_prefix(
        Bytes::copy_from_slice(NodeId::from_bytes([4; 16]).as_bytes()),
        Message::multipart([
            Bytes::copy_from_slice(&header),
            Bytes::new(),
            Bytes::from(vec![0; bytes]),
        ]),
    )
}

#[test]
fn configured_large_replica_and_reader_frames_use_data_capacity() {
    for opcode in [Opcode::PrepareFlow, Opcode::Ops, Opcode::Records] {
        let mut outbound = Outbound::new(1, 2 * 1024 * 1024);
        let message = frame(opcode, 1024 * 1024 + 4096);
        assert!(send(&mut outbound, message).is_ok(), "{opcode:?}");
        assert!(outbound.control.is_empty());
        assert_eq!(outbound.data.count(NodeId::from_bytes([4; 16])), 1);
    }
}

/// A dispatcher thread with one broker peer, as production sizes it, whose
/// per-peer reply queues hold `queued` messages.
fn dispatcher(
    queued: usize,
) -> (
    ozzy_runtime::frontend::Service,
    Port,
    ozzy_runtime::frontend::DataReceiver,
) {
    dispatcher_with(queued, None)
}

/// The same dispatcher, with a publication budget on its port.
fn dispatcher_with(
    queued: usize,
    publications: Option<ozzy_runtime::dispatch::Budget>,
) -> (
    ozzy_runtime::frontend::Service,
    Port,
    ozzy_runtime::frontend::DataReceiver,
) {
    dispatcher_of(&[NodeId::from_bytes([4; 16])], queued, publications)
}

/// The same dispatcher, with several broker peers.
fn dispatcher_of(
    peers: &[NodeId],
    queued: usize,
    publications: Option<ozzy_runtime::dispatch::Budget>,
) -> (
    ozzy_runtime::frontend::Service,
    Port,
    ozzy_runtime::frontend::DataReceiver,
) {
    use ozzy_proto::{GroupId, PartitionIncarnation, data::DataLimits, handshake};
    use ozzy_runtime::{
        dispatch::{Budget, Budgets},
        frontend::{
            Access, Dispatcher, DispatcherLimits, Kind, LinkIds, Placement, ReplyLimits,
            RoutingTable, Service,
        },
        replica_transport::QueueLimits,
    };
    let budgets = Budgets {
        data: Budget {
            queue_slots: 8,
            retained_messages: 8,
            bytes: 1024 * 1024,
        },
        control: Budget {
            queue_slots: 16,
            retained_messages: 16,
            bytes: 1024 * 1024,
        },
    };
    let (sender, shard) = ozzy_runtime::frontend::data_channel(
        &omq_tokio::Context::new(),
        0,
        Kind::Client,
        Class::Control,
        ozzy_runtime::frontend::DataLaneLimits {
            slots: 8,
            maximum_retained_bytes: 128 * 1024,
            retained_budget_bytes: 1024 * 1024,
        },
    )
    .unwrap();
    let routes = RoutingTable::new(
        &[0],
        &[Placement {
            shard: 0,
            group: GroupId::from_bytes([10; 16]),
            partition: PartitionIncarnation::from_bytes([20; 16]),
        }],
        1,
        limits(),
    )
    .unwrap();
    let queue = QueueLimits {
        messages: queued,
        bytes: 1024 * 1024,
        message_bytes: 128 * 1024,
    };
    let dispatcher = Dispatcher::new(
        NodeId::from_bytes([9; 16]),
        routes,
        vec![(0, sender)],
        DispatcherLimits {
            peers: peers.len() + 1,
            replies: ReplyLimits {
                control: queue,
                data: queue,
            },
        },
    )
    .unwrap();
    let mut parameters =
        handshake::Parameters::streaming(DataLimits::default(), handshake::OWNER | 8).unwrap();
    parameters.capabilities |= handshake::OWNER_READ | (1 << 3) | (1 << 8);
    parameters.required_capabilities = 0;
    let access: Vec<_> = (peers.iter())
        .map(|&peer| Access {
            peer,
            kind: Kind::Broker,
        })
        .collect();
    let mut service = Service::new(dispatcher, parameters, &access, LinkIds::random()).unwrap();
    let context = omq_tokio::Context::new();
    let port = match publications {
        Some(publications) => service.port_with_publications(&context, 0, budgets, publications),
        None => service.port(&context, 0, budgets),
    }
    .unwrap();
    (service, port, shard)
}

#[test]
fn publications_refused_past_their_wait_drop_until_the_port_admits_one() {
    let (mut service, mut port, _shard) = dispatcher_with(
        1,
        Some(ozzy_runtime::dispatch::Budget {
            queue_slots: 2,
            retained_messages: 2,
            bytes: 256 * 1024,
        }),
    );
    let publication = || {
        Message::multipart([
            Bytes::from(vec![1; 32]),
            Bytes::new(),
            Bytes::new(),
            Bytes::from_static(b"records"),
        ])
    };
    // The dispatcher takes nothing for now, so these keep its queue full.
    for _ in 0..2 {
        port.try_publish(publication(), 64 * 1024, Duration::ZERO)
            .unwrap();
    }
    let mut outbound = Outbound::new(1, 62 * 1024);
    let waker = std::task::Waker::noop();
    let mut cx = Context::from_waker(waker);

    send(&mut outbound, publication()).unwrap();
    outbound.poll(&mut cx, &mut port, Duration::ZERO).unwrap();
    assert!(outbound.port_refused());
    // It is offered again when the port may count fewer, and when its wait ends.
    let patience = PUBLICATION_PATIENCE;
    assert_eq!(outbound.next_retry(Duration::ZERO), Some(patience));
    assert_eq!(outbound.next_retry(patience), Some(WAIT));
    let before = WAIT.saturating_sub(Duration::from_millis(1));
    outbound.poll(&mut cx, &mut port, before).unwrap();
    assert_eq!(waiting(&outbound), 1, "still within its wait");

    outbound.poll(&mut cx, &mut port, WAIT).unwrap();
    assert_eq!(waiting(&outbound), 0, "PEER repairs the drop");
    assert_eq!(outbound.next_retry(WAIT), None);
    // The budget is still full, so the next one does not wait again.
    send(&mut outbound, publication()).unwrap();
    outbound.poll(&mut cx, &mut port, WAIT).unwrap();
    assert_eq!(waiting(&outbound), 0);

    // Capacity back: publications flow, and the next refusal waits again.
    while service.poll_command().unwrap() {}
    send(&mut outbound, publication()).unwrap();
    outbound.poll(&mut cx, &mut port, WAIT * 2).unwrap();
    assert_eq!(waiting(&outbound), 0);
    assert!(!outbound.port_refused());
    assert_eq!(outbound.publications.refused, None);
}

/// Bind peer 4 as a broker link and return its binding.
fn bind(service: &mut ozzy_runtime::frontend::Service) -> ozzy_runtime::frontend::Binding {
    bind_peer(service, NodeId::from_bytes([4; 16]))
}

fn bind_peer(
    service: &mut ozzy_runtime::frontend::Service,
    peer: NodeId,
) -> ozzy_runtime::frontend::Binding {
    use ozzy_proto::{data::DataLimits, handshake};
    use ozzy_runtime::frontend::{LinkIds, LinkSessions};
    let mut parameters =
        handshake::Parameters::streaming(DataLimits::default(), handshake::OWNER | 8).unwrap();
    parameters.capabilities |= handshake::OWNER_READ | (1 << 3) | (1 << 8);
    parameters.required_capabilities = 0;
    let mut remote =
        LinkSessions::with_ids(peer, parameters, handshake::OWNER, 1, LinkIds::random()).unwrap();
    let hello = Message::with_prefix(
        Bytes::copy_from_slice(peer.as_bytes()),
        Message::multipart(remote.start(NodeId::from_bytes([9; 16])).unwrap()),
    );
    service.receive(hello, 4096).unwrap();
    service.links().get(peer).unwrap().binding
}

/// A Commit reply to the bound peer, correlated by `id`.
fn bound_frame(binding: ozzy_runtime::frontend::Binding, id: u8) -> Message {
    let envelope = Envelope {
        opcode: Opcode::Commit,
        response: true,
        request_id: Some(RequestId::from_bytes([id; 16])),
        sender: NodeId::from_bytes([9; 16]),
        session: Some(binding.session),
    };
    let header = envelope.encode_header(0, 0, limits()).unwrap();
    Message::with_prefix(
        Bytes::copy_from_slice(binding.peer.as_bytes()),
        Message::multipart([Bytes::copy_from_slice(&header), Bytes::new(), Bytes::new()]),
    )
}

fn commit_id(message: &Message) -> Option<u8> {
    if message.len() != 4 {
        return None;
    }
    let frames = std::array::from_fn::<_, 3, _>(|i| message.part_slice(i + 1).unwrap());
    let packet = ozzy_proto::decode_packet(&frames, limits()).ok()?;
    (packet.envelope.opcode == Opcode::Commit)
        .then(|| packet.envelope.request_id.map(|id| id.as_bytes()[0]))
        .flatten()
}

#[test]
fn one_destination_receives_replies_in_send_order_across_a_refusal() {
    let (mut service, mut port, _shard) = dispatcher(1);
    let binding = bind(&mut service);
    // Production sizing: 32 clients and the two other brokers.
    let mut outbound = Outbound::new(34, 128 * 1024);
    let mut sent = Vec::new();
    let flush = |service: &mut ozzy_runtime::frontend::Service, sent: &mut Vec<u8>| {
        while service
            .flush(|message| {
                sent.extend(commit_id(&message));
                Ok(())
            })
            .unwrap()
        {}
    };
    flush(&mut service, &mut sent);
    // The dispatcher's queue for this peer is full before the shard sends.
    service
        .try_reply(Class::Control, bound_frame(binding, 9))
        .unwrap();
    send(&mut outbound, bound_frame(binding, 1)).unwrap();
    send(&mut outbound, bound_frame(binding, 2)).unwrap();
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut now = Duration::from_millis(1);
    // Reply 1 is refused for capacity. The queued frame then leaves, so
    // reply 2 would fit, but it must wait behind reply 1's retry.
    outbound.poll(&mut cx, &mut port, now).unwrap();
    assert!(service.poll_command().unwrap());
    flush(&mut service, &mut sent);
    assert_eq!(sent, [9]);
    assert!(service.poll_command().unwrap());
    // The next turn observes the refusal and reports when it retries.
    now += Duration::from_millis(5);
    outbound.poll(&mut cx, &mut port, now).unwrap();
    assert_eq!(
        outbound.next_retry(now),
        Some(now + Duration::from_millis(10))
    );
    for _ in 0..64 {
        now += Duration::from_millis(5);
        outbound.poll(&mut cx, &mut port, now).unwrap();
        while service.poll_command().unwrap() {}
        flush(&mut service, &mut sent);
        if settled(&outbound) {
            break;
        }
    }
    assert!(settled(&outbound), "replies still queued: {sent:?}");
    assert_eq!(sent, [9, 1, 2]);
}

/// A stopped process or a dead connection takes nothing for a long time.
#[test]
fn clients_that_take_nothing_hold_up_only_their_own_replies() {
    let peers: Vec<_> = (0..21).map(|n| NodeId::from_bytes([20 + n; 16])).collect();
    let (mut service, mut port, _shard) = dispatcher_of(&peers, 1, None);
    let bindings: Vec<_> = (peers.iter())
        .map(|&peer| bind_peer(&mut service, peer))
        .collect();
    let (&well, stopped) = bindings.split_last().unwrap();
    let mut outbound = Outbound::new(peers.len(), 128 * 1024);
    let mut cx = Context::from_waker(Waker::noop());
    let mut sent = Vec::new();
    let mut turn = |outbound: &mut Outbound, now| {
        outbound.poll(&mut cx, &mut port, now).unwrap();
        let commands = std::iter::from_fn(|| service.poll_command().unwrap().then_some(())).count();
        let mut take = |message: Message| {
            if message.part_slice(0) != Some(well.peer.as_bytes()) {
                return Err(TrySendError::Full(message));
            }
            sent.extend(commit_id(&message));
            Ok(())
        };
        while service.flush(&mut take).unwrap() {}
        (commands, sent.len())
    };
    for id in 1..=8 {
        for &binding in stopped {
            send(&mut outbound, bound_frame(binding, id)).unwrap();
        }
    }
    let mut tries = [0; 2];
    for now in 1..=2000 {
        let (commands, _) = turn(&mut outbound, Duration::from_millis(now));
        tries[usize::from(now > 1000)] += commands;
    }
    assert!(
        tries[1] <= 20 * 7,
        "{tries:?}: each tries a few times a second"
    );
    // A reply to another client takes no more turns than without them.
    send(&mut outbound, bound_frame(well, 1)).unwrap();
    let (_, sent) = turn(&mut outbound, Duration::from_millis(2001));
    assert_eq!(sent, 1);
}

#[test]
fn a_client_that_takes_replies_again_gets_all_of_them_in_order() {
    let (mut service, mut port, _shard) = dispatcher(3);
    let binding = bind(&mut service);
    let mut outbound = Outbound::new(34, 128 * 1024);
    let mut cx = Context::from_waker(Waker::noop());
    let mut sent = Vec::new();
    for id in 1..=8 {
        send(&mut outbound, bound_frame(binding, id)).unwrap();
    }
    for now in 1..=1250 {
        outbound
            .poll(&mut cx, &mut port, Duration::from_millis(now))
            .unwrap();
        while service.poll_command().unwrap() {}
        let mut take = |message: Message| {
            sent.extend(commit_id(&message));
            Ok(())
        };
        while now > 1000 && service.flush(&mut take).unwrap() {}
    }
    // The longest wait before a try is 160 ms.
    assert_eq!(sent, [1, 2, 3, 4, 5, 6, 7, 8]);
    assert!(settled(&outbound));
}

#[test]
fn a_full_port_refuses_one_reply_a_turn_and_takes_the_rest_once_it_has_room() {
    // The port takes 16 control replies.
    let (mut service, mut port, _shard) = dispatcher(64);
    let mut outbound = Outbound::new(34, 128 * 1024);
    for peer in 0..5 {
        for id in 1..=8 {
            let route = Bytes::copy_from_slice(&[10 + peer; 16]);
            let frame = frame_id(Opcode::Commit, 0, id);
            let mut frames: Vec<_> = (0..4).map(|part| frame.part_bytes(part).unwrap()).collect();
            frames[0] = route;
            send(&mut outbound, Message::multipart(frames)).unwrap();
        }
    }
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let now = Duration::from_millis(1);
    outbound.poll(&mut cx, &mut port, now).unwrap();
    assert_eq!(outbound.control.unsent(), 24);
    assert!(outbound.port_refused());
    assert_eq!(outbound.next_retry(now), None, "room wakes it, no timer");
    // No time passes: whatever the dispatcher takes makes room for more.
    for left in [8, 0] {
        while service.poll_command().unwrap() {}
        outbound.poll(&mut cx, &mut port, now).unwrap();
        outbound.poll(&mut cx, &mut port, now).unwrap();
        assert_eq!(outbound.control.unsent(), left);
    }
    assert!(!outbound.port_refused());
}

/// A shard waker that counts its wakes.
#[derive(Default)]
struct Count(std::sync::atomic::AtomicUsize);

impl std::task::Wake for Count {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }
}

#[test]
fn a_result_collected_by_the_poll_that_reads_it_does_not_wake_the_shard() {
    let (mut service, mut port, _shard) = dispatcher(8);
    let mut outbound = Outbound::new(1, 128 * 1024);
    let count = std::sync::Arc::new(Count::default());
    let shard = std::task::Waker::from(count.clone());
    let mut cx = Context::from_waker(&shard);
    let woken = || count.0.load(std::sync::atomic::Ordering::Relaxed);
    // The port hands a reply over, and the dispatcher completes it.
    send(&mut outbound, frame(Opcode::Commit, 0)).unwrap();
    outbound
        .poll(&mut cx, &mut port, Duration::from_millis(1))
        .unwrap();
    while service.poll_command().unwrap() {}
    let before = woken();
    outbound
        .poll(&mut cx, &mut port, Duration::from_millis(2))
        .unwrap();
    assert!(settled(&outbound), "the reply did not settle");
    assert_eq!(woken(), before);
    // A result that another port caller collects still wakes the shard.
    send(&mut outbound, frame(Opcode::Commit, 0)).unwrap();
    outbound
        .poll(&mut cx, &mut port, Duration::from_millis(3))
        .unwrap();
    while service.poll_command().unwrap() {}
    let before = woken();
    let pending = port
        .try_reply(Class::Control, frame(Opcode::Commit, 0), 4096, 99)
        .unwrap();
    assert_eq!(woken(), before + 1);
    drop(pending);
}

#[test]
fn queued_replies_settle_within_two_turns_of_a_responsive_dispatcher() {
    use ozzy_proto::{GroupId, PartitionIncarnation, data::DataLimits, handshake};
    use ozzy_runtime::{
        dispatch::{Budget, Budgets},
        frontend::{
            Access, Dispatcher, DispatcherLimits, Kind, LinkIds, Placement, ReplyLimits,
            RoutingTable, Service,
        },
        replica_transport::QueueLimits,
    };
    let budgets = Budgets {
        data: Budget {
            queue_slots: 8,
            retained_messages: 8,
            bytes: 1024 * 1024,
        },
        control: Budget {
            queue_slots: 16,
            retained_messages: 16,
            bytes: 1024 * 1024,
        },
    };
    let (sender, _shard) = ozzy_runtime::frontend::data_channel(
        &omq_tokio::Context::new(),
        0,
        Kind::Client,
        Class::Control,
        ozzy_runtime::frontend::DataLaneLimits {
            slots: 8,
            maximum_retained_bytes: 128 * 1024,
            retained_budget_bytes: 1024 * 1024,
        },
    )
    .unwrap();
    let routes = RoutingTable::new(
        &[0],
        &[Placement {
            shard: 0,
            group: GroupId::from_bytes([10; 16]),
            partition: PartitionIncarnation::from_bytes([20; 16]),
        }],
        1,
        limits(),
    )
    .unwrap();
    let queue = QueueLimits {
        messages: 8,
        bytes: 1024 * 1024,
        message_bytes: 128 * 1024,
    };
    let dispatcher = Dispatcher::new(
        NodeId::from_bytes([9; 16]),
        routes,
        vec![(0, sender)],
        DispatcherLimits {
            peers: 2,

            replies: ReplyLimits {
                control: queue,
                data: queue,
            },
        },
    )
    .unwrap();
    let mut parameters =
        handshake::Parameters::streaming(DataLimits::default(), handshake::OWNER | 8).unwrap();
    parameters.capabilities |= handshake::OWNER_READ | (1 << 3) | (1 << 8);
    parameters.required_capabilities = 0;
    let mut service = Service::new(
        dispatcher,
        parameters,
        &[Access {
            peer: NodeId::from_bytes([4; 16]),
            kind: Kind::Broker,
        }],
        LinkIds::random(),
    )
    .unwrap();
    let mut port = service
        .port(&omq_tokio::Context::new(), 0, budgets)
        .unwrap();
    // Production sizing: 32 clients and the two other brokers.
    let mut outbound = Outbound::new(34, 128 * 1024);
    for _ in 0..8 {
        send(&mut outbound, frame(Opcode::Commit, 0)).unwrap();
    }
    assert!(matches!(
        send(&mut outbound, frame(Opcode::Commit, 0)),
        Err(TrySendError::Full(_))
    ));
    let mut cx = Context::from_waker(std::task::Waker::noop());
    let mut turns = 0;
    while !settled(&outbound) {
        turns += 1;
        assert!(
            turns <= 2,
            "queued replies still hold per-peer slots in turn {turns}"
        );
        outbound
            .poll(&mut cx, &mut port, Duration::from_millis(turns))
            .unwrap();
        while service.poll_command().unwrap() {}
    }
    assert!(send(&mut outbound, frame(Opcode::Commit, 0)).is_ok());
}

/// Publications that wait for the port.
fn waiting(outbound: &Outbound) -> usize {
    outbound.publications.queue.len()
}

/// A publication for the readers of `partition`.
fn records(partition: u8) -> Message {
    Message::multipart([
        Bytes::from(vec![partition; 32]),
        Bytes::new(),
        Bytes::new(),
        Bytes::from_static(b"records"),
    ])
}

#[test]
fn publications_of_many_partitions_wait_together_without_using_reply_capacity() {
    let mut outbound = Outbound::new(1, 2 * 1024 * 1024);
    for partition in 0..32 {
        send(&mut outbound, records(partition)).unwrap();
    }
    let partition = std::sync::Arc::new(Count::default());
    let waker = Waker::from(partition.clone());
    let refused = outbound.send(&Context::from_waker(&waker), To::Readers, records(32));
    let Err(TrySendError::Full(last)) = refused else {
        panic!("a partition keeps the publication that finds no place");
    };
    assert_eq!(last.part_slice(0), Some([32; 32].as_slice()));
    assert_eq!(last.part_slice(3), Some(b"records".as_slice()));
    assert!(settled(&outbound));
    send(&mut outbound, frame(Opcode::Appended, 0)).unwrap();
    assert!(!settled(&outbound));
    // The partition hears about the first free place.
    let budget = ozzy_runtime::dispatch::Budget {
        queue_slots: 2,
        retained_messages: 2,
        bytes: 64 * 1024,
    };
    let (_service, mut port, _shard) = dispatcher_with(1, Some(budget));
    let mut cx = Context::from_waker(Waker::noop());
    outbound.poll(&mut cx, &mut port, Duration::ZERO).unwrap();
    assert_eq!(waiting(&outbound), 30, "the port has room for two");
    assert_eq!(partition.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    send(&mut outbound, last).unwrap();
}

/// A slow broker holds up nothing for clients, nor the other way round.
#[test]
fn each_dispatcher_gets_only_what_is_for_its_peers() {
    let side = || Outbound::new(1, 2 * 1024 * 1024);
    let mut outbounds = Outbounds {
        envelope: limits(),
        clients: side(),
        others: vec![NodeId::from_bytes([4; 16])],
        brokers: side(),
    };
    let cx = Context::from_waker(Waker::noop());
    while outbounds.send(&cx, frame(Opcode::PreparePub, 32)).is_ok() {}
    while outbounds.send(&cx, frame(Opcode::PrepareOk, 0)).is_ok() {}
    assert_eq!(waiting(&outbounds.clients), 0);
    assert!(settled(&outbounds.clients));
    let client = NodeId::from_bytes([5; 16]);
    let mut reply = frame(Opcode::Appended, 0);
    reply.pop_front_payload();
    let reply = Message::with_prefix(Bytes::copy_from_slice(client.as_bytes()), reply);
    outbounds.send(&cx, records(1)).unwrap();
    outbounds.send(&cx, reply).unwrap();
    assert_eq!(waiting(&outbounds.clients), 1);
    assert_eq!(outbounds.clients.control.count(client), 1);
}

/// A reader that gets a record over both paths takes the first one, and the
/// live one costs the dispatcher less.
#[test]
fn publications_go_before_replayed_records() {
    let budget = ozzy_runtime::dispatch::Budget {
        queue_slots: 2,
        retained_messages: 2,
        bytes: 64 * 1024,
    };
    let (mut service, mut port, _shard) = dispatcher_with(1, Some(budget));
    let mut outbound = Outbound::new(1, 2 * 1024 * 1024);
    send(&mut outbound, frame(Opcode::Records, 8)).unwrap();
    send(&mut outbound, records(1)).unwrap();
    let mut cx = Context::from_waker(Waker::noop());
    // The dispatcher takes one message of the lane they share at a time. The
    // reply has its result once it was the one.
    for replies in [1, 1, 0] {
        outbound.poll(&mut cx, &mut port, Duration::ZERO).unwrap();
        assert_eq!(waiting(&outbound), 0);
        assert_eq!(outbound.data.count(NodeId::from_bytes([4; 16])), replies);
        service.poll_command().unwrap();
    }
}

#[test]
fn large_control_frames_cannot_consume_data_capacity() {
    let mut outbound = Outbound::new(1, 2 * 1024 * 1024);
    assert!(matches!(
        send(&mut outbound, frame(Opcode::Commit, 1024 * 1024 + 4096)),
        Err(TrySendError::Full(_))
    ));
    assert!(settled(&outbound));
}
