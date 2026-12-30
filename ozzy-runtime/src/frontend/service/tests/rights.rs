//! Clients whose rights a policy names: who may connect, which commands
//! reach a shard, and what a change of the policy does to a link.

use super::*;
use crate::frontend::dispatch::tests::fixture_for;
use crate::frontend::{SharedPolicy, WatchLimits};
use ozzy_proto::access::{Policy, Principal, PublicKey, Subject};
use ozzy_proto::{GroupId, PartitionIncarnation, TopicId, decode_packet, directory};

fn key(byte: u8) -> PublicKey {
    PublicKey::from_bytes([byte; 32]).unwrap()
}

/// A principal called after its key, which may read and write these topics.
fn principal(byte: u8, read: &[&str], write: &[&str]) -> Principal {
    let patterns = |names: &[&str]| names.iter().map(|name| name.parse().unwrap()).collect();
    Principal {
        name: format!("p{byte}"),
        keys: vec![key(byte)],
        read: patterns(read),
        write: patterns(write),
        ..Principal::default()
    }
}

/// The fixture's two partitions as the topics `orders` and `__own`.
fn catalog(placements: &[Placement]) -> TopicCatalog {
    let node = NodeId::from_bytes([9; 16]);
    let pages = ["orders", "__own"].iter().zip(placements).zip(1..);
    let pages = pages.map(|((name, placement), id)| directory::TopicPage {
        id: TopicId::from_bytes([id; 16]),
        name: (*name).to_owned(),
        partitioner_seed: 7,
        total: 1,
        policy: ozzy_proto::append::Policy::LocalDurable,
        max_delay_millis: None,
        brokers: vec![directory::BrokerEndpoint {
            node,
            peer: "inproc://peer".to_owned(),
            reader_pub: "inproc://readers".to_owned(),
            follower_pub: None,
        }],
        first: 0,
        partitions: vec![directory::TopicPartition {
            number: 0,
            group: placement.group,
            config_epoch: 1,
            incarnation: placement.partition,
            members: vec![node],
        }],
    });
    TopicCatalog::new(pages, 2, 2).unwrap()
}

/// A dispatcher that knows broker key 1 and admin key 2 for good, and the
/// clients of `principals`.
struct Fixture {
    service: Service,
    lanes: [crate::frontend::DataReceiver; 2],
    placements: [Placement; 2],
    configured: Policy,
    shared: SharedPolicy,
}

impl Fixture {
    fn new(principals: &[Principal]) -> Self {
        Self::with_room(2, principals)
    }

    /// As [`Self::new`], for up to `clients` clients.
    fn with_room(clients: usize, principals: &[Principal]) -> Self {
        let configured = Policy::configured([
            (Subject::Broker("one".into()), vec![key(1)]),
            (Subject::Admin("ops".into()), vec![key(2)]),
        ]);
        let configured = configured.unwrap();
        let shared = SharedPolicy::new(configured.with_principals(principals));
        let (mut dispatcher, lanes, placements, original) = fixture_for(clients);
        dispatcher.disconnect(original.peer);
        let mut service = Service::new(dispatcher, profile(handshake::OWNER | 8), &[], ids(99))
            .unwrap()
            .with_clients(clients, Some(&shared), [])
            .unwrap();
        service.install_catalog(catalog(&placements)).unwrap();
        let watches = WatchRegistry::new(
            WatchLimits {
                partitions: 2,
                peers: clients,
                registrations: 4,
                interests_per_registration: 2,
                pending_per_registration: 2,
            },
            placements.iter().map(|placement| directory::RouteState {
                group: placement.group,
                config_epoch: 1,
                partition: placement.partition,
                members: [service.local()].into(),
                view: 0,
                leader: None,
            }),
        );
        service.install_watches(watches.unwrap()).unwrap();
        Self {
            service,
            lanes,
            placements,
            configured,
            shared,
        }
    }

    /// Connect a client that holds key `byte`.
    fn connect(&mut self, byte: u8) -> Binding {
        let node = key(byte).node_id([byte; 8]);
        let roles = handshake::PRODUCER | handshake::CONSUMER;
        let id = ids(u64::from(byte));
        let mut remote =
            LinkSessions::with_ids(node, profile(roles), handshake::OWNER, 1, id).unwrap();
        let (binding, _) = begin(&mut self.service, &mut remote, node);
        self.replies();
        binding
    }

    fn change(&mut self, principals: &[Principal]) -> Vec<NodeId> {
        assert!(!self.service.admission().policy_changed());
        self.shared
            .replace(self.configured.with_principals(principals));
        assert!(self.service.admission().policy_changed());
        self.service.apply_policy()
    }

    /// The opcode of every queued reply, and the code of a NACK.
    fn replies(&mut self) -> Vec<(Opcode, Option<u16>)> {
        let mut sent = Vec::new();
        for _ in 0..4 {
            let flushed = self.service.flush(|message| {
                sent.push(message);
                Ok(())
            });
            flushed.unwrap();
        }
        let replies = sent.iter().map(|message| {
            let frames = std::array::from_fn::<_, 3, _>(|i| message.part_slice(i + 1).unwrap());
            let limits = DataLimits::default().envelope;
            let packet = decode_packet(&frames, limits).unwrap();
            let nack = nack::decode(packet, limits).ok();
            if let Some(nack) = &nack {
                assert_eq!(nack.retry, nack::RetryClass::Permanent);
            }
            (packet.envelope.opcode, nack.map(|nack| nack.code))
        });
        replies.collect()
    }

    /// Whether `message` reached a shard. If not, its sender was told that
    /// it has no right to it.
    fn reaches(&mut self, message: Message) -> bool {
        let received = self.service.receive(message, 4096);
        let replies = self.replies();
        match received {
            Ok(None) => {
                assert_eq!(replies, [(Opcode::Nack, Some(nack::code::UNAUTHORIZED))]);
                false
            }
            // The fixture has no lane for records: a routed APPEND ends there.
            Ok(Some(_)) | Err(ReceiveError::Dispatch(Rejection::Data(DataPressure::Closed))) => {
                assert!(replies.is_empty(), "{replies:?}");
                for lane in &mut self.lanes {
                    while lane.try_recv().unwrap().is_some() {}
                }
                true
            }
            Err(error) => panic!("{error}"),
        }
    }

    /// Whether the client may write to and read from the fixture's topics.
    fn access(&mut self, binding: Binding) -> [(bool, bool); 2] {
        self.placements.map(|placement| {
            let append = self.reaches(test_support::append(placement, binding));
            let subscribe = test_support::reader(placement, binding, Opcode::Subscribe);
            (append, self.reaches(subscribe))
        })
    }

    fn ask(&mut self, binding: Binding, metadata: &[u8], header: &[u8]) -> (Opcode, Option<u16>) {
        let request = Message::multipart([
            Bytes::copy_from_slice(binding.peer.as_bytes()),
            Bytes::copy_from_slice(header),
            Bytes::copy_from_slice(metadata),
            Bytes::new(),
        ]);
        self.service.receive(request, 4096).unwrap();
        let replies = self.replies();
        assert_eq!(replies.len(), 1);
        replies[0]
    }

    fn look_up(&mut self, binding: Binding, topic: &str) -> (Opcode, Option<u16>) {
        let mut metadata = Vec::with_capacity(256);
        let header = directory::encode_topic_request(
            test_support::envelope(Opcode::StateSnapshotRequest, binding),
            &directory::TopicRequest {
                name: topic.to_owned(),
                first: 0,
                maximum: 1,
            },
            &mut metadata,
            DataLimits::default().envelope,
            directory::Limits::default(),
        );
        self.ask(binding, &metadata, &header.unwrap())
    }

    fn watch(&mut self, binding: Binding, watch: u8, groups: &[GroupId]) -> (Opcode, Option<u16>) {
        let mut metadata = Vec::with_capacity(256);
        let header = directory::encode_request(
            test_support::envelope(Opcode::StateSnapshotRequest, binding),
            &directory::SnapshotRequest {
                watch: RequestId::from_bytes([watch; 16]),
                groups: groups.to_vec(),
            },
            &mut metadata,
            DataLimits::default().envelope,
            directory::Limits::default(),
        );
        self.ask(binding, &metadata, &header.unwrap())
    }
}

const REFUSED: (Opcode, Option<u16>) = (Opcode::Nack, Some(nack::code::UNAUTHORIZED));
const FOUND: (Opcode, Option<u16>) = (Opcode::StateSnapshot, None);

#[test]
fn only_holders_of_known_keys_connect() {
    let mut fixture = Fixture::new(&[principal(3, &[], &[])]);
    let node = |byte| key(byte).node_id([byte; 8]);
    assert!(fixture.service.admission().accepts(node(3)));
    let stranger = node(4);
    assert!(!fixture.service.admission().accepts(stranger));
    let mut remote = LinkSessions::with_ids(
        stranger,
        profile(handshake::PRODUCER),
        handshake::OWNER,
        1,
        ids(4),
    )
    .unwrap();
    let hello = Message::with_prefix(
        Bytes::copy_from_slice(stranger.as_bytes()),
        Message::multipart(remote.start(fixture.service.local()).unwrap()),
    );
    let refused = fixture.service.receive(hello, 4096);
    assert!(matches!(refused, Err(ReceiveError::Peer)));
    assert!(fixture.service.links().get(stranger).is_none());
    // It takes no client's place.
    fixture.connect(3);
    fixture.connect(2);
}

#[test]
fn a_command_without_its_right_never_reaches_a_shard() {
    let mut fixture = Fixture::new(&[principal(3, &["orders"], &[]), principal(4, &[], &["*"])]);
    let reader = fixture.connect(3);
    assert_eq!(fixture.access(reader), [(false, true), (false, false)]);
    let writer = fixture.connect(4);
    assert_eq!(fixture.access(writer), [(true, false), (false, false)]);

    let mut fixture = Fixture::new(&[]);
    let broker = fixture.connect(1);
    assert_eq!(fixture.access(broker), [(true, true), (true, true)]);
    // The brokers' own topics are not for admins either.
    let admin = fixture.connect(2);
    assert_eq!(fixture.access(admin), [(true, true), (false, false)]);
}

/// A client without a right on a topic cannot tell whether it exists.
#[test]
fn lookups_and_watches_need_any_right_on_the_topic() {
    let mut fixture = Fixture::new(&[
        principal(3, &["other"], &[]),
        principal(4, &["orders"], &[]),
    ]);
    let [orders, own] = fixture.placements.map(|placement| placement.group);
    let foreign = fixture.connect(3);
    assert_eq!(fixture.look_up(foreign, "orders"), REFUSED);
    assert_eq!(fixture.look_up(foreign, "missing"), REFUSED);
    let missing = fixture.look_up(foreign, "other");
    assert_eq!(missing, (Opcode::Nack, Some(nack::code::UNKNOWN_TOPIC)));
    assert_eq!(fixture.watch(foreign, 1, &[orders]), REFUSED);

    let reader = fixture.connect(4);
    assert_eq!(fixture.look_up(reader, "orders"), FOUND);
    assert_eq!(fixture.look_up(reader, "__own"), REFUSED);
    assert_eq!(fixture.watch(reader, 2, &[orders]), FOUND);
    assert_eq!(fixture.watch(reader, 3, &[orders, own]), REFUSED);
}

#[test]
fn a_changed_policy_retires_exactly_the_clients_it_touches() {
    let (kept, old) = (
        principal(3, &["orders"], &[]),
        principal(4, &["orders"], &[]),
    );
    let mut fixture = Fixture::new(&[kept.clone(), old]);
    let (steady, changed) = (fixture.connect(3), fixture.connect(4));
    let links = fixture.service.links();

    let new = principal(4, &[], &["orders"]);
    assert_eq!(fixture.change(&[kept.clone(), new]), [changed.peer]);
    assert_eq!(links.get(steady.peer).unwrap().binding, steady);
    assert!(links.get(changed.peer).is_none());
    // The old session is gone with what it was allowed.
    let subscribe = test_support::reader(fixture.placements[0], changed, Opcode::Subscribe);
    assert!(fixture.service.receive(subscribe, 4096).is_err());
    let again = fixture.connect(4);
    assert_eq!(fixture.access(again)[0], (true, false));

    // A principal without the key any more cannot come back.
    assert_eq!(fixture.change(&[kept]), [again.peer]);
    assert!(!fixture.service.admission().accepts(again.peer));
    assert_eq!(fixture.access(steady)[0], (false, true));
    // One nobody connected as changes no link.
    let other = principal(5, &["*"], &["*"]);
    let steady_principal = principal(3, &["orders"], &[]);
    assert_eq!(fixture.change(&[steady_principal, other]), []);
}

/// Refusals wait for room like other replies of the dispatcher, so a client
/// that reads none cannot make it queue more.
#[test]
fn a_refusal_waits_for_room_among_the_replies() {
    let mut fixture = Fixture::new(&[principal(3, &[], &[])]);
    let client = fixture.connect(3);
    // Equal replies share one place, so each request has its own ID.
    let original = test_support::append(fixture.placements[0], client);
    let append = |request: u8| {
        let mut frames = original.iter().collect::<Vec<_>>();
        let envelope = Envelope {
            request_id: Some(RequestId::from_bytes([request; 16])),
            ..test_support::envelope(Opcode::Append, client)
        };
        let limits = DataLimits::default().envelope;
        let header = envelope.encode_header(frames[2].len(), frames[3].len(), limits);
        frames[1] = Bytes::copy_from_slice(&header.unwrap());
        Message::multipart(frames)
    };
    let mut refused = 0;
    let held = loop {
        match fixture.service.receive(append(10 + refused), 4096) {
            Ok(None) => refused += 1,
            other => break other,
        }
        assert!(refused < 100, "refusals have no bound");
    };
    assert!(matches!(held, Err(ReceiveError::ReplyFull { peer, .. }) if peer == client.peer));
    assert_eq!(fixture.replies().len(), usize::from(refused));
    let received = fixture.service.receive(append(10 + refused), 4096);
    assert!(received.unwrap().is_none());
}

/// A partition the routes know and the catalog does not has no topic whose
/// rights could allow anything.
#[test]
fn a_partition_without_a_topic_is_nobodys() {
    let mut fixture = Fixture::new(&[principal(3, &["*"], &["*"])]);
    let client = fixture.connect(3);
    let catalog = fixture.service.directory.catalog.as_mut().unwrap();
    assert!(catalog.remove(fixture.placements[0].group));
    assert_eq!(fixture.access(client)[0], (false, false));
    let stray = Placement {
        partition: PartitionIncarnation::from_bytes([77; 16]),
        ..fixture.placements[1]
    };
    let append = test_support::append(stray, client);
    assert!(fixture.service.receive(append, 4096).unwrap().is_none());
}

/// Principals cannot take the last places, so administrators and brokers can
/// always take their rights away.
#[test]
fn the_last_places_are_for_administrators_and_brokers() {
    let mut fixture = Fixture::with_room(16, &[principal(3, &["*"], &["*"])]);
    let node = |byte: u8, n: u8| key(byte).node_id([n; 8]);
    let accepts = |fixture: &Fixture, node| fixture.service.admission().accepts(node);
    let roles = handshake::PRODUCER | handshake::CONSUMER;
    let connect = |fixture: &mut Fixture, node: NodeId, id| {
        let ids = ids(id);
        let mut remote =
            LinkSessions::with_ids(node, profile(roles), handshake::OWNER, 1, ids).unwrap();
        begin(&mut fixture.service, &mut remote, node);
        fixture.replies();
    };
    for n in 0..14 {
        assert!(accepts(&fixture, node(3, n)), "{n}");
        connect(&mut fixture, node(3, n), 1000 + u64::from(n));
    }
    assert!(!accepts(&fixture, node(3, 14)));
    for (byte, n) in [(1, 0), (2, 0)] {
        assert!(accepts(&fixture, node(byte, n)));
        connect(&mut fixture, node(byte, n), 2000 + u64::from(byte));
    }
    assert!(!accepts(&fixture, node(2, 1)));

    // It asks again and again. The log hears of it once.
    let refused = node(2, 1);
    let mut remote =
        LinkSessions::with_ids(refused, profile(roles), handshake::OWNER, 1, ids(3000)).unwrap();
    let local = fixture.service.local();
    for _ in 0..3 {
        let hello = Message::with_prefix(
            Bytes::copy_from_slice(refused.as_bytes()),
            Message::multipart(remote.start(local).unwrap()),
        );
        assert!(fixture.service.receive(hello, 4096).is_err());
    }
    let recent = crate::profiling::recent_logs();
    let told = "refuses clients: 16 of 16 places are taken";
    assert_eq!(
        recent.iter().filter(|entry| entry.message == told).count(),
        1
    );
}
