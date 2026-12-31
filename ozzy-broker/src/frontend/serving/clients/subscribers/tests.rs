use super::*;
use omq_tokio::{Context, Options, ReconnectPolicy, SocketType};
use std::collections::BTreeSet;

const TOPIC: [u8; 32] = [7; 32];
const NONE: [u64; 0] = [];

fn node(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 16])
}

/// Grants of one shard admitting `readers` to the live `TOPIC`.
fn grants(readers: &[NodeId]) -> ReaderGrants {
    let grants = ReaderGrants::new([0]);
    grant(&grants, readers);
    grants
}

fn grant(grants: &ReaderGrants, readers: &[NodeId]) {
    let readers = readers.iter().copied().collect::<BTreeSet<_>>();
    grants.shard(0).unwrap().set(TOPIC, readers);
}

fn topic() -> Bytes {
    Bytes::copy_from_slice(&TOPIC)
}

fn subscribe(held: &mut Held, connection_id: u64) {
    held.observe(&MonitorEvent::SubscribeReceived {
        connection_id,
        prefix: topic(),
    });
}

fn cancel(held: &mut Held, connection_id: u64) {
    held.observe(&MonitorEvent::UnsubscribeReceived {
        connection_id,
        prefix: topic(),
    });
}

/// Connection 1 of `reader` holds `TOPIC`; connection 2 of another node
/// holds nothing.
fn holding(reader: NodeId) -> Held {
    let mut held = Held::default();
    held.rebuild([
        (1, Some(reader), Vec::new()),
        (2, Some(node(2)), Vec::new()),
    ]);
    subscribe(&mut held, 1);
    held
}

#[test]
fn a_topic_held_after_its_subscription_ended_costs_the_connection_at_the_second_check() {
    let reader = node(1);
    let grants = grants(&[reader]);
    let mut held = holding(reader);
    assert_eq!(held.check(&grants), NONE);
    grant(&grants, &[]);
    assert_eq!(held.check(&grants), NONE, "no grace to cancel");
    assert_eq!(held.check(&grants), [1]);
    assert_eq!(held.check(&grants), NONE);
    assert_eq!(
        held.connections.keys().copied().collect::<Vec<_>>(),
        [2],
        "a closed connection is forgotten; one holding nothing stays"
    );
}

#[test]
fn a_cancel_or_a_new_subscription_within_the_grace_keeps_the_connection() {
    let reader = node(1);
    let grants = grants(&[]);
    let mut held = holding(reader);
    subscribe(&mut held, 1);
    assert_eq!(held.check(&grants), NONE);
    cancel(&mut held, 1);
    assert_eq!(held.check(&grants), NONE, "one CANCEL ends every repeat");

    let mut held = holding(reader);
    assert_eq!(held.check(&grants), NONE);
    cancel(&mut held, 1);
    assert_eq!(held.check(&grants), NONE);

    let mut held = holding(reader);
    assert_eq!(held.check(&grants), NONE);
    grant(&grants, &[reader]);
    assert_eq!(held.check(&grants), NONE);
    grant(&grants, &[]);
    assert_eq!(held.check(&grants), NONE, "the grace starts over");
}

/// The leaders of many partitions change one after another. The client cancels
/// each of their topics soon, but there is one at every check.
#[test]
fn each_revoked_topic_has_a_grace_of_its_own() {
    let reader = node(1);
    let grants = grants(&[reader]);
    let mut held = holding(reader);
    for moved in 1..=4 {
        let prefix = Bytes::from(vec![moved; 32]);
        held.observe(&MonitorEvent::SubscribeReceived {
            connection_id: 1,
            prefix: prefix.clone(),
        });
        let shard = grants.shard(0).unwrap();
        shard.set([moved; 32], BTreeSet::new());
        assert_eq!(held.check(&grants), NONE, "topic {moved}");
        held.observe(&MonitorEvent::UnsubscribeReceived {
            connection_id: 1,
            prefix,
        });
    }
}

#[test]
fn a_topic_whose_incarnation_ended_is_harmless_to_hold() {
    let grants = grants(&[]);
    grants.shard(0).unwrap().end(TOPIC);
    let mut held = holding(node(1));
    assert_eq!(held.check(&grants), NONE);
    assert_eq!(held.check(&grants), NONE);
}

#[test]
fn a_rebuild_keeps_the_grace() {
    let reader = node(1);
    let grants = grants(&[]);
    let mut held = holding(reader);
    assert_eq!(held.check(&grants), NONE);
    held.rebuild([
        (1, Some(reader), vec![topic()]),
        (3, Some(reader), vec![topic()]),
        (4, None, vec![topic()]),
    ]);
    assert_eq!(
        held.connections.keys().copied().collect::<Vec<_>>(),
        [1, 3, 4]
    );
    assert_eq!(held.check(&grants), [1], "a lag does not restart the grace");
    assert_eq!(held.check(&grants), [3, 4]);
}

/// Watch until the table has one connection, which holds `topics`.
async fn until(subscribers: &mut Subscribers<'_>, topics: &[[u8; 32]]) {
    let expected = (topics.iter())
        .map(|topic| Bytes::copy_from_slice(topic))
        .collect::<BTreeSet<_>>();
    let holds = |held: &Held| {
        let mut connections = held.connections.values();
        connections.next().is_some_and(|one| one.topics == expected) && connections.next().is_none()
    };
    while !holds(&subscribers.held) {
        let watched = subscribers.next().await;
        subscribers.turn(watched).await.unwrap();
    }
}

#[tokio::test]
async fn a_lagged_monitor_rebuilds_the_table_and_resumes_after_the_snapshot() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let reader = node(1);
        let grants = grants(&[reader]);
        let (other, third) = ([8; 32], [9; 32]);
        let omq = Context::new();
        let options = Options::default().linger(Duration::ZERO);
        let publisher = omq.socket(SocketType::Pub, options.clone().monitor_capacity(2));
        let monitor = publisher.monitor();
        publisher.bind("inproc://subscribers-lag").await.unwrap();
        let identity = ozzy_runtime::transport::peer_identity(reader);
        let subscriber = omq.socket(SocketType::Sub, options.identity(identity));
        for prefix in [TOPIC, other, third] {
            let prefix = Bytes::copy_from_slice(&prefix);
            subscriber.subscribe(prefix).await.unwrap();
        }
        subscriber
            .connect("inproc://subscribers-lag")
            .await
            .unwrap();
        publisher
            .wait_subscribed(3, Duration::from_secs(5))
            .await
            .unwrap();

        let lags = profiling::totals().get(Event::ReaderSubscriptionLag);
        let mut subscribers = Subscribers::new(&publisher, &grants, monitor);
        until(&mut subscribers, &[TOPIC, other, third]).await;
        assert!(profiling::totals().get(Event::ReaderSubscriptionLag) > lags);
        let nodes: Vec<_> = (subscribers.held.connections.values())
            .map(|connection| connection.node)
            .collect();
        assert_eq!(nodes, [Some(reader)]);

        let cancel = Bytes::copy_from_slice(&other);
        subscriber.unsubscribe(cancel).await.unwrap();
        until(&mut subscribers, &[TOPIC, third]).await;
    })
    .await
    .expect("rebuilding a lagged subscription table stalled");
}

#[tokio::test]
async fn a_client_whose_rights_changed_loses_its_topics_at_once() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (revoked, other) = (node(1), node(2));
        let grants = grants(&[revoked, other]);
        let omq = Context::new();
        let options = Options::default().linger(Duration::ZERO);
        let publisher = omq.socket(SocketType::Pub, options.clone());
        let monitor = publisher.monitor();
        publisher.bind("inproc://subscribers-cut").await.unwrap();
        let mut sockets = Vec::new();
        for reader in [revoked, other] {
            let identity = ozzy_runtime::transport::peer_identity(reader);
            let options = options
                .clone()
                .identity(identity)
                .reconnect(ReconnectPolicy::Disabled);
            let socket = omq.socket(SocketType::Sub, options);
            socket.subscribe(topic()).await.unwrap();
            socket.connect("inproc://subscribers-cut").await.unwrap();
            sockets.push(socket);
        }
        let mut subscribers = Subscribers::new(&publisher, &grants, monitor);
        let held = |subscribers: &Subscribers<'_>| {
            let connections = subscribers.held.connections.values();
            connections
                .map(|connection| connection.topics.len())
                .sum::<usize>()
        };
        while held(&subscribers) < 2 {
            let watched = subscribers.next().await;
            subscribers.turn(watched).await.unwrap();
        }
        subscribers.cut(&[revoked]).await.unwrap();
        assert!(!grants.admits(&TOPIC, revoked));
        assert!(grants.admits(&TOPIC, other));
        let nodes = |held: &Held| {
            let connections = held.connections.values();
            connections.map(|held| held.node).collect::<Vec<_>>()
        };
        assert_eq!(nodes(&subscribers.held), [Some(other)]);
        let frame = || omq_tokio::Message::multipart([topic(), Bytes::from_static(b"x")]);
        publisher.send(frame()).await.unwrap();
        sockets[1].recv().await.unwrap();
        let late = tokio::time::timeout(Duration::from_millis(50), sockets[0].recv()).await;
        assert!(!matches!(late, Ok(Ok(_))), "a revoked client got a record");
    })
    .await
    .expect("cutting a client off stalled");
}
