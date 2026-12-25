//! Consumer groups through the listener, kept in a groups topic on real
//! brokers.

use super::*;
use crate::api::tests::advertised_with_groups;
use crate::coordinator::Limits as GroupLimits;
use crate::groups::answering::{Answering, Bound, Bounds};
use crate::groups::{Groups, Keeping, asking::Asking, topic};
use crate::membership::tests::{join_request, read_join_answer, sync_request};
use crate::membership::{Join, JoinAnswer, Sync};
use crate::users::Directory;

/// Brokers with a groups topic beside the orders topic.
pub(super) async fn with_groups_topic(mode: DeploymentMode) -> ozzy_sim::broker::Cluster {
    ozzy_sim::broker::Cluster::configured(mode, None, |config| {
        let mut groups = config.topics["orders"].clone();
        groups.partitions = 4;
        groups.retention = ozzy_config::TopicRetention {
            max_age_secs: None,
            max_bytes: Some(8 * 1024 * 1024),
        };
        groups.deduplication = None;
        groups.delay = None;
        config.topics.insert(topic::NAME.to_owned(), groups);
    })
    .await
}

pub(super) fn keeping() -> Keeping {
    Keeping {
        limits: GroupLimits {
            initial_delay: Duration::from_millis(50),
            min_session: Duration::from_millis(100),
            ..GroupLimits::default()
        },
        writer: SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS),
        retry: RetryPolicy::default(),
        load_wait: Duration::from_secs(20),
        store_wait: Duration::from_secs(15),
        sweep: Duration::from_secs(60),
    }
}

/// Run `test` against a gateway with fresh groups on `listener`, as a
/// gateway that just started.
async fn with_groups(
    fixture: &Fixture,
    listener: TcpListener,
    test: impl AsyncFnOnce(SocketAddr, &Groups),
) {
    let groups = Groups::new(fixture.links.clone(), fixture.brokers.node(0), keeping());
    let address = listener.local_addr().unwrap();
    let bounded = tokio::time::timeout(Duration::from_secs(60), test(address, &groups));
    let workers = vec![(listener, &fixture.cluster)];
    tokio::select! {
        never = serve_grouped(fixture, workers, &groups, OPEN, Limits::default()) => match never {},
        finished = bounded => finished.expect("the gateway made no bounded progress"),
    }
}

/// Whom a gateway lets in, and where it looks its users up.
type Entrance<'d> = (&'d Door, Option<Directory>);

/// A trusted network's.
const OPEN: Entrance<'static> = (&Door::Open, None);

/// Serve each listener of `workers` with its cluster, as the connection
/// workers of one gateway do, and answer their group requests from
/// `groups`, all on this thread.
pub(super) async fn serve_grouped(
    fixture: &Fixture,
    workers: Vec<(TcpListener, &Cluster)>,
    groups: &Groups,
    (door, users): Entrance<'_>,
    limits: Limits,
) -> Infallible {
    let context = fixture.brokers.runtime.context();
    let outstanding = limits.connections * limits.pipelined;
    let bounds = Bounds {
        request_topics: limits.request_topics,
        request_partitions: limits.request_partitions,
        answering: outstanding * workers.len(),
        per_worker: outstanding,
        leader_wait: fixture.cluster.leader_wait(),
    };
    let bound = Bound::new(context, bounds).await.unwrap();
    let mut asking = Vec::new();
    for _ in &workers {
        let endpoint = bound.endpoint.clone();
        asking.push(
            Asking::connect(context, endpoint, outstanding)
                .await
                .unwrap(),
        );
    }
    let answering = Answering::new(groups, fixture.cluster.brokers(), users, bound, bounds);
    let serving = (workers.into_iter().zip(&asking)).map(async |((listener, cluster), asking)| {
        let incoming = Incoming::Listener(listener);
        let served = serve(incoming, cluster, Some(asking), door, limits).await;
        panic!("the listener stopped: {served:?}");
    });
    tokio::select! {
        _ = futures::future::join_all(serving) => unreachable!(),
        never = answering.serve() => never,
    }
}

impl Client {
    /// Send `body` as a request of `api` and give the answer's body.
    async fn call(&mut self, api: Api, version: i16, body: &[u8]) -> Vec<u8> {
        self.send(&request_of(api, version, 7, |writer| writer.raw(body)))
            .await;
        let (correlation, mut bytes) = self.answer().await;
        assert_eq!(correlation, 7);
        if api.flexible(version) {
            assert_eq!(bytes.remove(0), 0, "no header tags");
        }
        bytes
    }

    /// Join with `join`, again while the coordinator loads or is not known.
    pub(super) async fn join(&mut self, version: i16, join: &Join<'_>) -> JoinAnswer {
        loop {
            let body = self
                .call(Api::JoinGroup, version, &join_request(version, join))
                .await;
            let answer = read_join_answer(&body, version);
            if !matches!(
                answer.error,
                error::COORDINATOR_LOAD_IN_PROGRESS | error::COORDINATOR_NOT_AVAILABLE
            ) {
                return answer;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// A new member's join: first for its ID, then with it.
    pub(super) async fn join_new(&mut self, group: &str) -> JoinAnswer {
        let asked = join_of(group, "");
        let given = self.join(5, &asked).await;
        assert_eq!(given.error, error::MEMBER_ID_REQUIRED);
        self.join(5, &join_of(group, &given.member)).await
    }

    /// The error and assignment of a `SyncGroup` v5.
    async fn sync(&mut self, sync: &Sync<'_>) -> (i16, Vec<u8>) {
        let body = self.call(Api::SyncGroup, 5, &sync_request(5, sync)).await;
        let mut reader = Reader::new(&body);
        assert_eq!(reader.i32(), Ok(0));
        let error = reader.i16().unwrap();
        let _kind = reader.nullable_string(true).unwrap();
        let _protocol = reader.nullable_string(true).unwrap();
        let assignment = reader.nullable_bytes(true).unwrap().unwrap().to_vec();
        (error, assignment)
    }

    /// The code of a `Heartbeat` v4, asked again while the coordinator
    /// loads or is not known.
    pub(super) async fn heartbeat(&mut self, group: &str, generation: i32, member: &str) -> i16 {
        loop {
            let mut body = Vec::new();
            let mut writer = crate::wire::Writer::new(&mut body);
            writer.string(group, true);
            writer.i32(generation);
            writer.string(member, true);
            writer.nullable_string(None, true);
            writer.tags(true);
            let answer = self.call(Api::Heartbeat, 4, &body).await;
            let code = i16::from_be_bytes([answer[4], answer[5]]);
            if !matches!(
                code,
                error::COORDINATOR_LOAD_IN_PROGRESS | error::COORDINATOR_NOT_AVAILABLE
            ) {
                return code;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// `(error, node, host, port)` of a `FindCoordinator` v0, asked again
    /// until a leader is known.
    pub(super) async fn find(&mut self, group: &str) -> (i16, i32, String, i32) {
        loop {
            let mut body = Vec::new();
            crate::wire::Writer::new(&mut body).string(group, false);
            let answer = self.call(Api::FindCoordinator, 0, &body).await;
            let mut reader = Reader::new(&answer);
            let error = reader.i16().unwrap();
            let node = reader.i32().unwrap();
            let host = reader.string(false).unwrap().to_owned();
            let port = reader.i32().unwrap();
            if error != error::COORDINATOR_NOT_AVAILABLE {
                return (error, node, host, port);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

pub(super) fn join_of<'a>(group: &'a str, member: &'a str) -> Join<'a> {
    Join {
        group,
        session_ms: 10_000,
        rebalance_ms: 10_000,
        member,
        instance: None,
        protocol_type: "consumer",
        protocols: vec![("range", b"meta")],
    }
}

fn sync_of<'a>(group: &'a str, answer: &'a JoinAnswer, assigned: &'a [u8]) -> Sync<'a> {
    Sync {
        group,
        generation: answer.generation,
        member: &answer.member,
        instance: None,
        protocol_type: Some("consumer"),
        protocol: Some("range"),
        assignments: if answer.members.is_empty() {
            Vec::new()
        } else {
            vec![(&answer.member, assigned)]
        },
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_group_forms_and_survives_a_gateway_restart() {
    let (fixture, listener) = fixture(with_groups_topic(DeploymentMode::Single).await).await;
    let mut kept = None;
    with_groups(&fixture, listener, async |address, _| {
        let mut client = Client::connect(address).await;
        client.send(&versions_request(3, 1)).await;
        let (_, bytes) = client.answer().await;
        let listed = versions_answer(&mut Reader::new(&bytes), 3);
        assert_eq!(listed, (error::NONE, advertised_with_groups()));
        // The groups topic is the gateway's own: Kafka clients cannot name it.
        let named = client.metadata(9, Some(&[topic::NAME])).await;
        assert_eq!(named.topics[0].error, error::UNKNOWN_TOPIC_OR_PARTITION);
        let found = client.find("orders-app").await;
        assert_eq!(found, (error::NONE, 0, "gateway-0.test".to_owned(), 9092));
        let joined = client.join_new("orders-app").await;
        assert_eq!((joined.error, joined.generation), (error::NONE, 1));
        assert_eq!(joined.leader, joined.member);
        let synced = client.sync(&sync_of("orders-app", &joined, b"p0,p1")).await;
        assert_eq!(synced, (error::NONE, b"p0,p1".to_vec()));
        let beat = client.heartbeat("orders-app", 1, &joined.member).await;
        assert_eq!(beat, error::NONE);
        kept = Some(joined);
    })
    .await;
    let joined = kept.unwrap();
    // A new gateway reads the group back from the groups topic: the member
    // carries on in its generation, with its assignment.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    with_groups(&fixture, listener, async |address, _| {
        let mut client = Client::connect(address).await;
        let beat = client.heartbeat("orders-app", 1, &joined.member).await;
        assert_eq!(beat, error::NONE);
        let synced = client.sync(&sync_of("orders-app", &joined, b"")).await;
        assert_eq!(synced, (error::NONE, b"p0,p1".to_vec()));
        // Leaving empties the group.
        let mut body = Vec::new();
        let mut writer = crate::wire::Writer::new(&mut body);
        writer.string("orders-app", true);
        writer.count(Some(1), true);
        writer.string(&joined.member, true);
        writer.nullable_string(None, true);
        writer.nullable_string(None, true);
        writer.tags(true);
        writer.tags(true);
        let left = client.call(Api::LeaveGroup, 5, &body).await;
        let mut reader = Reader::new(&left);
        assert_eq!((reader.i32(), reader.i16()), (Ok(0), Ok(0)));
        let beat = client.heartbeat("orders-app", 1, &joined.member).await;
        assert_eq!(beat, error::UNKNOWN_MEMBER_ID);
    })
    .await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_second_member_rebalances_the_first_through_held_joins() {
    let (fixture, listener) = fixture(with_groups_topic(DeploymentMode::Single).await).await;
    with_groups(&fixture, listener, async |address, _| {
        let mut first = Client::connect(address).await;
        let mut second = Client::connect(address).await;
        let one = first.join_new("billing").await;
        assert_eq!(
            first.sync(&sync_of("billing", &one, b"all")).await.0,
            error::NONE
        );
        // The second member's join waits for the first to join again.
        let given = second.join(5, &join_of("billing", "")).await;
        let asked = join_of("billing", &given.member);
        second
            .send(&request_of(Api::JoinGroup, 5, 7, |writer| {
                writer.raw(&join_request(5, &asked));
            }))
            .await;
        let beat = first.heartbeat("billing", 1, &one.member).await;
        assert_eq!(beat, error::REBALANCE_IN_PROGRESS);
        let again = first.join(5, &join_of("billing", &one.member)).await;
        assert_eq!((again.generation, again.members.len()), (2, 2));
        let (_, body) = second.answer().await;
        let theirs = read_join_answer(&body, 5);
        assert_eq!((theirs.generation, theirs.leader), (2, one.member.clone()));
        assert_eq!(theirs.members, []);
    })
    .await;
    fixture.shutdown().await;
}

/// A member whose connection closed while its join was held does not stay
/// until the rebalance ends.
#[tokio::test(flavor = "current_thread")]
async fn a_held_join_ends_with_its_connection() {
    let (fixture, listener) = fixture(with_groups_topic(DeploymentMode::Single).await).await;
    with_groups(&fixture, listener, async |address, groups| {
        let mut first = Client::connect(address).await;
        let one = first.join_new("billing").await;
        let synced = first.sync(&sync_of("billing", &one, b"all")).await;
        assert_eq!(synced.0, error::NONE);
        let mut second = Client::connect(address).await;
        let given = second.join(5, &join_of("billing", "")).await;
        let asked = Join {
            session_ms: 200,
            rebalance_ms: 600_000,
            ..join_of("billing", &given.member)
        };
        second
            .send(&request_of(Api::JoinGroup, 5, 7, |writer| {
                writer.raw(&join_request(5, &asked));
            }))
            .await;
        let members = || groups.describe("billing").unwrap().members.len();
        while members() < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        // It holds its place while its client waits.
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(members(), 2);
        drop(second);
        while members() > 1 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let again = first.join(5, &join_of("billing", &one.member)).await;
        assert_eq!((again.generation, again.members.len()), (2, 1));
    })
    .await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn only_the_gateway_beside_the_leader_coordinates_a_group() {
    let (fixture, listener) = fixture(with_groups_topic(DeploymentMode::Three).await).await;
    with_groups(&fixture, listener, async |address, groups| {
        let mut client = Client::connect(address).await;
        // A group whose partition another broker leads, and one this
        // gateway's broker leads.
        let mut local = None;
        let mut remote = None;
        while local.is_none() || remote.is_none() {
            for index in 0..64 {
                let name = format!("group-{index}");
                match groups.coordinator(&name) {
                    Ok(node) if node == fixture.brokers.node(0) => local = Some(name),
                    Ok(node) => remote = Some((name, node)),
                    Err(_) => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let (remote, node) = remote.unwrap();
        let position = (0..3)
            .find(|index| fixture.brokers.node(*index) == node)
            .unwrap();
        let (error, id, host, port) = client.find(&remote).await;
        assert_eq!(error, error::NONE);
        assert_eq!(id, i32::try_from(position).unwrap());
        assert_eq!(host, format!("gateway-{position}.test"));
        assert_eq!(port, 9092 + id);
        let refused = client.join(5, &join_of(&remote, "")).await;
        assert_eq!(refused.error, error::NOT_COORDINATOR);
        let local = local.unwrap();
        assert_eq!(client.find(&local).await.1, 0);
        assert_eq!(client.join_new(&local).await.generation, 1);
    })
    .await;
    fixture.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn without_a_groups_topic_group_requests_close_the_connection() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let body = join_request(5, &join_of("g", ""));
        client
            .send(&request_of(Api::JoinGroup, 5, 1, |writer| {
                writer.raw(&body);
            }))
            .await;
        client.closed().await;
    })
    .await;
}

/// Run `test` against one gateway beside each broker of `fixture`, given
/// their addresses in broker order and their groups.
async fn with_three(fixture: &Fixture, test: impl AsyncFnOnce(&[SocketAddr], &[Groups])) {
    with_three_keeping(fixture, &keeping(), test).await;
}

/// [`with_three`], with groups kept as `keeping` says.
async fn with_three_keeping(
    fixture: &Fixture,
    keeping: &Keeping,
    test: impl AsyncFnOnce(&[SocketAddr], &[Groups]),
) {
    let groups: Vec<Groups> = (0..3)
        .map(|index| {
            let node = fixture.brokers.node(index);
            Groups::new(fixture.links.clone(), node, keeping.clone())
        })
        .collect();
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
    }
    let addresses: Vec<_> = listeners.iter().map(|l| l.local_addr().unwrap()).collect();
    let serving = futures::future::join_all(listeners.into_iter().zip(&groups).map(
        async |(listener, groups)| {
            let workers = vec![(listener, &fixture.cluster)];
            match serve_grouped(fixture, workers, groups, OPEN, Limits::default()).await {}
        },
    ));
    let bounded = tokio::time::timeout(Duration::from_secs(60), test(&addresses, &groups));
    tokio::select! {
        _ = serving => unreachable!(),
        finished = bounded => finished.expect("the gateways made no bounded progress"),
    }
}

/// The broker index whose gateway coordinates `group`, once the first of
/// `groups` names it and it knows so itself.
async fn coordinating(fixture: &Fixture, groups: &[Groups], group: &str) -> usize {
    loop {
        if let Ok(node) = groups[0].coordinator(group) {
            let index = (0..3)
                .find(|index| fixture.brokers.node(*index) == node)
                .unwrap();
            if groups[index].coordinator(group) == Ok(node) {
                return index;
            }
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn the_next_leader_s_gateway_takes_a_group_over_in_its_generation() {
    let (fixture, _listener) = fixture(with_groups_topic(DeploymentMode::Three).await).await;
    with_three(&fixture, async |addresses, groups| {
        let first = coordinating(&fixture, groups, "orders-app").await;
        let mut client = Client::connect(addresses[first]).await;
        assert_eq!(
            client.find("orders-app").await.1,
            i32::try_from(first).unwrap()
        );
        let joined = client.join_new("orders-app").await;
        let synced = client.sync(&sync_of("orders-app", &joined, b"p0")).await;
        assert_eq!(synced, (error::NONE, b"p0".to_vec()));
        // Its broker loses the lead of the group's partition.
        fixture.brokers.isolate(first, true);
        let next = loop {
            let next = coordinating(&fixture, groups, "orders-app").await;
            if next != first {
                break next;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        // The old gateway stops coordinating; the new one carries on.
        let mut old = Client::connect(addresses[first]).await;
        let mut beat = old.heartbeat("orders-app", 1, &joined.member).await;
        while beat == error::NONE {
            tokio::time::sleep(Duration::from_millis(10)).await;
            beat = old.heartbeat("orders-app", 1, &joined.member).await;
        }
        assert_eq!(beat, error::NOT_COORDINATOR);
        let mut moved = Client::connect(addresses[next]).await;
        assert_eq!(
            moved.find("orders-app").await.1,
            i32::try_from(next).unwrap()
        );
        let mut beat = moved.heartbeat("orders-app", 1, &joined.member).await;
        while beat == error::NOT_COORDINATOR {
            tokio::time::sleep(Duration::from_millis(10)).await;
            beat = moved.heartbeat("orders-app", 1, &joined.member).await;
        }
        assert_eq!(beat, error::NONE);
        let synced = moved.sync(&sync_of("orders-app", &joined, b"")).await;
        assert_eq!(synced, (error::NONE, b"p0".to_vec()));
        fixture.brokers.isolate(first, false);
    })
    .await;
    fixture.shutdown().await;
}

pub(super) mod offsets;
