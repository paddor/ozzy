//! The listener over TCP loopback, in front of real brokers on inproc
//! endpoints and memory storage.

use super::*;
use crate::api::tests::{advertised, request, request_of, versions_answer, versions_request};
use crate::api::{Api, error, sentinel};
use crate::catalog::Class;
use crate::cluster::View;
use crate::configs;
use crate::metadata::tests::{Answer, answer, body};
use crate::metadata::{BROKERS, CONTROLLERS, Describe};
use crate::wire::Reader;
use crate::writers::Producing;
use ozzy::{BrokerLinks, RetryPolicy, SdkClock, SharedTopicWriterConfig, admin::Admin};
use ozzy_broker::log::LogRole;
use ozzy_config::DeploymentMode;
use std::net::SocketAddr;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

mod altering;
mod fetch;
mod groups;
mod growing;
mod leading;
mod pipelined;
mod produce;
mod topics;
mod transactions;
mod users;

const TOPIC: &str = "orders";
const GROUPS: &str = crate::groups::NAME;
const TRANSACTIONS: &str = crate::transactions::NAME;
const PARTITIONS: i32 = 4;

/// A connection, encrypted or not.
trait Duplex: AsyncRead + AsyncWrite + Unpin {}

impl<S: AsyncRead + AsyncWrite + Unpin> Duplex for S {}

/// One Kafka client connection.
struct Client(Box<dyn Duplex>);

impl Client {
    async fn connect(address: SocketAddr) -> Self {
        let stream = TcpStream::connect(address).await.unwrap();
        stream.set_nodelay(true).unwrap();
        Self(Box::new(stream))
    }

    async fn send(&mut self, bytes: &[u8]) {
        self.0.write_all(bytes).await.unwrap();
        self.0.flush().await.unwrap();
    }

    /// The next answer: its correlation ID and a copy of its body.
    async fn answer(&mut self) -> (i32, Vec<u8>) {
        let size = self.0.read_i32().await.unwrap();
        let mut bytes = vec![0; usize::try_from(size).unwrap()];
        self.0.read_exact(&mut bytes).await.unwrap();
        let correlation = i32::from_be_bytes(bytes[..4].try_into().unwrap());
        (correlation, bytes[4..].to_vec())
    }

    /// Wait until the gateway closes the connection without an answer.
    async fn closed(mut self) {
        let mut rest = Vec::new();
        // A reset counts as closed too.
        let _ = self.0.read_to_end(&mut rest).await;
        assert_eq!(rest, [0_u8; 0], "closed without an answer");
    }

    async fn metadata(&mut self, version: i16, topics: Option<&[&str]>) -> Answer {
        let correlation = 1000 + i32::from(version);
        let asked = request_of(Api::Metadata, version, correlation, |writer| {
            body(writer, version, topics);
        });
        self.send(&asked).await;
        let (echoed, bytes) = self.answer().await;
        assert_eq!(echoed, correlation);
        let mut reader = Reader::new(&bytes);
        reader.tags(version >= 9).unwrap();
        answer(&mut reader, version)
    }
}

/// Brokers, the gateway's view of them, and where it listens.
struct Fixture {
    brokers: ozzy_sim::broker::Cluster,
    links: BrokerLinks,
    address: SocketAddr,
    cluster: Cluster,
}

/// What topics created in `deployment` have, as `Settings` reads it.
pub(crate) fn class(deployment: &ozzy_config::Deployment) -> Class {
    let created = deployment.runtime_topics;
    let dedup = created.and_then(|class| class.deduplication);
    let dedup = dedup.map(|dedup| [dedup.window_millis, dedup.max_entries, dedup.max_bytes]);
    let segment_bytes = created.map_or(0, |class| class.segment_bytes);
    Class::new(deployment.brokers.len(), segment_bytes, dedup)
}

/// Run `test` against a gateway beside broker 0 of a `mode` deployment.
async fn serving(mode: DeploymentMode, limits: Limits, test: impl AsyncFnOnce(&Fixture)) {
    serving_on(ozzy_sim::broker::Cluster::new(mode).await, limits, test).await;
}

/// Run `test` against a gateway beside broker 0 of `brokers`.
async fn serving_on(
    brokers: ozzy_sim::broker::Cluster,
    limits: Limits,
    test: impl AsyncFnOnce(&Fixture),
) {
    let (fixture, listener) = fixture(brokers).await;
    let bounded = tokio::time::timeout(Duration::from_secs(60), test(&fixture));
    tokio::select! {
        served = serve(Incoming::Listener(listener), &fixture.cluster, None, &Door::Open, limits) => {
            panic!("the listener stopped: {served:?}");
        }
        finished = bounded => finished.expect("the gateway made no bounded progress"),
    }
    fixture.shutdown().await;
}

/// What the gateway tells of [`TOPIC`]'s configs.
const TOPIC_CONFIGS: configs::Topic = configs::Topic {
    segment_bytes: 8 << 20,
    retention_secs: Some(3600),
    retention_bytes: None,
    copies: 1,
    created: false,
};

/// The gateway's links and cluster view beside broker 0 of `brokers`, and
/// its listener.
async fn fixture(brokers: ozzy_sim::broker::Cluster) -> (Fixture, TcpListener) {
    let (links, cluster, listener) = gateway(&brokers, 0).await;
    let address = listener.local_addr().unwrap();
    let fixture = Fixture {
        brokers,
        links,
        address,
        cluster,
    };
    (fixture, listener)
}

/// The partitions a gateway routes and writes at once, if the deployment does
/// not need more.
const ROOM: usize = 8;

/// The links, cluster view, and listener of a gateway beside broker
/// `index` of `brokers`.
async fn gateway(
    brokers: &ozzy_sim::broker::Cluster,
    index: usize,
) -> (BrokerLinks, Cluster, TcpListener) {
    let limit = ozzy_sim::client::DATA_LIMITS;
    let checked = &brokers.configs[index].0;
    let deployment = checked.deployment.deployment();
    let own = [GROUPS, TRANSACTIONS].map(|name| deployment.topics.get(name));
    let own = own.map(|topic| topic.map_or(0, |topic| topic.partitions as usize));
    let room = ROOM.max(PARTITIONS as usize + own[0] + own[1]);
    let mut config = ozzy_sim::client::links_config(checked, room, SdkClock::default(), limit);
    // As a gateway configures itself: a writer for each partition, and more for
    // transactions.
    let each = if own[1] == 0 { 1 } else { 3 };
    config.append.as_mut().unwrap().writers = room * each;
    // Fetch and ListOffsets readers, and those still closing.
    let mut reader = config.reader.unwrap();
    reader.subscriptions = 64;
    let brokers_count = config.brokers.len();
    reader.bytes = reader.reservation_bytes(limit, brokers_count).unwrap();
    config.reader = Some(reader);
    let links = BrokerLinks::connect(&brokers.runtime, config)
        .await
        .unwrap();
    let nodes = (0..brokers.configs.len()).map(|index| brokers.node(index));
    let view = View {
        cluster: "test-cluster".to_owned(),
        local: brokers.node(index),
        gateways: nodes
            .enumerate()
            .map(|(index, node)| (node, format!("gateway-{index}.test:{}", 9092 + index)))
            .collect(),
        topics: vec![(TOPIC.to_owned(), TOPIC_CONFIGS)],
        transactions: own[1] != 0,
        class: class(deployment),
        cached_topics: 8,
        leader_wait: Duration::from_secs(10),
    };
    let producing = Producing {
        writer: SharedTopicWriterConfig::new(limit),
        retry: RetryPolicy::default(),
        partitions: room,
        wait: Duration::from_secs(20),
        batch_bytes: 32 * 1024,
        batch_records: 64,
        decoded_bytes: 1024 * 1024,
    };
    let endpoint = deployment.brokers[&checked.plan.name]
        .endpoints
        .admin
        .as_deref();
    let admin = match endpoint {
        Some(endpoint) => Some(
            Admin::connect(brokers.runtime.context(), endpoint)
                .await
                .unwrap(),
        ),
        None => None,
    };
    let cluster = Cluster::new(links.clone(), view, admin, producing, 24).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    (links, cluster, listener)
}

impl Fixture {
    async fn shutdown(self) {
        drop(self.cluster);
        self.links.shutdown().await.unwrap();
        self.brokers.shutdown().await;
    }

    /// The Kafka node ID of each partition's leader, from the brokers
    /// themselves, once every partition has one.
    async fn leaders(&self) -> Vec<i32> {
        loop {
            let leader = |partition| {
                let leads = |broker: &ozzy_broker::Broker| {
                    let log = broker.log(TOPIC, partition)?;
                    (log.status().borrow().role == LogRole::Leader).then_some(())
                };
                let leading = self.brokers.brokers.iter().position(|b| leads(b).is_some());
                leading.map(|index| i32::try_from(index).unwrap())
            };
            let leaders: Vec<i32> = (0..PARTITIONS as u32).filter_map(leader).collect();
            if leaders.len() == PARTITIONS as usize {
                return leaders;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn api_versions_is_answered_in_every_version_and_in_request_order() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        for version in 0..=3 {
            client
                .send(&versions_request(version, 40 + i32::from(version)))
                .await;
            let (correlation, bytes) = client.answer().await;
            assert_eq!(correlation, 40 + i32::from(version));
            let read = versions_answer(&mut Reader::new(&bytes), version);
            assert_eq!(read, (error::NONE, advertised()));
        }
        // A version the gateway does not know gets the version 0 answer
        // that names the versions it does.
        let unknown = request((Api::ApiVersions.key(), 9, 50), true, |writer| {
            writer.string("future", true);
        });
        client.send(&unknown).await;
        let (correlation, bytes) = client.answer().await;
        assert_eq!(correlation, 50);
        let read = versions_answer(&mut Reader::new(&bytes), 0);
        assert_eq!(read, (error::UNSUPPORTED_VERSION, advertised()));
        // Requests sent at once are answered one by one, in order.
        let mut burst = Vec::new();
        for correlation in 60..70 {
            burst.extend_from_slice(&versions_request(3, correlation));
        }
        client.send(&burst).await;
        for correlation in 60..70 {
            assert_eq!(client.answer().await.0, correlation);
        }
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn metadata_names_the_gateway_beside_each_partition_leader() {
    serving(DeploymentMode::Three, Limits::default(), async |fixture| {
        let leaders = fixture.leaders().await;
        let mut client = Client::connect(fixture.address).await;
        for version in 4..=9 {
            let read = client.metadata(version, Some(&[TOPIC])).await;
            let brokers: Vec<_> = read
                .brokers
                .iter()
                .map(|b| (b.id, &*b.host, b.port))
                .collect();
            let expected = [
                (0, "gateway-0.test", 9092),
                (1, "gateway-1.test", 9093),
                (2, "gateway-2.test", 9094),
            ];
            assert_eq!(brokers, expected);
            assert_eq!(read.cluster.as_deref(), Some("test-cluster"));
            assert_eq!(read.controller, 0);
            let [topic] = &read.topics[..] else {
                panic!("one topic expected: {read:?}");
            };
            assert_eq!((topic.error, &*topic.name), (error::NONE, TOPIC));
            let indexes: Vec<i32> = topic.partitions.iter().map(|p| p.index).collect();
            assert_eq!(indexes, (0..PARTITIONS).collect::<Vec<_>>());
            let named: Vec<i32> = topic.partitions.iter().map(|p| p.leader).collect();
            assert_eq!(named, leaders, "version {version}");
            for partition in &topic.partitions {
                assert_eq!(partition.error, error::NONE);
                assert_eq!(partition.epoch >= 0, version >= 7);
                let mut replicas = partition.replicas.clone();
                replicas.sort_unstable();
                assert_eq!(replicas, [0, 1, 2]);
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn metadata_lists_configured_topics_and_tells_unknown_names_apart() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        fixture.leaders().await;
        let mut client = Client::connect(fixture.address).await;
        for version in [4, 9] {
            // Every topic: the configured ones.
            let all = client.metadata(version, None).await;
            assert_eq!(all.brokers.len(), 1);
            let [topic] = &all.topics[..] else {
                panic!("one topic expected: {all:?}");
            };
            assert_eq!((topic.error, &*topic.name), (error::NONE, TOPIC));
            let leaders: Vec<i32> = topic.partitions.iter().map(|p| p.leader).collect();
            assert_eq!(leaders, [0; PARTITIONS as usize]);
            // No topic.
            assert_eq!(client.metadata(version, Some(&[])).await.topics, []);
            // A known topic between a missing one and a name no topic has.
            let mixed = client
                .metadata(version, Some(&["missing", TOPIC, ""]))
                .await;
            let answers: Vec<_> = (mixed.topics.iter())
                .map(|topic| (&*topic.name, topic.error, topic.partitions.len()))
                .collect();
            let expected = [
                ("missing", error::UNKNOWN_TOPIC_OR_PARTITION, 0),
                (TOPIC, error::NONE, PARTITIONS as usize),
                ("", error::INVALID_TOPIC_EXCEPTION, 0),
            ];
            assert_eq!(answers, expected);
        }
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn hostile_input_closes_its_connection_and_no_other() {
    let limits = Limits {
        request_bytes: 4096,
        request_topics: 4,
        ..Limits::default()
    };
    serving(DeploymentMode::Single, limits, async |fixture| {
        let mut bystander = Client::connect(fixture.address).await;
        let sized = |size: i32| size.to_be_bytes().to_vec();
        let metadata = |version: i16, body: &[u8]| {
            request((Api::Metadata.key(), version, 1), version >= 9, |writer| {
                for &byte in body {
                    writer.i8(byte.cast_signed());
                }
            })
        };
        let mut huge_compact = Vec::new();
        crate::wire::Writer::new(&mut huge_compact).uvarint(u32::MAX);
        let mut cut = request_of(Api::Metadata, 9, 1, |writer| {
            body(writer, 9, Some(&[TOPIC]));
        });
        cut.truncate(cut.len() - 3);
        let size = (cut.len() - 4) as u32;
        cut[..4].copy_from_slice(&size.to_be_bytes());
        let cases: Vec<(&str, Vec<u8>)> = vec![
            ("a negative size", sized(-1)),
            ("no request", sized(0)),
            ("less than a header", [sized(9), vec![0; 9]].concat()),
            // Only the size arrives: nothing is allocated for it.
            ("a size past the limit", sized(4097)),
            ("two gigabytes", sized(i32::MAX)),
            ("an unknown API", request((9999, 0, 1), false, |_| {})),
            ("Produce, not served", request((0, 9, 1), true, |_| {})),
            ("Metadata before version 4", metadata(3, &[0xff; 4])),
            ("Metadata after version 9", metadata(10, &[0])),
            ("two billion topics", metadata(4, &i32::MAX.to_be_bytes())),
            ("four billion topics", metadata(9, &huge_compact)),
            ("a request cut short", cut),
            (
                "more topics than the limit",
                request_of(Api::Metadata, 9, 1, |writer| {
                    body(writer, 9, Some(&["a", "b", "c", "d", "e"]));
                }),
            ),
            ("a client ID past the request", {
                let mut bytes = versions_request(0, 1);
                bytes[12..14].copy_from_slice(&500_i16.to_be_bytes());
                bytes
            }),
        ];
        for (what, bytes) in cases {
            let mut client = Client::connect(fixture.address).await;
            client.send(&bytes).await;
            tokio::time::timeout(Duration::from_secs(10), client.closed())
                .await
                .unwrap_or_else(|_| panic!("{what}: the connection stayed open"));
            // The gateway still serves the others.
            bystander.send(&versions_request(3, 7)).await;
            assert_eq!(bystander.answer().await.0, 7, "{what}");
        }
        let topics = bystander.metadata(9, Some(&[TOPIC])).await.topics;
        assert_eq!(topics[0].error, error::NONE);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_connection_that_completes_no_request_is_closed() {
    let limits = Limits {
        connections: 1,
        idle: Duration::from_millis(100),
        ..Limits::default()
    };
    serving(DeploymentMode::Single, limits, async |fixture| {
        // Half a request, then silence. It holds the only connection.
        let mut stalled = Client::connect(fixture.address).await;
        let whole = versions_request(3, 1);
        stalled.send(&whole[..whole.len() / 2]).await;
        // The next client waits in the listen queue for the room.
        let mut next = Client::connect(fixture.address).await;
        next.send(&versions_request(3, 2)).await;
        stalled.closed().await;
        assert_eq!(next.answer().await.0, 2);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn metadata_follows_a_leader_change() {
    serving(DeploymentMode::Three, Limits::default(), async |fixture| {
        let old = fixture.leaders().await[0];
        let mut client = Client::connect(fixture.address).await;
        let partition = async |client: &mut Client| {
            let mut read = client.metadata(9, Some(&[TOPIC])).await;
            read.topics.remove(0).partitions.remove(0)
        };
        let before = partition(&mut client).await;
        assert_eq!(before.leader, old);
        // The leader's broker loses its peers. Its clients still reach it.
        fixture.brokers.isolate(old as usize, true);
        let after = loop {
            let now = partition(&mut client).await;
            if now.leader >= 0 && now.leader != old {
                break now;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert!(after.epoch > before.epoch, "{before:?} then {after:?}");
        // The broker it names won the election; its log leads once it
        // opened its term.
        let log = fixture.brokers.brokers[after.leader as usize].log(TOPIC, 0);
        let log = log.unwrap();
        while log.status().borrow().role != LogRole::Leader {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        fixture.brokers.isolate(old as usize, false);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn describe_configs_tells_what_the_view_sets_for_each_topic() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        for version in 0..=4 {
            let flexible = Api::DescribeConfigs.flexible(version);
            let correlation = 2000 + i32::from(version);
            let asked = request_of(Api::DescribeConfigs, version, correlation, |writer| {
                writer.count(Some(2), flexible);
                for name in [TOPIC, "unknown"] {
                    writer.i8(configs::TOPIC);
                    writer.string(name, flexible);
                    writer.count(None, flexible);
                    writer.tags(flexible);
                }
                if version >= 1 {
                    writer.bool(false);
                }
                if version >= 3 {
                    writer.bool(false);
                }
                writer.tags(flexible);
            });
            client.send(&asked).await;
            let (echoed, bytes) = client.answer().await;
            assert_eq!(echoed, correlation);
            let resource = |name| configs::Resource {
                kind: configs::TOPIC,
                name,
                names: None,
            };
            let topic = |name: &str| {
                (name == TOPIC)
                    .then_some(TOPIC_CONFIGS)
                    .ok_or(error::UNKNOWN_TOPIC_OR_PARTITION)
            };
            let described = configs::describe(&[resource(TOPIC), resource("unknown")], topic, 0);
            assert_eq!(described[0].entries, TOPIC_CONFIGS.entries());
            assert_eq!(described[1].error, error::UNKNOWN_TOPIC_OR_PARTITION);
            let mut expected = Vec::new();
            let mut writer = crate::wire::Writer::new(&mut expected);
            writer.tags(flexible);
            configs::write(&mut writer, version, &described);
            assert_eq!(bytes, expected, "version {version}");
        }
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn describe_cluster_names_every_gateway() {
    serving(DeploymentMode::Three, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let asked = [(0, BROKERS), (1, BROKERS), (2, BROKERS), (2, CONTROLLERS)];
        for (index, (version, endpoints)) in asked.into_iter().enumerate() {
            let correlation = 3000 + i32::try_from(index).unwrap();
            let request = request_of(Api::DescribeCluster, version, correlation, |writer| {
                writer.bool(false);
                if version >= 1 {
                    writer.i8(endpoints);
                }
                if version >= 2 {
                    writer.bool(false);
                }
                writer.tags(true);
            });
            client.send(&request).await;
            let (echoed, bytes) = client.answer().await;
            assert_eq!(echoed, correlation);
            let mut expected = Vec::new();
            let mut writer = crate::wire::Writer::new(&mut expected);
            writer.tags(true);
            let nodes = fixture.cluster.brokers().nodes();
            nodes.describe(&mut writer, version, Describe { endpoints });
            assert_eq!(bytes, expected, "version {version}");
            if endpoints == BROKERS {
                assert_eq!(nodes.brokers.len(), 3);
                assert_eq!(nodes.controller, 0);
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_connection_takes_its_steps_then_waits_for_the_next_turn() {
    let turn = Turn::default();
    let stepping = async {
        for _ in 0..=2 * STEPS {
            turn.step().await;
        }
    };
    let mut serving = pin!(turn.serve(stepping));
    let mut polls = 0;
    std::future::poll_fn(|cx| {
        polls += 1;
        serving.as_mut().poll(cx)
    })
    .await;
    assert_eq!(polls, 3, "two turns of steps and one more");
}
