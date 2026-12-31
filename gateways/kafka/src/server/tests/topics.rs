//! `CreateTopics` and `DeleteTopics` through the listener, in front of
//! brokers with an admin endpoint and room for topics created at run time.
//! Created topics are listed, served, described, deleted, and created
//! again under their name, and deduplicate as the class says.

use super::produce::sample;
use super::*;
use crate::batch::Producer;
use crate::batch::tests::encode;
use crate::topics::Uuid;
use crate::wire::Writer;

/// Room for two created topics of six partitions in all, which
/// deduplicate as `deduplication` says.
fn class(deduplication: Option<ozzy_config::TopicDeduplication>) -> ozzy_config::TopicClass {
    ozzy_config::TopicClass {
        max_topics: 2,
        max_partitions: 6,
        segment_bytes: 4 * 1024 * 1024,
        max_append_bytes: 64 * 1024,
        deduplication,
    }
}

/// Give the brokers admin endpoints and room for created topics, which
/// deduplicate as `deduplication` says.
pub(super) fn administrable(
    config: &mut ozzy_config::Deployment,
    deduplication: Option<ozzy_config::TopicDeduplication>,
) {
    config.runtime_topics = Some(class(deduplication));
    let namespace = uuid::Uuid::now_v7();
    for (name, broker) in &mut config.brokers {
        broker.endpoints.admin = Some(format!("inproc://{namespace}-admin-{name}"));
    }
}

/// Brokers of `mode` with admin endpoints and room for created topics,
/// which deduplicate as `deduplication` says.
pub(super) async fn administered(
    mode: DeploymentMode,
    deduplication: Option<ozzy_config::TopicDeduplication>,
) -> ozzy_sim::broker::Cluster {
    let brokers = ozzy_sim::broker::Cluster::configured(mode, None, |config| {
        administrable(config, deduplication);
        // A topic of the deployment that the gateway's view leaves out, as
        // it leaves out its groups topic.
        let mut hidden = config.topics[TOPIC].clone();
        hidden.partitions = 1;
        config.topics.insert("hidden".to_owned(), hidden);
    })
    .await;
    for broker in &brokers.brokers {
        broker.ready().await.unwrap();
    }
    brokers
}

/// A topic to create: name, partitions, replication factor, configs.
pub(super) type Asked<'a> = (&'a str, i32, i16, &'a [(&'a str, &'a str)]);

/// One topic's answer to `CreateTopics`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Made {
    name: String,
    pub(super) id: Uuid,
    pub(super) error: i16,
    partitions: i32,
    replication: i16,
    configs: Vec<(String, String)>,
}

/// One topic's answer to `DeleteTopics`: name, ID, and code.
pub(super) type Gone = (Option<String>, Uuid, i16);

impl Client {
    async fn ask_topics(
        &mut self,
        api: Api,
        version: i16,
        body: impl FnOnce(&mut Writer<'_>),
    ) -> Vec<u8> {
        let correlation = 3000 + i32::from(version);
        self.send(&request_of(api, version, correlation, body))
            .await;
        let (echoed, bytes) = self.answer().await;
        assert_eq!(echoed, correlation);
        bytes
    }

    pub(super) async fn create(
        &mut self,
        version: i16,
        topics: &[Asked<'_>],
        validate: bool,
    ) -> Vec<Made> {
        let flexible = Api::CreateTopics.flexible(version);
        let body = |writer: &mut Writer<'_>| {
            writer.count(Some(topics.len()), flexible);
            for (name, partitions, replication, configs) in topics {
                writer.string(name, flexible);
                writer.i32(*partitions);
                writer.i16(*replication);
                writer.count(Some(0), flexible);
                writer.count(Some(configs.len()), flexible);
                for (config, value) in *configs {
                    writer.string(config, flexible);
                    writer.nullable_string(Some(value), flexible);
                    writer.tags(flexible);
                }
                writer.tags(flexible);
            }
            writer.i32(30_000);
            if version >= 1 {
                writer.bool(validate);
            }
            writer.tags(flexible);
        };
        let bytes = self.ask_topics(Api::CreateTopics, version, body).await;
        read_made(&mut Reader::new(&bytes), version)
    }

    pub(super) async fn delete(
        &mut self,
        version: i16,
        topics: &[(Option<&str>, Uuid)],
    ) -> Vec<Gone> {
        let flexible = Api::DeleteTopics.flexible(version);
        let body = |writer: &mut Writer<'_>| {
            writer.count(Some(topics.len()), flexible);
            for (name, id) in topics {
                if version >= 6 {
                    writer.nullable_string(*name, flexible);
                    writer.raw(id);
                    writer.tags(flexible);
                } else {
                    writer.string(name.unwrap(), flexible);
                }
            }
            writer.i32(30_000);
            writer.tags(flexible);
        };
        let bytes = self.ask_topics(Api::DeleteTopics, version, body).await;
        read_gone(&mut Reader::new(&bytes), version)
    }

    /// The names Metadata lists when asked for every topic.
    pub(super) async fn listed(&mut self) -> Vec<String> {
        let read = self.metadata(9, None).await;
        read.topics.into_iter().map(|topic| topic.name).collect()
    }
}

fn read_made(reader: &mut Reader<'_>, version: i16) -> Vec<Made> {
    let flexible = Api::CreateTopics.flexible(version);
    reader.tags(flexible).unwrap();
    if version >= 2 {
        assert_eq!(reader.i32().unwrap(), 0);
    }
    let count = reader.count(flexible, 1).unwrap().unwrap();
    let answered = (0..count).map(|_| {
        let name = reader.string(flexible).unwrap().to_owned();
        let id = if version >= 7 {
            reader.bytes(16).unwrap().try_into().unwrap()
        } else {
            [0; 16]
        };
        let error = reader.i16().unwrap();
        if version >= 1 {
            let message = reader.nullable_string(flexible).unwrap();
            assert_eq!(
                message.is_some(),
                error != error::NONE,
                "{name}: {message:?}"
            );
        }
        let (mut partitions, mut replication, mut configs) = (
            sentinel::NO_PARTITIONS,
            sentinel::NO_REPLICATION,
            Vec::new(),
        );
        if version >= 5 {
            partitions = reader.i32().unwrap();
            replication = reader.i16().unwrap();
            for _ in 0..reader.count(flexible, 1).unwrap().unwrap_or(0) {
                let config = reader.string(flexible).unwrap().to_owned();
                let value = reader.nullable_string(flexible).unwrap().unwrap();
                let (_read_only, _source, _sensitive) = (reader.bool(), reader.i8(), reader.bool());
                reader.tags(true).unwrap();
                configs.push((config, value.to_owned()));
            }
        }
        reader.tags(flexible).unwrap();
        Made {
            name,
            id,
            error,
            partitions,
            replication,
            configs,
        }
    });
    let answered = answered.collect();
    reader.tags(flexible).unwrap();
    assert_eq!(reader.remaining(), 0);
    answered
}

fn read_gone(reader: &mut Reader<'_>, version: i16) -> Vec<Gone> {
    let flexible = Api::DeleteTopics.flexible(version);
    reader.tags(flexible).unwrap();
    if version >= 1 {
        assert_eq!(reader.i32().unwrap(), 0);
    }
    let count = reader.count(flexible, 1).unwrap().unwrap();
    let gone = (0..count).map(|_| {
        let (name, id) = if version >= 6 {
            let name = reader.nullable_string(flexible).unwrap();
            (name, reader.bytes(16).unwrap().try_into().unwrap())
        } else {
            (Some(reader.string(flexible).unwrap()), [0; 16])
        };
        let error = reader.i16().unwrap();
        if version >= 5 {
            let message = reader.nullable_string(flexible).unwrap();
            assert_eq!(
                message.is_some(),
                error != error::NONE,
                "{name:?}: {message:?}"
            );
        }
        reader.tags(flexible).unwrap();
        (name.map(str::to_owned), id, error)
    });
    let gone = gone.collect();
    reader.tags(flexible).unwrap();
    assert_eq!(reader.remaining(), 0);
    gone
}

/// A batch of three records of no producer, named after `topic`.
fn batch(topic: &str) -> Vec<u8> {
    encode(None, 0, 1_700_000_000_000, &sample(topic))
}

/// Append `batch` to partition `index` of `topic`: the code and the base
/// offset.
async fn append_batch(client: &mut Client, topic: &str, index: i32, batch: &[u8]) -> (i16, i64) {
    let appended = client
        .produce(9, &[(topic, vec![(index, Some(batch))])])
        .await;
    let only = appended[0].1[0];
    (only.error, only.base_offset)
}

/// Append one batch to partition `index` of `topic`: the code and the
/// base offset.
pub(super) async fn append(client: &mut Client, topic: &str, index: i32) -> (i16, i64) {
    append_batch(client, topic, index, &batch(topic)).await
}

/// Append one batch to partition `index` of `topic`, again after each
/// error a Kafka client retries on: the base offset.
pub(super) async fn append_retried(client: &mut Client, topic: &str, index: i32) -> i64 {
    deliver(client, topic, index, &batch(topic)).await
}

/// Errors a Kafka client retries on. A broker may learn of a new topic after
/// another.
const RETRIABLE: [i16; 4] = [
    error::UNKNOWN_TOPIC_OR_PARTITION,
    error::LEADER_NOT_AVAILABLE,
    error::NOT_LEADER_OR_FOLLOWER,
    error::REQUEST_TIMED_OUT,
];

/// Append `batch` to partition `index` of `topic`, again after each error
/// a Kafka client retries on: the base offset.
async fn deliver(client: &mut Client, topic: &str, index: i32, batch: &[u8]) -> i64 {
    loop {
        match append_batch(client, topic, index, batch).await {
            (error::NONE, offset) => return offset,
            (code, _) => assert!(RETRIABLE.contains(&code), "{topic}: code {code}"),
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Run `test` against another gateway, beside broker `index`.
pub(super) async fn beside(fixture: &Fixture, index: usize, test: impl AsyncFnOnce(SocketAddr)) {
    let (links, cluster, listener) = gateway(&fixture.brokers, index).await;
    let address = listener.local_addr().unwrap();
    tokio::select! {
        served = serve(Incoming::Listener(listener), &cluster, None, &Door::Open, Limits::default()) => {
            panic!("the other gateway stopped: {served:?}");
        }
        () = test(address) => {}
    }
    drop(cluster);
    links.shutdown().await.unwrap();
}

/// The broker that leads partition `index` of `topic`, once the gateway
/// knows it.
pub(super) async fn leader(client: &mut Client, topic: &str, index: usize) -> usize {
    loop {
        let read = client.metadata(9, Some(&[topic])).await;
        let partition = read.topics[0].partitions.get(index);
        if let Some(leader) = partition.and_then(|p| usize::try_from(p.leader).ok()) {
            return leader;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Append one batch to partition 0 of `topic` through a gateway beside
/// its leader, which may move meanwhile: the base offset.
async fn append_at_leader(fixture: &Fixture, client: &mut Client, topic: &str) -> i64 {
    loop {
        let leading = leader(client, topic, 0).await;
        let mut appended = (error::NONE, 0);
        beside(fixture, leading, async |address| {
            let mut other = Client::connect(address).await;
            loop {
                appended = append(&mut other, topic, 0).await;
                if [error::NONE, error::NOT_LEADER_OR_FOLLOWER].contains(&appended.0) {
                    break;
                }
                assert!(RETRIABLE.contains(&appended.0), "{topic}: {appended:?}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        if appended.0 == error::NONE {
            return appended.1;
        }
    }
}

/// The codes of `answered`, by name.
fn codes(answered: &[Made]) -> Vec<(&str, i16)> {
    answered
        .iter()
        .map(|answered| (&*answered.name, answered.error))
        .collect()
}

async fn administer(mode: DeploymentMode) {
    let brokers = administered(mode, None).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let replicas = i16::try_from(fixture.brokers.brokers.len()).unwrap();
        let mut client = Client::connect(fixture.address).await;
        let configs = [
            ("retention.ms", "60000"),
            ("cleanup.policy", "delete"),
            ("segment.bytes", "1048576"),
        ];
        let answered = client
            .create(
                7,
                &[("events", 3, sentinel::NO_REPLICATION, &configs)],
                false,
            )
            .await;
        let [events] = &answered[..] else {
            panic!("one topic expected: {answered:?}");
        };
        assert_eq!((events.error, events.partitions), (error::NONE, 3));
        assert_eq!(events.replication, replicas);
        assert_ne!(events.id, [0; 16]);
        let config = |name: &str| {
            let found = events.configs.iter().find(|(config, _)| config == name);
            found.map(|(_, value)| value.as_str())
        };
        assert_eq!(config("retention.ms"), Some("60000"));
        assert_eq!(config("segment.bytes"), Some("4194304"));

        // What the checks refuse, in every version that tells why.
        let compact = [("cleanup.policy", "compact")];
        let refused = [
            ("events", 1, sentinel::NO_REPLICATION, &[][..]),
            ("Events", 1, sentinel::NO_REPLICATION, &[]),
            ("copies", 1, replicas + 1, &[]),
            ("none", 0, sentinel::NO_REPLICATION, &[]),
            ("compact", 1, sentinel::NO_REPLICATION, &compact),
            ("wide", 4, sentinel::NO_REPLICATION, &[]),
        ];
        for version in [1, 4, 5] {
            let answered = client.create(version, &refused, false).await;
            let expected = [
                ("events", error::TOPIC_ALREADY_EXISTS),
                ("Events", error::INVALID_TOPIC_EXCEPTION),
                ("copies", error::INVALID_REPLICATION_FACTOR),
                ("none", error::INVALID_PARTITIONS),
                ("compact", error::INVALID_CONFIG),
                ("wide", error::POLICY_VIOLATION),
            ];
            assert_eq!(codes(&answered), expected, "version {version}");
        }
        // Validation creates nothing.
        let answered = client
            .create(5, &[("audit", 3, sentinel::NO_REPLICATION, &[])], true)
            .await;
        assert_eq!(codes(&answered), [("audit", error::NONE)]);
        assert_eq!(answered[0].partitions, 3);
        assert_eq!(client.listed().await, [TOPIC, "events"]);

        // The created topic is served and described.
        let appended = append_at_leader(fixture, &mut client, "events").await;
        assert_eq!(appended, 0);
        let names = ["events", "hidden"];
        let asked: Vec<_> = (names.iter())
            .map(|name| configs::Resource {
                kind: configs::TOPIC,
                name,
                names: None,
            })
            .collect();
        let described = fixture.cluster.configs(&asked, &Rights::Trusted).await;
        assert_eq!(described[1].error, error::UNKNOWN_TOPIC_OR_PARTITION);
        let described = &described[0];
        assert_eq!(described.error, error::NONE);
        let retention = described.entries.iter().find(|e| e.name == "retention.ms");
        assert_eq!(retention.map(|e| &*e.value), Some("60000"));

        // Only created topics are deleted; an ID or a name finds them.
        let gone = client
            .delete(
                6,
                &[
                    (None, events.id),
                    (Some(TOPIC), [0; 16]),
                    (None, [3; 16]),
                    (Some("nothing"), [0; 16]),
                ],
            )
            .await;
        let expected = [
            (Some("events".to_owned()), events.id, error::NONE),
            (Some(TOPIC.to_owned()), [0; 16], error::POLICY_VIOLATION),
            (None, [3; 16], error::UNKNOWN_TOPIC_ID),
            (
                Some("nothing".to_owned()),
                [0; 16],
                error::UNKNOWN_TOPIC_OR_PARTITION,
            ),
        ];
        assert_eq!(gone, expected);
        assert_eq!(client.listed().await, [TOPIC]);

        // The name serves a new topic, which starts at offset 0.
        let answered = client
            .create(7, &[("events", 1, replicas, &[])], false)
            .await;
        assert_eq!(codes(&answered), [("events", error::NONE)]);
        assert_ne!(answered[0].id, events.id);
        let appended = append_at_leader(fixture, &mut client, "events").await;
        assert_eq!(appended, 0);
        let gone = client.delete(0, &[(Some("events"), [0; 16])]).await;
        assert_eq!(gone, [(Some("events".to_owned()), [0; 16], error::NONE)]);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn topics_are_created_served_and_deleted_on_a_single_broker() {
    administer(DeploymentMode::Single).await;
}

#[tokio::test(flavor = "current_thread")]
async fn topics_are_created_served_and_deleted_on_three_brokers() {
    administer(DeploymentMode::Three).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_created_topic_stores_an_idempotent_retry_once() {
    let deduplication = ozzy_config::TopicDeduplication {
        window_millis: 60_000,
        // Below the record bound of an APPEND, which the class then lowers.
        max_entries: 16,
        max_bytes: 16 * 1024 * 1024,
    };
    let brokers = administered(DeploymentMode::Single, Some(deduplication)).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let made = client.create(7, &[("deduped", 1, -1, &[])], false).await;
        assert_eq!(codes(&made), [("deduped", error::NONE)]);
        let (_, id, epoch) = client.init(4, None).await;
        let producer = Producer {
            id,
            epoch,
            sequence: 0,
        };
        let once = encode(Some(producer), 0, 99, &sample("once"));
        assert_eq!(deliver(&mut client, "deduped", 0, &once).await, 0);
        // The retry of a batch whose answer was lost, then a new batch.
        let retried = deliver(&mut client, "deduped", 0, &once).await;
        assert_eq!(retried, 0, "a retry is confirmed at the first copy");
        let next = Producer {
            sequence: 3,
            ..producer
        };
        let next = encode(Some(next), 0, 100, &sample("next"));
        let appended = deliver(&mut client, "deduped", 0, &next).await;
        assert_eq!(appended, 3, "the retry stored nothing");
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn without_an_admin_endpoint_no_topic_is_created_or_deleted() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let answered = client
            .create(7, &[("events", 1, sentinel::NO_REPLICATION, &[])], false)
            .await;
        assert_eq!(codes(&answered), [("events", error::POLICY_VIOLATION)]);
        let gone = client.delete(6, &[(Some(TOPIC), [0; 16])]).await;
        assert_eq!(
            gone,
            [(Some(TOPIC.to_owned()), [0; 16], error::POLICY_VIOLATION)]
        );
        assert_eq!(client.listed().await, [TOPIC]);
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn another_gateway_serves_a_topic_created_again_under_its_name() {
    let brokers = administered(DeploymentMode::Single, None).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        beside(fixture, 0, async |address| {
            let mut other = Client::connect(address).await;
            let answered = client
                .create(7, &[("events", 3, sentinel::NO_REPLICATION, &[])], false)
                .await;
            assert_eq!(codes(&answered), [("events", error::NONE)]);
            // The other gateway keeps the topic's routes and a writer.
            assert_eq!(append(&mut other, "events", 2).await, (error::NONE, 0));
            let gone = client.delete(6, &[(Some("events"), [0; 16])]).await;
            assert_eq!(gone[0].2, error::NONE);
            let answered = client
                .create(7, &[("events", 1, sentinel::NO_REPLICATION, &[])], false)
                .await;
            assert_eq!(codes(&answered), [("events", error::NONE)]);

            // It tells of the new topic and writes to it, after errors a
            // Kafka client retries on.
            let retriable = [error::LEADER_NOT_AVAILABLE, error::REQUEST_TIMED_OUT];
            loop {
                let read = other.metadata(9, Some(&["events"])).await;
                let partitions = &read.topics[0].partitions;
                if partitions.len() == 1 && partitions[0].leader == 0 {
                    break;
                }
                let code = read.topics[0].error;
                assert!(code == error::NONE || retriable.contains(&code), "{read:?}");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(append_retried(&mut other, "events", 0).await, 0);
            let appended = append(&mut other, "events", 2).await;
            assert_eq!(appended.0, error::UNKNOWN_TOPIC_OR_PARTITION);

            // The next one has a partition that its writer does not know.
            let gone = client.delete(6, &[(Some("events"), [0; 16])]).await;
            assert_eq!(gone[0].2, error::NONE);
            client
                .create(7, &[("events", 3, sentinel::NO_REPLICATION, &[])], false)
                .await;
            assert_eq!(append_retried(&mut other, "events", 2).await, 0);
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn topics_come_and_go_for_as_long_as_the_gateways_run() {
    let brokers = administered(DeploymentMode::Single, None).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        beside(fixture, 0, async |address| {
            let mut other = Client::connect(address).await;
            // Each gateway routes 8 partitions at once, and the cycles
            // write to 24: under a name used again and under new ones.
            for cycle in 0..4 {
                for name in ["events".to_owned(), format!("audit-{cycle}")] {
                    let answered = client
                        .create(7, &[(&name, 3, sentinel::NO_REPLICATION, &[])], false)
                        .await;
                    assert_eq!(codes(&answered), [(&*name, error::NONE)]);
                    assert_eq!(append_retried(&mut client, &name, 2).await, 0);
                    let batch = i64::try_from(sample(&name).len()).unwrap();
                    assert_eq!(append_retried(&mut other, &name, 2).await, batch);
                    let gone = client.delete(6, &[(Some(&name), [0; 16])]).await;
                    assert_eq!(gone[0].2, error::NONE, "cycle {cycle}");
                }
            }
        })
        .await;
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn every_gateway_names_the_gateway_beside_the_first_broker_as_controller() {
    serving(DeploymentMode::Three, Limits::default(), async |fixture| {
        for index in 0..3 {
            beside(fixture, index, async |address| {
                // Until its links are up, a gateway may name itself.
                let mut client = Client::connect(address).await;
                while client.metadata(9, Some(&[])).await.controller != 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
        }
    })
    .await;
}
