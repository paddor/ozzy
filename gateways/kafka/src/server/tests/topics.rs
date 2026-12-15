//! `CreateTopics` and `DeleteTopics` through the listener, in front of
//! brokers with an admin endpoint and room for topics created at run time.
//! Created topics are listed, served, described, deleted, and created
//! again under their name.

use super::produce::sample;
use super::*;
use crate::batch::tests::encode;
use crate::topics::Uuid;
use crate::wire::Writer;

/// Room for two created topics of six partitions in all.
fn class() -> ozzy_config::TopicClass {
    ozzy_config::TopicClass {
        max_topics: 2,
        max_partitions: 6,
        segment_bytes: 4 * 1024 * 1024,
        max_append_bytes: 64 * 1024,
    }
}

/// Brokers of `mode` with admin endpoints and room for created topics.
async fn administered(mode: DeploymentMode) -> ozzy_sim::broker::Cluster {
    let brokers = ozzy_sim::broker::Cluster::configured(mode, None, |config| {
        config.runtime_topics = Some(class());
        let namespace = uuid::Uuid::now_v7();
        for (name, broker) in &mut config.brokers {
            broker.endpoints.admin = Some(format!("inproc://{namespace}-admin-{name}"));
        }
    })
    .await;
    for broker in &brokers.brokers {
        broker.ready().await.unwrap();
    }
    brokers
}

/// A topic to create: name, partitions, replication factor, configs.
type Asked<'a> = (&'a str, i32, i16, &'a [(&'a str, &'a str)]);

/// One topic's answer to `CreateTopics`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Made {
    name: String,
    id: Uuid,
    error: i16,
    partitions: i32,
    replication: i16,
    configs: Vec<(String, String)>,
}

/// One topic's answer to `DeleteTopics`: name, ID, and code.
type Gone = (Option<String>, Uuid, i16);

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

    async fn create(&mut self, version: i16, topics: &[Asked<'_>], validate: bool) -> Vec<Made> {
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

    async fn delete(&mut self, version: i16, topics: &[(Option<&str>, Uuid)]) -> Vec<Gone> {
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
    async fn listed(&mut self) -> Vec<String> {
        let read = self.metadata(9, None).await;
        read.topics.into_iter().map(|topic| topic.name).collect()
    }
}

fn read_made(reader: &mut Reader<'_>, version: i16) -> Vec<Made> {
    let flexible = Api::CreateTopics.flexible(version);
    if flexible {
        reader.tags().unwrap();
    }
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
        let (mut partitions, mut replication, mut configs) = (-1, -1, Vec::new());
        if version >= 5 {
            partitions = reader.i32().unwrap();
            replication = reader.i16().unwrap();
            for _ in 0..reader.count(flexible, 1).unwrap().unwrap_or(0) {
                let config = reader.string(flexible).unwrap().to_owned();
                let value = reader.nullable_string(flexible).unwrap().unwrap();
                let (_read_only, _source, _sensitive) = (reader.bool(), reader.i8(), reader.bool());
                reader.tags().unwrap();
                configs.push((config, value.to_owned()));
            }
        }
        if flexible {
            reader.tags().unwrap();
        }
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
    if flexible {
        reader.tags().unwrap();
    }
    assert_eq!(reader.remaining(), 0);
    answered
}

fn read_gone(reader: &mut Reader<'_>, version: i16) -> Vec<Gone> {
    let flexible = Api::DeleteTopics.flexible(version);
    if flexible {
        reader.tags().unwrap();
    }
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
        if flexible {
            reader.tags().unwrap();
        }
        (name.map(str::to_owned), id, error)
    });
    let gone = gone.collect();
    if flexible {
        reader.tags().unwrap();
    }
    assert_eq!(reader.remaining(), 0);
    gone
}

/// Produce one batch to partition 0 of `topic`: its code and base offset.
async fn append(client: &mut Client, topic: &str) -> (i16, i64) {
    let batch = encode(None, 0, 1_700_000_000_000, &sample(topic));
    let appended = client
        .produce(9, &[(topic, vec![(0, Some(&batch[..]))])])
        .await;
    let only = appended[0].1[0];
    (only.error, only.base_offset)
}

/// The codes of `answered`, by name.
fn codes(answered: &[Made]) -> Vec<(&str, i16)> {
    answered
        .iter()
        .map(|answered| (&*answered.name, answered.error))
        .collect()
}

async fn administer(mode: DeploymentMode) {
    let brokers = administered(mode).await;
    serving_on(brokers, Limits::default(), async |fixture| {
        let replicas = i16::try_from(fixture.brokers.brokers.len()).unwrap();
        let mut client = Client::connect(fixture.address).await;
        let configs = [
            ("retention.ms", "60000"),
            ("cleanup.policy", "delete"),
            ("segment.bytes", "1048576"),
        ];
        let answered = client
            .create(7, &[("events", 3, -1, &configs)], false)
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
            ("events", 1, -1, &[][..]),
            ("Events", 1, -1, &[]),
            ("copies", 1, replicas + 1, &[]),
            ("none", 0, -1, &[]),
            ("compact", 1, -1, &compact),
            ("wide", 4, -1, &[]),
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
        let answered = client.create(5, &[("audit", 3, -1, &[])], true).await;
        assert_eq!(codes(&answered), [("audit", error::NONE)]);
        assert_eq!(answered[0].partitions, 3);
        assert_eq!(client.listed().await, [TOPIC, "events"]);

        // The created topic is served and described.
        let read = client.metadata(9, Some(&["events"])).await;
        let leaders = read.topics[0].partitions.iter().map(|p| p.leader);
        assert_eq!(leaders.filter(|leader| *leader >= 0).count(), 3);
        if read.topics[0].partitions[0].leader == 0 {
            assert_eq!(append(&mut client, "events").await, (error::NONE, 0));
        }
        let names = ["events"];
        let asked: Vec<_> = (names.iter())
            .map(|name| configs::Resource {
                kind: configs::TOPIC,
                name,
                names: None,
            })
            .collect();
        let described = fixture.cluster.configs(&asked).await;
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
        let read = client.metadata(9, Some(&["events"])).await;
        if read.topics[0].partitions[0].leader == 0 {
            assert_eq!(append(&mut client, "events").await, (error::NONE, 0));
        }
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
async fn without_an_admin_endpoint_no_topic_is_created_or_deleted() {
    serving(DeploymentMode::Single, Limits::default(), async |fixture| {
        let mut client = Client::connect(fixture.address).await;
        let answered = client.create(7, &[("events", 1, -1, &[])], false).await;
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
