//! Topics created over the IPC admin endpoint of three TCP broker
//! processes: a killed broker applies what it missed, and the topics come
//! back from disk when every process stopped.

use super::cluster::{Cluster, Processes};
use bytes::Bytes;
use ozzy_proto::{
    MessageId,
    admin::{NewTopic, Reply, Request, TopicOrigin, TopicPolicy, TopicState},
};
use ozzy_runtime::replicated::{
    BrokerLinks, ReaderStart, RecordInput, RetryPolicy, SdkClock, SharedTopicWriter,
    SharedTopicWriterConfig, TopicReader, TopicReaderConfig, WriterRuntime,
};
use std::time::Duration;

const RECORDS: u8 = 12;

impl Cluster {
    /// Wait until each broker in `brokers` lists the created topics
    /// `topics`, each in its state, and no other.
    pub(super) async fn lists(&self, brokers: &[usize], topics: &[(&str, TopicState)]) {
        for &index in brokers {
            loop {
                let Reply::Topics(listed) = self.admin(index, Request::Topics).await else {
                    panic!("topics reply expected");
                };
                let rows = listed.rows.iter();
                let created = rows.filter(|row| row.origin == TopicOrigin::Created);
                let created: Vec<_> = created.map(|row| (row.name.as_str(), row.state)).collect();
                if created == topics {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    /// Create a topic of two partitions over broker `index`.
    pub(super) async fn create(&self, index: usize, name: &str) -> ozzy_proto::TopicId {
        let topic = NewTopic {
            name: name.into(),
            partitions: 2,
            policy: TopicPolicy::default(),
        };
        match self.admin(index, Request::CreateTopic(topic)).await {
            Reply::TopicCreated(id) => id,
            other => panic!("create {name}: {other:?}"),
        }
    }

    pub(super) async fn links(&self, runtime: &WriterRuntime) -> BrokerLinks {
        let limits = ozzy_sim::client::DATA_LIMITS;
        let checked = self.checked(0);
        let config = ozzy_sim::client::links_config(&checked, 8, SdkClock::default(), limits);
        BrokerLinks::connect(runtime, config).await.unwrap()
    }
}

/// Write [`RECORDS`] records to `topic` and wait for each confirmation.
async fn write(links: &BrokerLinks, topic: &str) {
    write_labeled(links, topic, topic).await;
}

/// As [`write`], with payloads that start with `label`.
pub(super) async fn write_labeled(links: &BrokerLinks, topic: &str, label: &str) {
    let config = SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS);
    let opened = SharedTopicWriter::open(links, topic, config, RetryPolicy::default());
    let mut writer = opened.await.unwrap();
    let mut pending = Vec::new();
    for index in 0..RECORDS {
        let body = Bytes::from(format!("{label}-{index}"));
        let record = RecordInput::single(MessageId::new(), body);
        pending.push(writer.send(record, Some(&[index])).await.unwrap());
    }
    for record in pending {
        record.confirmed().await.unwrap();
    }
    writer.close().await.unwrap();
}

/// Every record of `topic` from its start, as sorted payloads.
async fn read(links: &BrokerLinks, topic: &str) -> Vec<String> {
    read_count(links, topic, usize::from(RECORDS)).await
}

/// The first `count` records of `topic` from its start, as sorted payloads.
pub(super) async fn read_count(links: &BrokerLinks, topic: &str, count: usize) -> Vec<String> {
    let config = TopicReaderConfig {
        start: ReaderStart::Earliest,
        ..TopicReaderConfig::default()
    };
    let opened = TopicReader::open(links.clone(), topic, config);
    let mut reader = opened.await.unwrap();
    let mut read = Vec::new();
    while read.len() < count {
        let record = reader.next().await.unwrap();
        read.push(String::from_utf8(record.payload.to_vec().concat()).unwrap());
    }
    reader.close().await.unwrap();
    read.sort();
    read
}

pub(super) fn expected(topic: &str) -> Vec<String> {
    let mut records: Vec<_> = (0..RECORDS)
        .map(|index| format!("{topic}-{index}"))
        .collect();
    records.sort();
    records
}

pub(super) async fn ready(processes: &mut Processes) {
    for index in 0..3 {
        processes.ready(index).await;
    }
}

pub(super) async fn created_topics_survive_kills_and_restarts() {
    let cluster = Cluster::with_runtime_topics();
    cluster.provision();
    let mut processes = cluster.start();
    ready(&mut processes).await;
    let runtime = WriterRuntime::new().unwrap();
    let ready_state = TopicState::Ready;

    let events = processes
        .observe("create a topic over IPC admin", cluster.create(0, "events"))
        .await;
    let first = [("events", ready_state)];
    let listed = cluster.lists(&[0, 1, 2], &first);
    processes.observe("every broker serves it", listed).await;
    let links = processes
        .observe("link over TCP", cluster.links(&runtime))
        .await;
    processes
        .observe("write to it", write(&links, "events"))
        .await;
    let records = processes.observe("read it", read(&links, "events")).await;
    assert_eq!(records, expected("events"));

    // A killed broker misses a creation and a deletion.
    processes.stop(1, "KILL").await;
    processes
        .observe("create without a broker", cluster.create(2, "late"))
        .await;
    processes
        .observe("write without a broker", write(&links, "late"))
        .await;
    let deleted = cluster.admin(0, Request::DeleteTopic(events));
    let deleted = processes.observe("delete without a broker", deleted).await;
    assert_eq!(deleted, Reply::TopicDeleted { live: true });
    processes.restart(&cluster, 1, 1);
    processes.ready(1).await;
    let topics = [("late", ready_state)];
    let listed = cluster.lists(&[0, 1, 2], &topics);
    processes.observe("the broker catches up", listed).await;
    links.shutdown().await.unwrap();

    // Every process stops. The topics come back from disk.
    processes.shutdown().await;
    for index in 0..3 {
        processes.restart(&cluster, index, 2);
    }
    ready(&mut processes).await;
    let listed = cluster.lists(&[0, 1, 2], &topics);
    processes.observe("the topics are back", listed).await;
    let links = processes
        .observe("link again", cluster.links(&runtime))
        .await;
    let records = processes.observe("read again", read(&links, "late")).await;
    assert_eq!(records, expected("late"));
    assert!(links.topic("events").await.is_err());
    links.shutdown().await.unwrap();
    processes.shutdown().await;
}
