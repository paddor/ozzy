//! Topics created and deleted while the brokers run: `Broker::create_topic`,
//! `delete_topic` and `topics`, in single and three mode, written and read
//! through the SDK. The test orders creation across the brokers.

use super::*;
use bytes::Bytes;
use ozzy_broker::{CreateError, DeleteError, LogState, TopicSpec, TopicStatus};
use ozzy_proto::{MessageId, TopicId};
use ozzy_runtime::replicated::{
    BrokerLinks, ReaderStart, RecordInput, RetryPolicy, SharedTopicWriter, SharedTopicWriterConfig,
    TopicReader, TopicReaderConfig,
};

const PARTITIONS: u32 = 3;

fn class() -> ozzy_config::TopicClass {
    ozzy_config::TopicClass {
        max_topics: 2,
        max_partitions: 2 * PARTITIONS as usize,
        segment_bytes: 4 * 1024 * 1024,
        max_append_bytes: 64 * 1024,
    }
}

async fn cluster(mode: DeploymentMode) -> broker::Cluster {
    broker::Cluster::configured(mode, None, |config| {
        config.runtime_topics = Some(class());
    })
    .await
}

fn spec(cluster: &broker::Cluster, id: u8, name: &str) -> TopicSpec {
    TopicSpec {
        id: TopicId::from_bytes([id; 16]),
        name: name.to_owned(),
        partitions: PARTITIONS,
        partitioner_seed: 7,
        members: (0..cluster.brokers.len())
            .map(|index| cluster.node(index))
            .collect(),
        segment_bytes: None,
        retention: ozzy_config::TopicRetention::default(),
        deduplication: None,
        delay: None,
        producer_idle_secs: None,
    }
}

fn status(spec: &TopicSpec, state: LogState) -> TopicStatus {
    TopicStatus {
        id: spec.id,
        name: spec.name.clone(),
        partitions: spec.partitions,
        state,
    }
}

/// Write `count` records to `topic`, spread over its partitions by key,
/// and return their payloads once each is confirmed.
async fn write(links: &BrokerLinks, topic: &str, wave: u8, count: u8) -> Vec<Vec<u8>> {
    let limits = ozzy_sim::client::DATA_LIMITS;
    let mut writer = SharedTopicWriter::open(
        links,
        topic,
        SharedTopicWriterConfig::new(limits),
        RetryPolicy::default(),
    )
    .await
    .unwrap();
    let mut written = Vec::new();
    let mut pending = Vec::new();
    for index in 0..count {
        let body = Bytes::from(format!("{topic}-{wave}-{index}"));
        let id = MessageId::from_bytes([wave, index, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]);
        let record = RecordInput::single(id, body.clone());
        pending.push(writer.send(record, Some(&[index])).await.unwrap());
        written.push(body.to_vec());
    }
    for record in pending {
        record.confirmed().await.unwrap();
    }
    writer.close().await.unwrap();
    written
}

/// Every record of `topic` from its start, as sorted payloads, once
/// `count` arrived.
async fn read(links: &BrokerLinks, topic: &str, count: usize) -> Vec<Vec<u8>> {
    let config = TopicReaderConfig {
        start: ReaderStart::Earliest,
        ..TopicReaderConfig::default()
    };
    let mut reader = TopicReader::open(links.clone(), topic, config)
        .await
        .unwrap();
    let mut read = Vec::new();
    while read.len() < count {
        let record = reader.next().await.unwrap();
        read.push(record.payload.to_vec().concat());
    }
    reader.close().await.unwrap();
    read.sort();
    read
}

fn sorted(mut payloads: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    payloads.sort();
    payloads
}

/// A topic created on every broker is found, written and read through the
/// SDK, comes back after a restart, and is gone after its deletion. Its
/// name is then free for a new topic.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_is_created_served_and_deleted_at_run_time_in_every_mode() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            // A broker admits topics once it has read its records.
            for broker in &cluster.brokers {
                broker.ready().await.unwrap();
            }
            let mut client =
                Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
            // Links with room for the routes of both created topics.
            let config = ozzy_sim::client::links_config(
                &cluster.configs[0].0,
                4 * PARTITIONS as usize,
                SdkClock::default(),
                ozzy_sim::client::DATA_LIMITS,
            );
            let links = BrokerLinks::connect(&cluster.runtime, config)
                .await
                .unwrap();
            assert!(links.topic("created").await.is_err());
            assert_eq!(cluster.brokers[0].topics(), vec![]);

            let created = spec(&cluster, 1, "created");
            for broker in &cluster.brokers {
                assert_eq!(broker.create_topic(&created).await, Ok(()));
                // The same spec again is the same topic.
                assert_eq!(broker.create_topic(&created).await, Ok(()));
                assert_eq!(broker.topics(), vec![status(&created, LogState::Ready)]);
                assert_eq!(broker.logs(), vec![]);
                // The name belongs to this topic, and "orders" to a
                // configured one.
                let renamed = spec(&cluster, 2, "created");
                assert_eq!(
                    broker.create_topic(&renamed).await,
                    Err(CreateError::Exists)
                );
                let configured = spec(&cluster, 2, "orders");
                assert_eq!(
                    broker.create_topic(&configured).await,
                    Err(CreateError::Exists)
                );
                let reshaped = TopicSpec {
                    partitioner_seed: 8,
                    ..created.clone()
                };
                assert_eq!(
                    broker.create_topic(&reshaped).await,
                    Err(CreateError::Exists)
                );
                let large = TopicSpec {
                    partitions: 2 * PARTITIONS + 1,
                    ..spec(&cluster, 3, "large")
                };
                assert_eq!(broker.create_topic(&large).await, Err(CreateError::Full));
                assert!(matches!(
                    broker.create_topic(&spec(&cluster, 3, "Not-A-Name")).await,
                    Err(CreateError::Invalid(_))
                ));
                assert_eq!(broker.topics().len(), 1);
            }
            let metadata = links.topic("created").await.unwrap();
            assert_eq!(metadata.id(), created.id);
            let mut written = write(&links, "created", 0, 12).await;
            assert_eq!(
                read(&links, "created", written.len()).await,
                sorted(written.clone())
            );
            // The configured topic works beside it.
            let pending = client.queue(0).await;
            client.confirm(pending).await;

            // The last broker opens the topic again from its records.
            let last = cluster.brokers.len() - 1;
            let image = cluster.stop(last).await;
            cluster.restore_clean(last, image).await;
            cluster.brokers[last].ready().await.unwrap();
            assert_eq!(
                cluster.brokers[last].topics(),
                vec![status(&created, LogState::Ready)]
            );
            written.extend(write(&links, "created", 1, 12).await);
            assert_eq!(
                read(&links, "created", written.len()).await,
                sorted(written.clone())
            );

            // A second topic fills the class.
            let second = spec(&cluster, 4, "second");
            for broker in &cluster.brokers {
                assert_eq!(broker.create_topic(&second).await, Ok(()));
                assert_eq!(
                    broker.create_topic(&spec(&cluster, 5, "third")).await,
                    Err(CreateError::Full)
                );
            }
            let other = write(&links, "second", 2, 6).await;
            assert_eq!(read(&links, "second", other.len()).await, sorted(other));

            for broker in &cluster.brokers {
                assert_eq!(broker.delete_topic(created.id).await, Ok(()));
                assert_eq!(broker.delete_topic(created.id).await, Ok(()));
                assert_eq!(
                    broker.delete_topic(TopicId::from_bytes([77; 16])).await,
                    Err(DeleteError::Unknown)
                );
                assert_eq!(
                    broker.topics(),
                    vec![
                        status(&created, LogState::Deleted),
                        status(&second, LogState::Ready)
                    ]
                );
                assert_eq!(
                    broker.create_topic(&created).await,
                    Err(CreateError::Deleted)
                );
            }
            assert!(links.topic("created").await.is_err());
            // The name is free again, for a topic with new IDs and no records.
            let again = spec(&cluster, 6, "created");
            for broker in &cluster.brokers {
                assert_eq!(broker.create_topic(&again).await, Ok(()));
            }
            assert_eq!(links.topic("created").await.unwrap().id(), again.id);
            let fresh = write(&links, "created", 3, 6).await;
            assert_eq!(read(&links, "created", fresh.len()).await, sorted(fresh));
            // The other topics outlived the deletion.
            let pending = client.queue(1).await;
            client.confirm(pending).await;
            let more = write(&links, "second", 4, 6).await;
            assert_eq!(read(&links, "second", 12).await.len(), 6 + more.len());

            links.shutdown().await.unwrap();
            client.close().await;
            cluster.shutdown().await;
        }
    })
    .await
    .expect("runtime topic made no bounded progress");
}
