//! A topic gets more partitions while clients use it.

use super::runtime_topic_groups::member_links;
use super::runtime_topics::{PARTITIONS, cluster, links, settled, sorted, spec, write};
use super::*;
use bytes::Bytes;
use ozzy_broker::{Broker, LogState, TopicSpec, TopicStatus};
use ozzy_proto::{ConsumerMemberId, MessageId};
use ozzy_runtime::replicated::{
    BrokerLinks, GroupReader, GroupReaderConfig, GroupStart, ReaderStart, RecordInput, RetryPolicy,
    SharedTopicWriter, SharedTopicWriterConfig, TopicReader, TopicReaderConfig,
};
use std::collections::BTreeSet;

/// As many as the class has room for.
const GROWN: u32 = 2 * PARTITIONS;

/// The status of `topic` with `partitions` partitions, once they serve.
fn ready(topic: &TopicSpec, partitions: u32) -> TopicStatus {
    TopicStatus {
        id: topic.id,
        name: topic.name.clone(),
        partitions,
        state: LogState::Ready,
    }
}

/// Create a topic called "created" on every broker of `cluster`.
async fn create(cluster: &broker::Cluster) -> TopicSpec {
    let created = spec(1, "created");
    assert_eq!(cluster.brokers[0].create_topic(&created).await, Ok(()));
    settled(&cluster.brokers, &[ready(&created, PARTITIONS)]).await;
    created
}

/// Give `topic` all the partitions there is room for, through `broker`.
async fn grow(broker: &Broker, topic: &TopicSpec) {
    assert_eq!(broker.add_partitions(topic.id, GROWN).await, Ok(()));
}

fn record(wave: u8, index: u8) -> (RecordInput, Vec<u8>) {
    let body = Bytes::from(format!("{wave}-{index}"));
    let id = MessageId::from_bytes([wave, index, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]);
    (RecordInput::single(id, body.clone()), body.to_vec())
}

async fn writer(links: &BrokerLinks) -> SharedTopicWriter {
    let config = SharedTopicWriterConfig {
        // As many handles as the test has, none to spare.
        max_producers: 2,
        ..SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS)
    };
    let opened = SharedTopicWriter::open(links, "created", config, RetryPolicy::default());
    opened.await.unwrap()
}

/// Send record after record with `writer` until it uses every partition, and
/// return their payloads once each is confirmed.
async fn follow(writer: &mut SharedTopicWriter, wave: u8) -> Vec<Vec<u8>> {
    let mut written = Vec::new();
    let mut index = 0;
    while writer.metadata().partition_count() < GROWN as usize {
        let (input, body) = record(wave, index);
        let sent = writer.send(input, Some(&[index])).await.unwrap();
        sent.confirmed().await.unwrap();
        written.push(body);
        index = index.checked_add(1).expect("it never uses the new ones");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    written
}

/// Write a record to each partition of the topic with `writer`.
async fn write_each(writer: &mut SharedTopicWriter, wave: u8) -> Vec<Vec<u8>> {
    let mut written = Vec::new();
    for number in 0..GROWN {
        let (input, body) = record(wave, number as u8);
        let sent = writer.send_to_partition(input, number).await.unwrap();
        sent.confirmed().await.unwrap();
        written.push(body);
    }
    written
}

async fn payloads(reader: &mut TopicReader, count: usize) -> Vec<Vec<u8>> {
    let mut read = Vec::new();
    while read.len() < count {
        read.push(reader.next().await.unwrap().payload.to_vec().concat());
    }
    read
}

/// A member of group "workers" that starts at `start` if it creates it.
async fn member(links: &BrokerLinks, start: GroupStart) -> GroupReader {
    let mut config = GroupReaderConfig::new(ConsumerMemberId::new());
    config.heartbeat = Duration::from_millis(10);
    config.start = start;
    let opened = GroupReader::open(links.clone(), "created", "workers", config);
    opened.await.unwrap()
}

/// Read and acknowledge `count` records with `members`, whoever gets them.
async fn work(members: &mut [&mut GroupReader], count: usize) -> Vec<Vec<u8>> {
    let mut read = BTreeSet::new();
    while read.len() < count {
        let next = members.iter_mut().map(|reader| Box::pin(reader.next()));
        let (record, index, _) = futures::future::select_all(next).await;
        let record = record.unwrap();
        read.insert(record.record.payload.to_vec().concat());
        drop(members[index].acknowledge(record.token).unwrap());
    }
    read.into_iter().collect()
}

/// Writers, readers, and consumer groups that are open notice the partitions
/// and use them. Nothing that was written is lost or read twice.
#[tokio::test(flavor = "current_thread")]
async fn open_clients_use_the_partitions_a_topic_gets() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster(mode).await;
            let created = create(&cluster).await;
            let links = links(&cluster).await;
            let mut written = write(&links, "created", 0, 12).await;
            let mut first = writer(&links).await;
            let mut second = first.try_clone().unwrap();
            let config = TopicReaderConfig::default();
            let opened = TopicReader::open(links.clone(), "created", config);
            let mut reader = opened.await.unwrap();
            let mut seen = payloads(&mut reader, 12).await;
            let checkpoint = reader.checkpoint();
            let own = member_links(&cluster).await;
            let mut early = member(&own, GroupStart::Earliest).await;
            let mut worked = work(&mut [&mut early], 12).await;

            grow(cluster.brokers.last().unwrap(), &created).await;
            settled(&cluster.brokers, &[ready(&created, GROWN)]).await;
            let mut after = follow(&mut first, 1).await;
            after.extend(write_each(&mut first, 2).await);
            // Its handles share the sequence of a partition.
            after.extend(follow(&mut second, 3).await);
            after.extend(write_each(&mut second, 4).await);
            after.extend(write_each(&mut first, 5).await);

            seen.extend(payloads(&mut reader, after.len()).await);
            reader.close().await.unwrap();
            let other = member_links(&cluster).await;
            let mut joined = member(&other, GroupStart::Earliest).await;
            worked.extend(work(&mut [&mut early, &mut joined], after.len()).await);
            // One that stopped before goes on with the new partitions too.
            let config = TopicReaderConfig {
                start: ReaderStart::Checkpoint(checkpoint),
                ..TopicReaderConfig::default()
            };
            let opened = TopicReader::open(links.clone(), "created", config);
            let mut resumed = opened.await.unwrap();
            let rest = payloads(&mut resumed, after.len()).await;
            assert_eq!(sorted(rest), sorted(after.clone()));
            written.extend(after);
            assert_eq!(sorted(seen), sorted(written.clone()));
            assert_eq!(sorted(worked), sorted(written));

            resumed.close().await.unwrap();
            for reader in [early, joined] {
                reader.close().await.unwrap();
            }
            first.close().await.unwrap();
            second.close().await.unwrap();
            for links in [own, other, links] {
                links.shutdown().await.unwrap();
            }
            cluster.shutdown().await;
        }
    })
    .await
    .expect("clients made no bounded progress while a topic grew");
}
