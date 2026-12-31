//! Consumer groups on created topics: they work as on a configured topic
//! and end with the topic.

use super::runtime_topics::{cluster, links, links_config, settled, spec, status, write};
use super::*;
use ozzy_broker::LogState;
use ozzy_proto::{ConsumerMemberId, NodeId, handshake};
use ozzy_runtime::replicated::{BrokerLinks, BrokerLinksConfig, GroupReader, GroupReaderConfig};

/// Links for one consumer-group member.
pub(super) async fn member_links(cluster: &broker::Cluster) -> BrokerLinks {
    let config = member_config(cluster, 12);
    BrokerLinks::connect(&cluster.runtime, config)
        .await
        .unwrap()
}

/// The configuration of [`member_links`], with room for a topic with this many
/// `partitions`.
pub(super) fn member_config(cluster: &broker::Cluster, partitions: usize) -> BrokerLinksConfig {
    let mut config = links_config(cluster, partitions);
    config.local = NodeId::from_bytes(*uuid::Uuid::now_v7().as_bytes());
    let limits = ozzy_sim::client::DATA_LIMITS;
    config.parameters = handshake::Parameters::group(limits, handshake::CONSUMER).unwrap();
    config.parameters.capabilities |= handshake::OWNER_ROUTING;
    config.append = None;
    config
}

/// Read and acknowledge `count` records of `topic` as a member of group
/// "workers". Returns the open reader.
pub(super) async fn work(links: &BrokerLinks, topic: &str, count: usize) -> GroupReader {
    let mut config = GroupReaderConfig::new(ConsumerMemberId::new());
    config.heartbeat = Duration::from_millis(10);
    let mut reader = GroupReader::open(links.clone(), topic, "workers", config)
        .await
        .unwrap();
    for _ in 0..count {
        let record = reader.next().await.unwrap();
        drop(reader.acknowledge(record.token).unwrap());
    }
    reader
}

/// A group on a created topic reads and acknowledges every record. When
/// the topic is deleted, its member's next read fails. A new topic of the
/// same name has no such group, and a group of that name starts at its
/// first record.
#[tokio::test(flavor = "current_thread")]
async fn a_group_on_a_created_topic_ends_with_the_topic() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster(mode).await;
            let first = spec(1, "tasks");
            assert_eq!(cluster.brokers[0].create_topic(&first).await, Ok(()));
            settled(&cluster.brokers, &[status(&first, LogState::Ready)]).await;
            let writer = links(&cluster).await;
            write(&writer, "tasks", 0, 12).await;
            let member = member_links(&cluster).await;
            let mut reader = work(&member, "tasks", 12).await;
            let found = member.inspect_group("tasks", "workers").await.unwrap();
            let old = found.expect("the group exists").group;

            let last = cluster.brokers.len() - 1;
            assert_eq!(cluster.brokers[last].delete_topic(first.id).await, Ok(()));
            settled(&cluster.brokers, &[]).await;
            assert!(reader.next().await.is_err(), "a read of a deleted topic");
            drop(reader);
            member.shutdown().await.unwrap();

            let second = spec(2, "tasks");
            assert_eq!(cluster.brokers[0].create_topic(&second).await, Ok(()));
            let topics = [status(&second, LogState::Ready)];
            settled(&cluster.brokers, &topics).await;
            let member = member_links(&cluster).await;
            let found = member.inspect_group("tasks", "workers").await.unwrap();
            assert_eq!(found, None, "the new topic has the old group");
            write(&writer, "tasks", 1, 12).await;
            let reader = work(&member, "tasks", 12).await;
            let found = member.inspect_group("tasks", "workers").await.unwrap();
            assert_ne!(found.expect("the new group exists").group, old);
            reader.close().await.unwrap();
            member.shutdown().await.unwrap();
            writer.shutdown().await.unwrap();
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a group on a created topic made no bounded progress");
}
