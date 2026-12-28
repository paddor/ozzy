//! Brokers that lose power on a device that is full, and their own. Opening a
//! store after that writes a little. It must not keep a broker down: nobody
//! could delete a topic then.

use super::runtime_topics::{cluster, links, read, settled, sorted, spec, status, write};
use super::*;
use bytes::Bytes;
use ozzy_broker::{LogState, TopicSpec};
use ozzy_proto::MessageId;
use ozzy_runtime::replicated::{
    RecordInput, RetryPolicy, SharedTopicWriter, SharedTopicWriterConfig,
};

/// Stop every broker and start it again, so that no other partition than the
/// ones a test writes to has anything to record at the next start.
async fn settle(cluster: &mut broker::Cluster) {
    for index in 0..cluster.brokers.len() {
        let image = cluster.stop(index).await;
        cluster.restore_clean(index, image).await;
        cluster.brokers[index].ready().await.unwrap();
    }
}

/// Cut the power of broker 0 with its device full, and have it serve `topic`
/// again. It can delete it, and takes its reserve again once there is room.
async fn comes_back(mut cluster: broker::Cluster, topic: &TopicSpec) -> broker::Cluster {
    let started = cluster.crash_on_full_device(0).await;
    started.expect("the broker starts on its full device");
    settled(&cluster.brokers, &[status(topic, LogState::Ready)]).await;
    cluster
}

/// A small topic has no spare segment to give up.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_with_a_small_created_topic_starts_on_a_full_device() {
    let starting = async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            let topic = spec(1, "small");
            assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
            settled(&cluster.brokers, &[status(&topic, LogState::Ready)]).await;
            settle(&mut cluster).await;
            let first = links(&cluster).await;
            let written = write(&first, "small", 0, 24).await;
            first.shutdown().await.unwrap();

            let mut cluster = comes_back(cluster, &topic).await;
            cluster.brokers[0].ready().await.unwrap();
            let again = links(&cluster).await;
            assert_eq!(read(&again, "small", 24).await, sorted(written));
            again.shutdown().await.unwrap();
            // Its next start finds the reserve again.
            cluster.controls[0].limit_free_space(None);
            settle(&mut cluster).await;
            let first = links(&cluster).await;
            write(&first, "small", 1, 6).await;
            first.shutdown().await.unwrap();
            let cluster = comes_back(cluster, &topic).await;
            assert_eq!(cluster.brokers[0].delete_topic(topic.id).await, Ok(()));
            settled(&cluster.brokers, &[]).await;
            cluster.shutdown().await;
        }
    };
    let started = tokio::time::timeout(Duration::from_secs(60), starting).await;
    started.expect("every broker starts");
}

/// A topic rolled into its spare segment, and the device had no room for the
/// next one. All three brokers are like that, as they hold the same.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_whose_topic_filled_the_device_starts_again() {
    let starting = async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            let topic = TopicSpec {
                partitions: 1,
                segment_bytes: Some(1 << 20),
                ..spec(1, "full")
            };
            assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
            settled(&cluster.brokers, &[status(&topic, LogState::Ready)]).await;
            settle(&mut cluster).await;
            let links = links(&cluster).await;
            let config = SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS);
            let retry = RetryPolicy::default();
            let writer = SharedTopicWriter::open(&links, "full", config, retry).await;
            let mut writer = writer.unwrap();
            let mut state = 1_u64;
            // Bytes that do not compress.
            let mut body = || {
                let word = || {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_le_bytes()
                };
                Bytes::from_iter(std::iter::repeat_with(word).take(100).flatten())
            };
            let mut confirmed = 0_u64;
            loop {
                // It has its spare by now. There is room for the roll into that,
                // and not for the next one.
                if confirmed == 400 {
                    for control in &cluster.controls {
                        control.keep_freed_space(true);
                        control.limit_free_space(Some(300 << 10));
                    }
                }
                let id = MessageId::from_bytes(u128::from(confirmed + 1).to_le_bytes());
                let record = RecordInput::single(id, body());
                let sent = writer.send(record, Some(b"one")).await.unwrap();
                let wait = Duration::from_secs(1);
                if tokio::time::timeout(wait, sent.confirmed()).await.is_err() {
                    break;
                }
                confirmed += 1;
            }
            // More than the segment that was active when the device filled up.
            assert!(confirmed > 500, "{confirmed}");
            drop(writer);
            let _ = links.shutdown().await;

            // The other two have no room for a new view either.
            for control in &cluster.controls {
                control.limit_free_space(Some(0));
            }
            let cluster = comes_back(cluster, &topic).await;
            assert_eq!(cluster.brokers[0].delete_topic(topic.id).await, Ok(()));
            settled(&cluster.brokers, &[]).await;
            cluster.brokers[0].ready().await.unwrap();
            cluster.shutdown().await;
        }
    };
    let started = tokio::time::timeout(Duration::from_secs(60), starting).await;
    started.expect("every broker starts");
}
