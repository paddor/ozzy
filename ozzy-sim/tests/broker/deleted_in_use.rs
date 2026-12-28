//! Topics deleted while clients use them.

use super::runtime_topics::{cluster, links, spec};
use super::*;
use bytes::Bytes;
use ozzy_proto::MessageId;
use ozzy_runtime::replicated::{
    ReaderStart, RecordInput, RetryPolicy, SharedTopicWriter, SharedTopicWriterConfig, TopicReader,
    TopicReaderConfig,
};

fn record(id: u8) -> RecordInput {
    RecordInput::single(MessageId::from_bytes([id; 16]), Bytes::from(vec![id; 8]))
}

/// A reader that waits for records, and a writer with a record on its way,
/// get an error. They do not wait for a topic that never comes back.
#[tokio::test(flavor = "current_thread")]
async fn clients_of_a_deleted_topic_get_an_error() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster(mode).await;
            let links = links(&cluster).await;
            let topic = spec(1, "created");
            assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
            let limits = SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS);
            let retry = RetryPolicy::default();
            let mut writer = SharedTopicWriter::open(&links, "created", limits, retry)
                .await
                .unwrap();
            let config = TopicReaderConfig {
                start: ReaderStart::Earliest,
                ..TopicReaderConfig::default()
            };
            let mut reader = TopicReader::open(links.clone(), "created", config)
                .await
                .unwrap();
            let pending = writer.send(record(1), Some(&[1])).await.unwrap();
            pending.confirmed().await.unwrap();
            reader.next().await.unwrap();

            assert_eq!(cluster.brokers[0].delete_topic(topic.id).await, Ok(()));
            let read = reader.next().await.unwrap_err();
            assert!(read.to_string().contains("unknown topic"), "{read}");
            // The writer may take the record before it hears of the deletion.
            let failed = match writer.send(record(2), Some(&[1])).await {
                Ok(pending) => pending.confirmed().await.unwrap_err().to_string(),
                Err(error) => format!("{error:?}"),
            };
            assert!(failed.contains("18"), "{failed}");
            drop(writer);
            drop(reader);
            cluster.shutdown().await;
        }
    })
    .await
    .expect("clients of a deleted topic wait for it");
}
