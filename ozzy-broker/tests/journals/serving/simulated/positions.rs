//! Partition positions a reader learns from its accepted subscriptions.

use super::*;
use ozzy_proto::{Offset, TopicId};
use ozzy_runtime::replicated::{PartitionPosition, ReaderStart, TopicCheckpoint, TopicReaderError};
use std::collections::BTreeMap;

const PARTITIONS: u32 = 4;

fn at(start: u64, end: u64) -> PartitionPosition {
    PartitionPosition {
        start: Offset::new(start),
        end: Offset::new(end),
    }
}

fn checkpoint(topic: TopicId, offsets: [u64; PARTITIONS as usize]) -> TopicCheckpoint {
    let positions = (0..PARTITIONS).zip(offsets.map(Offset::new));
    TopicCheckpoint {
        topic,
        positions: positions.collect(),
    }
}

async fn publish(brokers: &[Broker], writer: &mut SharedTopicWriter, partition: u32, id: u8) {
    let record = RecordInput::copy_from_slice(MessageId::from_bytes([id; 16]), b"position");
    let pending = writer.send_to_partition(record, partition).await.unwrap();
    let receipt = live_many(brokers, "confirm position record", pending.confirmed());
    assert_eq!(receipt.await.unwrap().partition, partition);
}

async fn open(brokers: &[Broker], consumer: &BrokerLinks, start: ReaderStart) -> TopicReader {
    let config = TopicReaderConfig {
        start,
        ..Default::default()
    };
    let reader = TopicReader::open(consumer.clone(), "orders", config);
    let reader = live_many(brokers, "open position reader", reader)
        .await
        .unwrap();
    assert!((0..PARTITIONS).all(|partition| reader.position(partition).is_none()));
    reader
}

async fn subscribed(brokers: &[Broker], reader: &mut TopicReader) -> Vec<PartitionPosition> {
    live_many(brokers, "subscribe position reader", reader.subscribed())
        .await
        .unwrap();
    let positions = (0..PARTITIONS).map(|partition| reader.position(partition).unwrap());
    positions.collect()
}

async fn next(brokers: &[Broker], reader: &mut TopicReader) -> (u32, u64) {
    let record = live_many(brokers, "read position record", reader.next());
    let record = record.await.unwrap();
    (record.partition, record.offset.get())
}

#[tokio::test(flavor = "current_thread")]
async fn subscribed_readers_know_their_start_and_the_confirmed_end() {
    for mode in [DeploymentMode::Single, DeploymentMode::Three] {
        let runtime = WriterRuntime::new().unwrap();
        let root = std::path::PathBuf::from(format!("/ozzy-positions-{}", Uuid::now_v7()));
        let deployment = deployment(&root, mode, PARTITIONS);
        let checked = deployment[0].0.clone();
        let producer = role_links(&runtime, &checked, handshake::PRODUCER).await;
        let consumer = role_links(&runtime, &checked, handshake::CONSUMER).await;
        let (brokers, _) = Box::pin(start_controlled(&runtime, deployment, true)).await;
        let mut writer = live_many(
            &brokers,
            "open position writer",
            SharedTopicWriter::open(
                &producer,
                "orders",
                SharedTopicWriterConfig::new(limits()),
                RetryPolicy::default(),
            ),
        )
        .await
        .unwrap();
        // Partition n holds n records.
        for partition in 0..PARTITIONS {
            for id in 0..partition {
                publish(
                    &brokers,
                    &mut writer,
                    partition,
                    (partition * 16 + id) as u8,
                )
                .await;
            }
        }

        // Records that arrive while the reader waits for its other
        // subscriptions stay for the caller, and the checkpoint still names
        // them.
        let mut earliest = open(&brokers, &consumer, ReaderStart::Earliest).await;
        assert_eq!(earliest.position(PARTITIONS), None);
        let positions = subscribed(&brokers, &mut earliest).await;
        assert_eq!(positions, [at(0, 0), at(0, 1), at(0, 2), at(0, 3)]);
        let topic = earliest.checkpoint().topic;
        assert_eq!(earliest.checkpoint(), checkpoint(topic, [0; 4]));
        let mut read = BTreeMap::<u32, Vec<u64>>::new();
        for _ in 0..6 {
            let (partition, offset) = next(&brokers, &mut earliest).await;
            read.entry(partition).or_default().push(offset);
        }
        let expected = BTreeMap::from([(1, vec![0]), (2, vec![0, 1]), (3, vec![0, 1, 2])]);
        assert_eq!(read, expected);
        assert!(earliest.try_next().unwrap().is_none());
        assert_eq!(earliest.checkpoint(), checkpoint(topic, [0, 1, 2, 3]));

        let mut latest = open(&brokers, &consumer, ReaderStart::Latest).await;
        let positions = subscribed(&brokers, &mut latest).await;
        assert_eq!(positions, [at(0, 0), at(1, 1), at(2, 2), at(3, 3)]);
        publish(&brokers, &mut writer, 2, 99).await;
        assert_eq!(next(&brokers, &mut latest).await, (2, 2));
        assert_eq!(latest.position(2), Some(at(2, 3)));
        // A reader that already read everything learns the new end too.
        assert_eq!(next(&brokers, &mut earliest).await, (2, 2));
        assert_eq!(earliest.position(2), Some(at(0, 3)));

        let start = ReaderStart::Checkpoint(checkpoint(topic, [0, 1, 1, 2]));
        let mut middle = open(&brokers, &consumer, start).await;
        let positions = subscribed(&brokers, &mut middle).await;
        assert_eq!(positions, [at(0, 0), at(1, 1), at(1, 3), at(2, 3)]);

        for mut reader in [earliest, latest, middle] {
            live_many(&brokers, "close position reader", reader.close())
                .await
                .unwrap();
            let closed = reader.subscribed().await.unwrap_err();
            assert!(matches!(closed, TopicReaderError::Closed));
        }
        for broker in brokers {
            broker.shutdown().await.unwrap();
        }
    }
}
