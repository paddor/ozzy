//! Records copied into a producer handle's reused buffers.

use super::*;

const ROUNDS: usize = 4;
const RECORDS: usize = 100;

#[tokio::test(flavor = "current_thread")]
async fn production_pooled_copies_survive_buffer_reuse() {
    tokio::time::timeout(Duration::from_secs(30), scenario())
        .await
        .unwrap();
}

async fn scenario() {
    let root = tempfile::tempdir().unwrap();
    let runtime = WriterRuntime::new().unwrap();
    let deployment = deployment(root.path(), DeploymentMode::Single, 2);
    let sdk = links(&runtime, &deployment[0].0).await;
    let brokers = start_brokers(&runtime, deployment).await;
    // Two 64 KiB buffers: each round reuses the buffers of earlier rounds.
    let mut config = SharedTopicWriterConfig::new(limits());
    config.pending_bytes = Some(128 * 1024);
    let mut writer = live_many(
        &brokers,
        "open writer",
        SharedTopicWriter::open(&sdk, "orders", config, RetryPolicy::default()),
    )
    .await
    .unwrap();
    let mut expected = vec![Vec::new(); 2];
    for round in 0..ROUNDS {
        let mut pending = Vec::new();
        for record in 0..RECORDS {
            let id = MessageId::from_bytes(*Uuid::now_v7().as_bytes());
            // 129 to 1024 bytes: never inline, each a pooled slice.
            let size = 129 + (round * RECORDS + record) * 37 % 896;
            let body = bytes::Bytes::from(vec![(round * RECORDS + record) as u8; size]);
            let input = writer.copy_record(id, &body);
            pending.push((writer.send(input, None).await.unwrap(), id, body));
        }
        for (pending, id, body) in pending {
            let receipt = live_many(&brokers, "confirm", pending.confirmed())
                .await
                .unwrap();
            let records = &mut expected[receipt.partition as usize];
            assert_eq!(receipt.record.offset, records.len() as u64);
            records.push((id, body));
        }
    }
    read_topic(&brokers, &sdk, &expected).await;
    live_many(&brokers, "close writer", writer.close())
        .await
        .unwrap();
    sdk.shutdown().await.unwrap();
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
}
