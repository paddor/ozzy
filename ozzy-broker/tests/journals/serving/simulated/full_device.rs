//! A device without room for another segment: the broker keeps serving,
//! records stop before the active segment's tail, and writes resume once
//! space returns.

use super::retention::selected;
use super::*;
use ozzy_runtime::replicated::ReaderStart;
use ozzy_sim::broker::Control;
use std::path::PathBuf;

/// The fixture topic's `segment_bytes`.
const SEGMENT: usize = 1024 * 1024;

/// Selected segment count and the active segment's written end, at the
/// 4 KiB group alignment: its length runs ahead of the appends, over zeros.
fn active(image: &Image, directory: &Path) -> (usize, usize) {
    let manifest = selected(image, directory);
    let active = manifest.segments.last().unwrap();
    assert_eq!(active.file_generation, 0, "a rolled segment");
    let path = directory.join(format!("segments/{}.log", active.segment_id));
    let bytes = image.bytes(&path, false).unwrap();
    let end = (bytes.iter())
        .rposition(|byte| *byte != 0)
        .map_or(0, |last| (last + 1).next_multiple_of(4096));
    (manifest.segments.len(), end)
}

/// Poll the device image until `done` holds.
async fn until(
    brokers: &[Broker],
    control: &Control,
    stage: &str,
    mut done: impl FnMut(&Image) -> bool,
) {
    live_many(brokers, stage, async {
        while !done(&control.image().await) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

fn record(number: u128) -> RecordInput {
    RecordInput::single(
        MessageId::from_bytes(number.to_be_bytes()),
        bytes::Bytes::from(vec![number as u8; 512]),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn single_durable_full_device_holds_records_until_space_returns() {
    let runtime = WriterRuntime::new().unwrap();
    let root = PathBuf::from(format!("/ozzy-full-device-{}", Uuid::now_v7()));
    let deployment = deployment(&root, DeploymentMode::Single, 1);
    let directory = deployment[0].0.plan.partitions[0].directory.clone();
    let spare = directory.join("segments/spare.log");
    let producer = role_links(&runtime, &deployment[0].0, handshake::PRODUCER).await;
    let consumer = role_links(&runtime, &deployment[0].0, handshake::CONSUMER).await;
    let (brokers, controls) = Box::pin(start_controlled(&runtime, deployment, false)).await;
    let mut writer = live_many(
        &brokers,
        "open writer",
        SharedTopicWriter::open(
            &producer,
            "orders",
            SharedTopicWriterConfig::new(limits()),
            RetryPolicy::default(),
        ),
    )
    .await
    .unwrap();
    // A new spare enters the durable directory only after its allocation.
    // Limited space would refuse an allocation still queued.
    until(&brokers, &controls[0], "allocate the spare", |image| {
        image.exists(&spare, true)
    })
    .await;
    // Room for metadata, none for another segment.
    controls[0].limit_free_space(Some(64 * 1024));

    // The roll takes the allocated spare. Allocating the next one fails, so
    // records stop before the second segment's last sixteenth: the SDK sends
    // a refused record again after a backoff.
    let mut sent = 0;
    let pending = loop {
        sent += 1;
        let pending = writer.send(record(sent), None).await.unwrap();
        let retried = async {
            while writer.partition_stats(0).unwrap().records <= sent as u64 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            result = pending.confirmed() => {
                result.unwrap();
            }
            () = live_many(&brokers, "fill the device", retried) => break pending,
        }
    };
    let image = controls[0].image().await;
    let (segments, end) = active(&image, &directory);
    assert_eq!(segments, 2, "no segment rolls without a spare");
    // Each retry creates a spare it cannot allocate and removes it again,
    // never synced into the directory.
    assert!(!image.exists(&spare, true));
    assert!(
        (SEGMENT - SEGMENT / 16 - 8192..SEGMENT - SEGMENT / 32).contains(&end),
        "records stop at the tail: {end}"
    );

    let recent = ozzy_runtime::profiling::recent_logs();
    let told = "orders/0: replica journal device has no room for the next segment";
    assert!(recent.iter().any(|entry| entry.message.starts_with(told)));

    // Freed space: the spare is allocated again and the held record lands.
    controls[0].limit_free_space(None);
    live_many(&brokers, "confirm the held record", pending.confirmed())
        .await
        .unwrap();
    while active(&controls[0].image().await, &directory).0 < 3 {
        sent += 1;
        let pending = writer.send(record(sent), None).await.unwrap();
        live_many(&brokers, "roll after space returns", pending.confirmed())
            .await
            .unwrap();
    }

    let mut reader = live_many(
        &brokers,
        "open reader",
        TopicReader::open(
            consumer.clone(),
            "orders",
            TopicReaderConfig {
                start: ReaderStart::Earliest,
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    for number in 1..=sent {
        let record = live_many(&brokers, "read every record", reader.next())
            .await
            .unwrap();
        assert_eq!(record.offset.get(), number as u64 - 1);
        assert_eq!(
            record.message_id,
            MessageId::from_bytes(number.to_be_bytes())
        );
    }
    live_many(&brokers, "close reader", reader.close())
        .await
        .unwrap();
    writer.close().await.unwrap();
    producer.shutdown().await.unwrap();
    consumer.shutdown().await.unwrap();
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
}
