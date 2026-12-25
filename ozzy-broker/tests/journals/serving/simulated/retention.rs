//! Retained checkpoint recovery through real brokers and SDKs, with memory files.

use super::*;
use ozzy_config::TopicRetention;
use ozzy_journal_segment::{Manifest, MetadataLimits, decode_current, decode_manifest};
use ozzy_runtime::replicated::ReaderStart;
use std::path::PathBuf;

pub(super) fn selected(image: &Image, root: &Path) -> Manifest {
    let current = decode_current(
        image
            .bytes(&root.join("CURRENT"), false)
            .unwrap_or_else(|error| panic!("selected {}: {error}", root.display())),
    )
    .unwrap();
    decode_manifest(
        image
            .bytes(
                &root.join(format!("MANIFEST.{}", current.generation)),
                false,
            )
            .unwrap(),
        MetadataLimits::default(),
    )
    .unwrap()
}

async fn append_one(brokers: &[Broker], writer: &mut SharedTopicWriter, number: u128) {
    append_sized(brokers, writer, number, 512).await;
}

async fn append_sized(
    brokers: &[Broker],
    writer: &mut SharedTopicWriter,
    number: u128,
    bytes: usize,
) {
    let pending = writer
        .send(
            RecordInput::single(
                MessageId::from_bytes(number.to_be_bytes()),
                bytes::Bytes::from(vec![number as u8; bytes]),
            ),
            None,
        )
        .await
        .unwrap();
    live_many(
        brokers,
        "confirm retained recovery record",
        pending.confirmed(),
    )
    .await
    .unwrap();
}

async fn read_retained(brokers: &[Broker], consumer: &BrokerLinks, end: u64, start: ReaderStart) {
    let mut reader = live_many(
        brokers,
        "open retained payload reader",
        TopicReader::open(
            consumer.clone(),
            "orders",
            TopicReaderConfig {
                start,
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    let mut next = None;
    loop {
        let record = live_many(brokers, "read retained payload", reader.next())
            .await
            .unwrap_or_else(|error| panic!("read retained payload at {next:?}: {error:?}"));
        let offset = record.offset.get();
        if let Some(expected) = next {
            assert_eq!(offset, expected);
        } else {
            assert!(offset > 0 && offset < end - 1);
        }
        let number = u128::from(offset + 1);
        assert_eq!(
            record.message_id,
            MessageId::from_bytes(number.to_be_bytes())
        );
        assert_eq!(record.payload.len(), 1);
        let payload = &record.payload[0];
        assert!(payload.len() >= 512 && payload.iter().all(|byte| *byte == number as u8));
        next = Some(offset + 1);
        if offset + 1 == end {
            break;
        }
    }
    live_many(brokers, "close retained payload reader", reader.close())
        .await
        .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn disk_quorum_lagging_follower_recovers_retained_checkpoint_then_supplies_the_required_quorum()
 {
    lagging_follower().await;
}

async fn lagging_follower() {
    let runtime = WriterRuntime::new().unwrap();
    let root = PathBuf::from(format!("/ozzy-retained-recovery-{}", Uuid::now_v7()));
    let deployment = deployment_with(&root, DeploymentMode::Three, 1, |config| {
        let topic = config.topics.get_mut("orders").unwrap();
        topic.retention = TopicRetention {
            max_age_secs: None,
            max_bytes: Some(1024 * 1024),
        };
    });
    let restart = deployment[2].clone();
    let directories = deployment
        .iter()
        .map(|(checked, _)| checked.plan.partitions[0].directory.clone())
        .collect::<Vec<_>>();
    let directory = directories[2].clone();
    let recovered_node = ozzy_proto::NodeId::from_bytes(
        *restart.0.identity.brokers[&restart.0.plan.name].as_bytes(),
    );
    let producer = role_links(&runtime, &deployment[0].0, handshake::PRODUCER).await;
    let consumer = role_links(&runtime, &deployment[0].0, handshake::CONSUMER).await;
    let (mut brokers, mut controls, mut images) =
        start_images(runtime.context().clone(), deployment, true).await;
    let mut writer = live_many(
        &brokers,
        "open retained recovery writer",
        SharedTopicWriter::open(
            &producer,
            "orders",
            SharedTopicWriterConfig::new(limits()),
            RetryPolicy::default(),
        ),
    )
    .await
    .unwrap();
    append_one(&brokers, &mut writer, 1).await;
    brokers.remove(2).shutdown().await.unwrap();
    controls.remove(2);
    let old_image = images.remove(2).await.unwrap();
    for number in 2..=600 {
        append_one(&brokers, &mut writer, number).await;
    }
    // A restarted copy learns that it fell behind only from what the leader
    // retired, and either copy may lead.
    let tail = stopped_tail(&old_image, &directory);
    retired(&brokers, &controls, &directories[..2], tail).await;
    assert!(selected(&old_image, &directory).checkpoint.is_none());
    for round in 0..2 {
        let (checked, local) = restart.clone();
        let (restarted, control, task) = start_image(
            runtime.context().clone(),
            checked,
            local,
            Memory::new(old_image.clone(), true),
        )
        .await;
        brokers.push(restarted);
        controls.push(control);
        images.push(task);
        let recovered = recovered(&brokers, &controls[2], &directory).await;
        if round == 0 {
            brokers.remove(2).shutdown().await.unwrap();
            controls.remove(2);
            images.remove(2).await.unwrap();
            // The stopped copy may have started an election it can no longer
            // finish. Commit once so the next restart meets a settled pair.
            append_one(&brokers, &mut writer, 601).await;
        } else {
            // Stop another copy only once this one votes in an installed view,
            // so the failover needs at most one more election.
            joined(
                &brokers,
                &controls[2],
                &directory,
                recovered.last_normal_view,
            )
            .await;
        }
    }
    brokers.remove(1).shutdown().await.unwrap();
    controls.remove(1);
    images.remove(1).await.unwrap();
    append_one(&brokers, &mut writer, 602).await;
    assert_recovered_leader(&producer, &writer, recovered_node).await;
    read_retained(&brokers, &consumer, 602, ReaderStart::Earliest).await;
    writer.close().await.unwrap();
    producer.shutdown().await.unwrap();
    consumer.shutdown().await.unwrap();
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
    for image in images {
        image.await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn disk_quorum_live_follower_behind_retention_recovers_without_a_restart() {
    live_follower_behind_retention().await;
}

async fn live_follower_behind_retention() {
    let runtime = WriterRuntime::new().unwrap();
    let root = PathBuf::from(format!("/ozzy-live-retained-lag-{}", Uuid::now_v7()));
    let deployment = deployment_with(&root, DeploymentMode::Three, 1, |config| {
        config.topics.get_mut("orders").unwrap().retention = TopicRetention {
            max_age_secs: None,
            max_bytes: Some(1024 * 1024),
        };
    });
    let nodes = deployment
        .iter()
        .map(|(checked, _)| {
            ozzy_proto::NodeId::from_bytes(*checked.identity.brokers[&checked.plan.name].as_bytes())
        })
        .collect::<Vec<_>>();
    let directories = deployment
        .iter()
        .map(|(checked, _)| checked.plan.partitions[0].directory.clone())
        .collect::<Vec<_>>();
    let producer = role_links(&runtime, &deployment[0].0, handshake::PRODUCER).await;
    let consumer = role_links(&runtime, &deployment[0].0, handshake::CONSUMER).await;
    let (mut brokers, mut controls, mut images) =
        start_images(runtime.context().clone(), deployment, true).await;
    let mut writer = live_many(
        &brokers,
        "open live retained lag writer",
        SharedTopicWriter::open(
            &producer,
            "orders",
            SharedTopicWriterConfig::new(limits()),
            RetryPolicy::default(),
        ),
    )
    .await
    .unwrap();
    append_one(&brokers, &mut writer, 1).await;
    let routes = producer.routes(writer.metadata().clone()).await.unwrap();
    let leader = routes.route(0).unwrap().unwrap().leader.unwrap();
    let mut followers = (0..3).filter(|&index| nodes[index] != leader);
    let (lagging, other) = (followers.next().unwrap(), followers.next().unwrap());
    // The lagging copy keeps running and receiving, but writes nothing. It
    // holds at most two windows of 256 operations past its durable tail.
    controls[lagging].hold_record_writes(true);
    let tail = stopped_tail(&controls[lagging].image().await, &directories[lagging]) + 512;
    let mut number = 1;
    loop {
        for _ in 0..50 {
            number += 1;
            append_one(&brokers, &mut writer, number).await;
        }
        let mut all = true;
        for index in (0..3).filter(|&index| index != lagging) {
            all &= retired_past(&controls[index].image().await, &directories[index], tail);
        }
        if all {
            break;
        }
        assert!(number < 5000, "retention never passed the lagging copy");
    }
    controls[lagging].hold_record_writes(false);
    let recovered = recovered(&brokers, &controls[lagging], &directories[lagging]).await;
    joined(
        &brokers,
        &controls[lagging],
        &directories[lagging],
        recovered.last_normal_view,
    )
    .await;
    // Confirmation now needs the recovered copy.
    brokers.remove(other).shutdown().await.unwrap();
    controls.remove(other);
    images.remove(other).await.unwrap();
    number += 1;
    append_one(&brokers, &mut writer, number).await;
    read_retained(&brokers, &consumer, number as u64, ReaderStart::Earliest).await;
    writer.close().await.unwrap();
    producer.shutdown().await.unwrap();
    consumer.shutdown().await.unwrap();
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
    for image in images {
        image.await.unwrap();
    }
}

/// Wait until every listed copy retired the history through `tail`.
async fn retired(
    brokers: &[Broker],
    controls: &[std::sync::Arc<ozzy_sim::broker::Control>],
    directories: &[PathBuf],
    tail: u64,
) {
    live_many(brokers, "retire history past the stopped copy", async {
        loop {
            let mut all = true;
            for (control, directory) in controls.iter().zip(directories) {
                all &= retired_past(&control.image().await, directory, tail);
            }
            if all {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

/// Wait until a nonvoting copy publishes its recovered checkpoint and
/// configuration, and return the selected manifest.
async fn recovered(
    brokers: &[Broker],
    control: &ozzy_sim::broker::Control,
    directory: &Path,
) -> Manifest {
    live_many(brokers, "recover lagging retained checkpoint", async {
        loop {
            let image = control.image().await;
            let manifest = selected(&image, directory);
            if manifest.checkpoint.is_some()
                && ozzy_replication::ConfigurationRecord::decode(
                    image
                        .bytes(&directory.join("CONFIGURATION"), false)
                        .unwrap(),
                )
                .is_ok()
            {
                return manifest;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
}

/// Wait until a recovered copy installs a normal view after `recovered_view`.
async fn joined(
    brokers: &[Broker],
    control: &ozzy_sim::broker::Control,
    directory: &Path,
    recovered_view: u64,
) {
    live_many(brokers, "join a normal view after recovery", async {
        while selected(&control.image().await, directory).last_normal_view <= recovered_view {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
async fn disk_quorum_cluster_restart_with_an_ancient_replica_preserves_retained_history() {
    restart_with_ancient_replica().await;
}

async fn restart_with_ancient_replica() {
    let runtime = WriterRuntime::new().unwrap();
    let context = runtime.context().clone();
    let root = PathBuf::from(format!("/ozzy-ancient-restart-{}", Uuid::now_v7()));
    let deployment = deployment_with(&root, DeploymentMode::Three, 1, |config| {
        config.topics.get_mut("orders").unwrap().retention = TopicRetention {
            max_age_secs: None,
            max_bytes: Some(1024 * 1024),
        };
    });
    let restart = deployment.clone();
    let producer = role_links(&runtime, &deployment[0].0, handshake::PRODUCER).await;
    let (mut brokers, mut controls, mut images) =
        start_images(context.clone(), deployment, true).await;
    let config = SharedTopicWriterConfig::new(limits());
    let mut writer = live_many(
        &brokers,
        "open ancient restart writer",
        SharedTopicWriter::open(&producer, "orders", config.clone(), RetryPolicy::default()),
    )
    .await
    .unwrap();
    let identity = writer.identity();
    append_one(&brokers, &mut writer, 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    brokers.remove(0).shutdown().await.unwrap();
    controls.remove(0);
    let ancient = images.remove(0).await.unwrap();
    for number in 2..=600 {
        append_one(&brokers, &mut writer, number).await;
    }
    writer.close().await.unwrap();
    let ancient_directory = &restart[0].0.plan.partitions[0].directory;
    let tail = stopped_tail(&ancient, ancient_directory);
    let directories = restart[1..]
        .iter()
        .map(|(checked, _)| checked.plan.partitions[0].directory.clone())
        .collect::<Vec<_>>();
    retired(&brokers, &controls, &directories, tail).await;
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
    let mut stopped = Vec::new();
    for image in images {
        stopped.push(image.await.unwrap());
    }
    stopped.insert(0, ancient);
    assert_ancient_history_retired(&stopped, &restart);
    let mut brokers = Vec::new();
    let mut controls = Vec::new();
    let mut images = Vec::new();
    let mut stopped = restart
        .into_iter()
        .zip(stopped)
        .map(Some)
        .collect::<Vec<_>>();
    // The ancient copy reports before the second healthy copy can join the
    // candidate's quorum. Healthy history must remain eligible throughout.
    for index in [0, 2, 1] {
        let ((checked, local), image) = stopped[index].take().unwrap();
        let (broker, control, image) =
            start_image(context.clone(), checked, local, Memory::new(image, true)).await;
        brokers.push(broker);
        controls.push(control);
        images.push(image);
        if index == 2 {
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
    // The first election, with the ancient copy and one healthy copy,
    // expires without selecting the ancient history. The next view's primary
    // is the ancient copy. It withdraws into recovery, and its recovery
    // requests end that view without its doubled election deadline.
    let mut writer = live_many(
        &brokers,
        "resume with ancient replica after complete cluster restart",
        SharedTopicWriter::resume(
            &producer,
            "orders",
            identity,
            config,
            RetryPolicy::default(),
        ),
    )
    .await
    .unwrap();
    append_one(&brokers, &mut writer, 601).await;
    writer.close().await.unwrap();
    producer.shutdown().await.unwrap();
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
    for image in images {
        image.await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn disk_quorum_retained_history_survives_complete_cluster_restart_and_producer_resume() {
    complete_cluster_restart().await;
}

#[expect(
    clippy::too_many_lines,
    reason = "one complete retained-history restart and producer-resume scenario"
)]
async fn complete_cluster_restart() {
    use ozzy_proto::Offset;
    use ozzy_runtime::replicated::TopicCheckpoint;
    let runtime = WriterRuntime::new().unwrap();
    let root = PathBuf::from(format!("/ozzy-retained-restart-{}", Uuid::now_v7()));
    let deployment = deployment_with(&root, DeploymentMode::Three, 1, |config| {
        config.topics.get_mut("orders").unwrap().retention = TopicRetention {
            max_age_secs: None,
            max_bytes: Some(RETAINED as u64 * 1024 * 1024),
        };
    });
    let restart = deployment.clone();
    let limits = DataLimits {
        envelope: EnvelopeLimits {
            max_payload_bytes: 4 * RECORD,
            ..limits().envelope
        },
        max_record_bytes: 2 * RECORD,
        ..limits()
    };
    let checked = &deployment[0].0;
    let producer = role_links_with_limits(&runtime, checked, handshake::PRODUCER, limits).await;
    let consumer = role_links_with_limits(&runtime, checked, handshake::CONSUMER, limits).await;
    let (brokers, controls, images) =
        start_images(runtime.context().clone(), deployment, true).await;
    let mut config = SharedTopicWriterConfig::new(limits);
    config.compress_payloads = false;
    let mut writer = live_many(
        &brokers,
        "open full retained restart writer",
        SharedTopicWriter::open(&producer, "orders", config.clone(), RetryPolicy::default()),
    )
    .await
    .unwrap();
    let identity = writer.identity();
    for number in 1..=600 {
        append_sized(&brokers, &mut writer, number, RECORD).await;
    }
    let routes = producer.routes(writer.metadata().clone()).await.unwrap();
    let leader = routes.route(0).unwrap().unwrap().leader.unwrap();
    writer.close().await.unwrap();
    let tail = retained_tail(&brokers, &controls, &restart, leader).await;
    let mut reader = live_many(
        &brokers,
        "resolve time seek before disconnect",
        TopicReader::open(
            consumer.clone(),
            "orders",
            TopicReaderConfig {
                start: ReaderStart::Timestamp(0),
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    let mut first = live_many(&brokers, "read before disconnect", reader.next())
        .await
        .unwrap();
    assert!(first.offset.get() > 0);
    // Copies can roll at different operations. A future leader may advance
    // the earliest retained floor, so continue from what all of them keep.
    while first.offset.get() < tail {
        first = live_many(&brokers, "advance into the common tail", reader.next())
            .await
            .unwrap();
    }
    let floor = first.offset.get();
    assert!(floor > 0 && floor + 5 < 600);
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
    let mut restarted = Vec::new();
    let mut restarted_images = Vec::new();
    for ((checked, local), image) in restart.into_iter().zip(images) {
        let image = image.await.unwrap();
        let (broker, _, image) = start_image(
            runtime.context().clone(),
            checked,
            local,
            Memory::new(image, true),
        )
        .await;
        restarted.push(broker);
        restarted_images.push(image);
    }
    let mut writer = resumed_writer(&restarted, &producer, identity, config).await;
    let next = live_many(
        &restarted,
        "continue resolved seek after reconnect",
        reader.next(),
    )
    .await
    .unwrap();
    assert_eq!(next.offset, Offset::new(floor + 1));
    live_many(&restarted, "close reconnected seek", reader.close())
        .await
        .unwrap();
    read_cold_seeks(&restarted, &consumer, identity.topic, floor).await;
    let mut latest = parked_latest(&restarted, &consumer).await;
    append_one(&restarted, &mut writer, 601).await;
    let record = live_many(&restarted, "deliver after latest", latest.next())
        .await
        .unwrap();
    assert_eq!(record.offset, Offset::new(600));
    latest.close().await.unwrap();
    // Earliest can resolve before another copy's retained floor wins after
    // restart. Verify the common tail across that authority change.
    read_retained(
        &restarted,
        &consumer,
        601,
        ReaderStart::Checkpoint(TopicCheckpoint {
            topic: identity.topic,
            positions: vec![(0, Offset::new(tail))],
        }),
    )
    .await;
    writer.close().await.unwrap();
    producer.shutdown().await.unwrap();
    consumer.shutdown().await.unwrap();
    for broker in restarted {
        broker.shutdown().await.unwrap();
    }
    for image in restarted_images {
        image.await.unwrap();
    }
}

/// Bytes of a record of the restarted topic: three disk blocks, so a segment
/// of 1 MiB takes about 85.
const RECORD: usize = 11 * 1024;
/// Segments that the topic's limit keeps.
const RETAINED: usize = 4;

/// Wait until every copy retired what is over the limit. The leader's segments
/// decide what goes, so a follower whose oldest one ends later keeps it. Return
/// where a segment begins that each copy still keeps after it rolls twice more:
/// a new view can begin another one.
async fn retained_tail(
    brokers: &[Broker],
    controls: &[std::sync::Arc<ozzy_sim::broker::Control>],
    deployment: &[(CheckedConfig, ozzy_config::BrokerIdentity)],
    leader: ozzy_proto::NodeId,
) -> u64 {
    live_many(
        brokers,
        "retire history over the limit on every copy",
        async {
            loop {
                let mut tail = 0;
                let mut ready = true;
                for (control, (checked, _)) in controls.iter().zip(deployment) {
                    let image = control.image().await;
                    let manifest = selected(&image, &checked.plan.partitions[0].directory);
                    let segments = &manifest.segments;
                    let node = checked.identity.brokers[&checked.plan.name];
                    let most = RETAINED + usize::from(node.as_bytes() != leader.as_bytes());
                    ready &= manifest.checkpoint.is_some() && segments.len() <= most;
                    if !ready {
                        break;
                    }
                    // This fixture appends one record per operation. Control
                    // operations only increase this conservative offset bound.
                    let kept = &segments[segments.len() - 2];
                    tail = tail.max(kept.first_chain.next_op_number() - 1);
                }
                if ready {
                    assert!(tail + 5 < 600);
                    return tail;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        },
    )
    .await
}

async fn read_cold_seeks(
    brokers: &[Broker],
    consumer: &BrokerLinks,
    topic: ozzy_proto::TopicId,
    floor: u64,
) {
    use ozzy_proto::Offset;
    use ozzy_runtime::replicated::{ReaderStart, TopicCheckpoint};
    for start in [
        ReaderStart::record_id(
            0,
            MessageId::from_bytes(u128::from(floor + 6).to_be_bytes()),
        ),
        ReaderStart::Checkpoint(TopicCheckpoint {
            topic,
            positions: vec![(0, Offset::new(floor + 5))],
        }),
    ] {
        let mut reader = live_many(
            brokers,
            "seek cold retained segments",
            TopicReader::open(
                consumer.clone(),
                "orders",
                TopicReaderConfig {
                    start,
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();
        let record = live_many(brokers, "read cold seek payload", reader.next())
            .await
            .unwrap();
        assert_eq!(record.offset, Offset::new(floor + 5));
        assert_eq!(record.payload[0].as_ref(), &[(floor + 6) as u8; RECORD]);
        live_many(brokers, "close cold seek", reader.close())
            .await
            .unwrap();
    }
}

async fn parked_latest(brokers: &[Broker], consumer: &BrokerLinks) -> TopicReader {
    use ozzy_proto::Offset;
    use ozzy_runtime::replicated::ReaderStart;
    let mut latest = live_many(
        brokers,
        "resolve latest after restart",
        TopicReader::open(
            consumer.clone(),
            "orders",
            TopicReaderConfig {
                start: ReaderStart::Latest,
                ..Default::default()
            },
        ),
    )
    .await
    .unwrap();
    // Poll subscription setup while the confirmed end is still 600.
    live_many(brokers, "park latest at confirmed end", async {
        loop {
            {
                let mut next = std::pin::pin!(latest.next());
                assert!(futures::poll!(next.as_mut()).is_pending());
            }
            if latest.checkpoint().positions == [(0, Offset::new(600))] {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    latest
}

async fn resumed_writer(
    brokers: &[Broker],
    producer: &BrokerLinks,
    identity: ozzy_runtime::replicated::ProducerIdentity,
    config: SharedTopicWriterConfig,
) -> SharedTopicWriter {
    live_many(
        brokers,
        "resume retained producer",
        SharedTopicWriter::resume(producer, "orders", identity, config, RetryPolicy::default()),
    )
    .await
    .unwrap()
}

async fn assert_recovered_leader(
    producer: &BrokerLinks,
    writer: &SharedTopicWriter,
    recovered_node: ozzy_proto::NodeId,
) {
    assert_eq!(
        producer
            .routes(writer.metadata().clone())
            .await
            .unwrap()
            .route(0)
            .unwrap()
            .unwrap()
            .leader,
        Some(recovered_node),
        "payload reads must come from the recovered replica"
    );
}

/// The last accepted operation in a stopped copy's evidence.
fn stopped_tail(image: &Image, directory: &Path) -> u64 {
    u64::from_be_bytes(
        image.bytes(&directory.join("DURABLE"), false).unwrap()[72..80]
            .try_into()
            .unwrap(),
    )
}

/// A checkpoint covers history beyond a stopped copy's last operation.
fn retired_past(image: &Image, directory: &Path, tail: u64) -> bool {
    let manifest = selected(image, directory);
    manifest.checkpoint.is_some() && manifest.segments[0].first_chain.next_op_number() > tail + 1
}

fn assert_ancient_history_retired(stopped: &[Image], restart: &[(CheckedConfig, BrokerIdentity)]) {
    let tail = stopped_tail(&stopped[0], &restart[0].0.plan.partitions[0].directory);
    assert!(tail > 0);
    for (image, (checked, _)) in stopped[1..].iter().zip(&restart[1..]) {
        assert!(retired_past(
            image,
            &checked.plan.partitions[0].directory,
            tail
        ));
    }
}
