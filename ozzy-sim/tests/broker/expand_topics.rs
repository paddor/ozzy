//! The created topics of a single broker that expands into three: the
//! newcomers take the records from the source and from nobody else.

use super::runtime_topics::{
    cluster, cluster_on, links, read, settled, sorted, spec, status, write,
};
use super::*;
use ozzy_broker::{CheckedConfig, CreateError, LogState, TopicSpec};
use ozzy_config::{BrokerIdentity, LogRecord};
use ozzy_io::simulation::Image;

/// The single broker of `cluster` with two newcomers.
fn expansion(cluster: &broker::Cluster) -> Vec<(CheckedConfig, BrokerIdentity)> {
    cluster.expansion_with(|config| {
        for (name, broker) in &mut config.brokers {
            broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
        }
    })
}

/// The record of broker `index`'s copy of each partition of `topic` in
/// `image`, and whether the copy still recovers. Those not made yet are left
/// out.
fn copies(
    cluster: &broker::Cluster,
    index: usize,
    topic: &TopicSpec,
    image: &Image,
) -> Vec<(LogRecord, bool)> {
    let checked = &cluster.configs[index].0;
    let root = &checked.local_broker().unwrap().devices["ssd"].root;
    let logs = root.join(ozzy_config::LOG_DIRECTORY);
    let id = uuid::Uuid::from_bytes(*topic.id.as_bytes());
    let copy = |number| {
        let (group, _) = ozzy_config::runtime_partition_ids(id, number);
        let store = logs.join(ozzy_config::log_label(group));
        let record = image.bytes(&store.with_extension("record"), false).ok()?;
        let record = LogRecord::decode(std::str::from_utf8(record).unwrap()).unwrap();
        let configuration = image.bytes(&store.join("CONFIGURATION"), false).ok()?;
        let recovers = ozzy_journal_segment::is_recovery_marker(configuration);
        Some((record, recovers))
    };
    (0..topic.partitions).filter_map(copy).collect()
}

/// Wait until every copy of `topic` on broker `index` holds its history.
async fn recovered(cluster: &broker::Cluster, index: usize, topic: &TopicSpec) {
    loop {
        let image = cluster.controls[index].image().await;
        let copies = copies(cluster, index, topic, &image);
        let whole = copies.iter().filter(|(_, recovers)| !recovers).count();
        if whole == topic.partitions as usize {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A created topic keeps its records through the expansion, and the two
/// newcomers serve it without the source. A deleted one stays deleted. A topic
/// created afterwards is an ordinary one.
#[tokio::test(flavor = "current_thread")]
async fn created_topics_outlast_an_expansion() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster(DeploymentMode::Single).await;
        let (kept, dropped) = (spec(1, "kept"), spec(2, "dropped"));
        for topic in [&kept, &dropped] {
            assert_eq!(cluster.brokers[0].create_topic(topic).await, Ok(()));
        }
        assert_eq!(cluster.brokers[0].delete_topic(dropped.id).await, Ok(()));
        let first = links(&cluster).await;
        let mut written = write(&first, "kept", 0, 24).await;
        first.shutdown().await.unwrap();

        let configs = expansion(&cluster);
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        // Another call finds nothing left to do.
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded(configs, image).await;
        let mut topics = vec![status(&kept, LogState::Ready)];
        settled(&cluster.brokers, &topics).await;
        // The same request again names the topic the source holds.
        assert_eq!(cluster.brokers[1].create_topic(&kept).await, Ok(()));
        for index in [1, 2] {
            cluster.wait_recovered(index).await;
            recovered(&cluster, index, &kept).await;
        }
        let next = spec(3, "next");
        assert_eq!(cluster.brokers[2].create_topic(&next).await, Ok(()));
        topics.push(status(&next, LogState::Ready));
        settled(&cluster.brokers, &topics).await;
        let image = cluster.controls[1].image().await;
        let next_copies = copies(&cluster, 1, &next, &image);
        assert!((next_copies.iter()).all(|(record, _)| record.expansion.is_none()));

        let source = cluster.stop(0).await;
        let others = links(&cluster).await;
        written.extend(write(&others, "kept", 1, 12).await);
        assert_eq!(read(&others, "kept", 36).await, sorted(written.clone()));
        let after = write(&others, "next", 2, 12).await;
        assert_eq!(read(&others, "next", 12).await, sorted(after));
        others.shutdown().await.unwrap();

        // The source follows, and a newcomer that starts again is a voter.
        cluster.restore_clean(0, source).await;
        cluster.brokers[0].ready().await.unwrap();
        cluster.restart_newcomer(1, false).await;
        cluster.brokers[1].ready().await.unwrap();
        settled(&cluster.brokers, &topics).await;
        let image = cluster.controls[1].image().await;
        for (record, recovers) in copies(&cluster, 1, &kept, &image) {
            assert!(!recovers && !record.expansion.unwrap().newcomer);
        }
        let all = links(&cluster).await;
        written.extend(write(&all, "kept", 3, 12).await);
        assert_eq!(read(&all, "kept", 48).await, sorted(written));
        all.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("created topics in an expansion made no bounded progress");
}

/// A single broker that had no room for its copy of a topic expands. The source
/// starts the topic empty, and the newcomers take it from there. Another topic
/// keeps the retention it was given.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_the_single_broker_had_no_room_for_starts_at_the_source() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster(DeploymentMode::Single).await;
        let (kept, late) = (spec(1, "kept"), spec(2, "late"));
        assert_eq!(cluster.brokers[0].create_topic(&kept).await, Ok(()));
        let day = ozzy_config::TopicRetention {
            max_age_secs: Some(86_400),
            max_bytes: None,
        };
        let changed = cluster.brokers[0].set_retention(kept.id, day.into());
        assert_eq!(changed.await, Ok(()));
        let first = links(&cluster).await;
        let written = write(&first, "kept", 0, 12).await;
        first.shutdown().await.unwrap();
        cluster.controls[0].limit_free_space(Some(64 * 1024));
        let failed = cluster.brokers[0].create_topic(&late).await;
        assert!(matches!(failed, Err(CreateError::Failed(_))), "{failed:?}");

        let configs = expansion(&cluster);
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded(configs, image).await;
        let topics = [
            status(&kept, LogState::Ready),
            status(&late, LogState::Ready),
        ];
        settled(&cluster.brokers, &topics).await;
        for index in [1, 2] {
            recovered(&cluster, index, &kept).await;
            recovered(&cluster, index, &late).await;
            let image = cluster.controls[index].image().await;
            for (record, _) in copies(&cluster, index, &kept, &image) {
                assert_eq!(record.topic.unwrap().retention, day);
            }
        }
        cluster.stop(0).await;
        let others = links(&cluster).await;
        assert_eq!(read(&others, "kept", 12).await, sorted(written));
        let written = write(&others, "late", 1, 12).await;
        assert_eq!(read(&others, "late", 12).await, sorted(written));
        others.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("a topic without a copy made no bounded progress in an expansion");
}

/// Two newcomers that know of a topic and lost sight of the source are a
/// quorum of three. They must not lead the topic: it would lack every record.
#[tokio::test(flavor = "current_thread")]
async fn newcomers_lead_no_topic_without_its_records() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let mut cluster = cluster_on(DeploymentMode::Single, Some(clock.clone())).await;
        let kept = spec(1, "kept");
        assert_eq!(cluster.brokers[0].create_topic(&kept).await, Ok(()));
        let first = links(&cluster).await;
        let written = write(&first, "kept", 0, 24).await;
        first.shutdown().await.unwrap();

        let configs = expansion(&cluster);
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded(configs, image).await;
        // They read of the topic from the source, and lose it at once.
        while (cluster.brokers.iter()).any(|broker| broker.catalog_applied() == 0) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        cluster.isolate(0, true);
        let topics = [status(&kept, LogState::Ready)];
        settled(&cluster.brokers, &topics).await;
        // Neither before nor after a restart.
        for _ in 0..2 {
            // Many election and recovery rounds of broker time.
            clock.until(clock.now() + Duration::from_secs(10)).await;
            for index in [1, 2] {
                let image = cluster.controls[index].image().await;
                let copies = copies(&cluster, index, &kept, &image);
                assert_eq!(copies.len(), kept.partitions as usize);
                for (record, recovers) in copies {
                    // One that has the records may vote.
                    let expansion = record.expansion.expect("a copy without a source");
                    assert!(expansion.newcomer || !recovers);
                }
            }
            cluster.restart_newcomers(true).await;
        }
        cluster.isolate(0, false);
        for index in [1, 2] {
            recovered(&cluster, index, &kept).await;
        }
        cluster.stop(0).await;
        let others = links(&cluster).await;
        assert_eq!(read(&others, "kept", 24).await, sorted(written));
        others.shutdown().await.unwrap();
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("newcomers without the source made no bounded progress");
}
