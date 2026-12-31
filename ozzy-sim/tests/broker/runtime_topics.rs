//! Topics created and deleted while the brokers run: `Broker::create_topic`,
//! `delete_topic` and `topics`, in single and three mode, written and read
//! through the SDK. The catalog topic orders the requests across the
//! brokers; the tests ask whichever broker is at hand.

use super::handover::{admins, ask};
use super::*;
use bytes::Bytes;
use ozzy::admin::{PartitionState, PartitionStatus, Reply, Request};
use ozzy_broker::{Broker, CreateError, DeleteError, LogState, TopicSpec, TopicStatus};
use ozzy_proto::{MessageId, TopicId};
use ozzy_runtime::replicated::{
    BrokerLinks, BrokerLinksConfig, ReaderStart, RecordInput, RetryPolicy, SharedTopicWriter,
    SharedTopicWriterConfig, TopicReader, TopicReaderConfig,
};

pub(super) const PARTITIONS: u32 = 3;

pub(super) fn class() -> ozzy_config::TopicClass {
    ozzy_config::TopicClass {
        max_topics: 2,
        max_partitions: 2 * PARTITIONS as usize,
        segment_bytes: 4 * 1024 * 1024,
        max_append_bytes: 64 * 1024,
        deduplication: None,
    }
}

pub(super) async fn cluster(mode: DeploymentMode) -> broker::Cluster {
    cluster_on(mode, None).await
}

/// A cluster with runtime topics and admin endpoints, on manual broker time
/// when given `clock`. Every broker has its copy of the catalog, so a test may
/// limit the room on a device.
pub(super) async fn cluster_on(mode: DeploymentMode, clock: Option<SdkClock>) -> broker::Cluster {
    cluster_with(mode, clock, class()).await
}

/// [`cluster_on`] with runtime topics of `class`.
pub(super) async fn cluster_with(
    mode: DeploymentMode,
    clock: Option<SdkClock>,
    class: ozzy_config::TopicClass,
) -> broker::Cluster {
    let cluster = broker::Cluster::configured(mode, clock, |config| {
        config.runtime_topics = Some(class);
        for (name, broker) in &mut config.brokers {
            broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
        }
    })
    .await;
    for broker in &cluster.brokers {
        broker.ready().await.unwrap();
    }
    let catalog = catalog_group(&cluster);
    for broker in &cluster.brokers {
        while broker.runtime_log(catalog).is_none() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    cluster
}

/// Links with room for the routes of four created topics.
pub(super) async fn links(cluster: &broker::Cluster) -> BrokerLinks {
    let config = links_config(cluster, 4 * PARTITIONS as usize);
    BrokerLinks::connect(&cluster.runtime, config)
        .await
        .unwrap()
}

/// The configuration of [`links`], with room for this many `partitions`.
pub(super) fn links_config(cluster: &broker::Cluster, partitions: usize) -> BrokerLinksConfig {
    let limits = ozzy_sim::client::DATA_LIMITS;
    ozzy_sim::client::links_config(
        &cluster.configs[0].0,
        partitions,
        SdkClock::default(),
        limits,
    )
}

pub(super) fn spec(id: u8, name: &str) -> TopicSpec {
    TopicSpec {
        id: TopicId::from_bytes([id; 16]),
        name: name.to_owned(),
        partitions: PARTITIONS,
        partitioner_seed: 7,
        segment_bytes: None,
        retention: ozzy_config::TopicRetention::default(),
        deduplication: None,
        delay: None,
        producer_idle_secs: None,
    }
}

pub(super) fn status(spec: &TopicSpec, state: LogState) -> TopicStatus {
    TopicStatus {
        id: spec.id,
        name: spec.name.clone(),
        partitions: spec.partitions,
        state,
    }
}

/// Wait until every broker in `brokers` lists exactly `topics`.
pub(super) async fn settled(brokers: &[Broker], topics: &[TopicStatus]) {
    while brokers.iter().any(|broker| broker.topics() != topics) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Wait until no copy of a partition is in an election: a new partition starts
/// with one. A copy that takes part stores a promise, and a broker that cannot
/// store it stops, so a test fills a disk only after this. On manual broker
/// time no other election follows by itself.
pub(super) async fn elected(cluster: &broker::Cluster) {
    let consoles = admins(cluster).await;
    let views = |rows: Vec<PartitionStatus>| {
        let settled = |row: &PartitionStatus| row.state != PartitionState::Electing && row.ready;
        let views = rows
            .iter()
            .map(|row| settled(row).then_some((row.group, row.view)));
        views.collect::<Option<std::collections::BTreeSet<_>>>()
    };
    loop {
        let mut held = Vec::new();
        for admin in &consoles {
            let Reply::Partitions(partitions) = ask(admin, Request::Partitions).await else {
                panic!("no partitions");
            };
            held.push(views(partitions.rows));
        }
        if held[0].is_some() && held.iter().all(|views| *views == held[0]) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    for admin in consoles {
        admin.close().await;
    }
}

/// Write `count` records to `topic`, spread over its partitions by key,
/// and return their payloads once each is confirmed.
pub(super) async fn write(links: &BrokerLinks, topic: &str, wave: u8, count: u8) -> Vec<Vec<u8>> {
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
pub(super) async fn read(links: &BrokerLinks, topic: &str, count: usize) -> Vec<Vec<u8>> {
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

/// The one partition of the catalog topic.
fn catalog_group(cluster: &broker::Cluster) -> ozzy_proto::GroupId {
    let topic = ozzy_config::catalog_topic_id(cluster.configs[0].0.identity.cluster);
    let (group, _) = ozzy_config::runtime_partition_ids(topic, 0);
    ozzy_proto::GroupId::from_bytes(*group.as_bytes())
}

/// The broker that leads the catalog topic.
fn catalog_leader(cluster: &broker::Cluster) -> usize {
    let group = catalog_group(cluster);
    let leads = |broker: &Broker| {
        let log = broker.runtime_log(group).unwrap();
        let role = log.status().borrow().role;
        role == ozzy_broker::log::LogRole::Leader
    };
    cluster.brokers.iter().position(leads).unwrap()
}

pub(super) fn sorted(mut payloads: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    payloads.sort();
    payloads
}

/// A topic created through one broker exists on every broker, is found,
/// written and read through the SDK, comes back after a restart, and is
/// gone after its deletion. Its name is then free for a new topic.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_is_created_served_and_deleted_at_run_time_in_every_mode() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            let last = cluster.brokers.len() - 1;
            let mut client =
                Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
            let links = links(&cluster).await;
            assert!(links.topic("created").await.is_err());
            assert_eq!(cluster.brokers[0].topics(), vec![]);

            let created = spec(1, "created");
            assert_eq!(cluster.brokers[0].create_topic(&created).await, Ok(()));
            settled(&cluster.brokers, &[status(&created, LogState::Ready)]).await;
            for broker in &cluster.brokers {
                // The same spec again is the same topic.
                assert_eq!(broker.create_topic(&created).await, Ok(()));
                assert_eq!(broker.logs(), vec![]);
                // The name belongs to this topic, and "orders" to a
                // configured one.
                assert_eq!(
                    broker.create_topic(&spec(2, "created")).await,
                    Err(CreateError::Exists)
                );
                assert_eq!(
                    broker.create_topic(&spec(2, "orders")).await,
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
                    ..spec(3, "large")
                };
                assert_eq!(broker.create_topic(&large).await, Err(CreateError::Full));
                let seeded = TopicSpec {
                    partitioner_seed: 1 << 63,
                    ..spec(3, "seeded")
                };
                assert!(matches!(
                    broker.create_topic(&seeded).await,
                    Err(CreateError::Invalid(_))
                ));
                for name in ["Not-A-Name", "__catalog", "_hidden"] {
                    assert!(matches!(
                        broker.create_topic(&spec(3, name)).await,
                        Err(CreateError::Invalid(_))
                    ));
                }
                assert_eq!(broker.topics().len(), 1);
                // A partition goes with its topic only.
                assert_eq!(
                    broker.delete_log(created.group(0)).await,
                    Err(DeleteError::Unknown)
                );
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

            // The last broker opens the topic again from its records and
            // applies the catalog again without a change.
            let image = cluster.stop(last).await;
            cluster.restore_clean(last, image).await;
            cluster.brokers[last].ready().await.unwrap();
            settled(&cluster.brokers, &[status(&created, LogState::Ready)]).await;
            written.extend(write(&links, "created", 1, 12).await);
            assert_eq!(
                read(&links, "created", written.len()).await,
                sorted(written.clone())
            );

            // A second topic fills the class.
            let second = spec(4, "second");
            assert_eq!(cluster.brokers[last].create_topic(&second).await, Ok(()));
            let both = [
                status(&created, LogState::Ready),
                status(&second, LogState::Ready),
            ];
            settled(&cluster.brokers, &both).await;
            for broker in &cluster.brokers {
                assert_eq!(
                    broker.create_topic(&spec(5, "third")).await,
                    Err(CreateError::Full)
                );
            }
            let other = write(&links, "second", 2, 6).await;
            assert_eq!(read(&links, "second", other.len()).await, sorted(other));

            assert_eq!(cluster.brokers[last].delete_topic(created.id).await, Ok(()));
            let one = [status(&second, LogState::Ready)];
            settled(&cluster.brokers, &one).await;
            for broker in &cluster.brokers {
                assert_eq!(broker.delete_topic(created.id).await, Ok(()));
                assert_eq!(
                    broker.delete_topic(TopicId::from_bytes([77; 16])).await,
                    Err(DeleteError::Unknown)
                );
                assert_eq!(
                    broker.create_topic(&created).await,
                    Err(CreateError::Deleted)
                );
            }
            assert!(links.topic("created").await.is_err());
            // The name is free again, for a topic with new IDs and no records.
            let again = spec(6, "created");
            assert_eq!(cluster.brokers[0].create_topic(&again).await, Ok(()));
            assert_eq!(links.topic("created").await.unwrap().id(), again.id);
            let fresh = write(&links, "created", 3, 6).await;
            assert_eq!(read(&links, "created", fresh.len()).await, sorted(fresh));
            // The other topics outlived the deletion.
            let pending = client.queue(1).await;
            client.confirm(pending).await;
            let more = write(&links, "second", 4, 6).await;
            assert_eq!(read(&links, "second", 12).await.len(), 6 + more.len());
            // Every broker applied the same entries.
            let applied = cluster.brokers[0].catalog_applied();
            while (cluster.brokers.iter()).any(|broker| broker.catalog_applied() != applied) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }

            links.shutdown().await.unwrap();
            client.close().await;
            cluster.shutdown().await;
        }
    })
    .await
    .expect("runtime topic made no bounded progress");
}

/// Two brokers asked at once for different topics of one name decide alike:
/// one topic exists on every broker, and the other request is refused.
#[tokio::test(flavor = "current_thread")]
async fn brokers_asked_at_once_for_one_name_create_one_topic() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let cluster = cluster(DeploymentMode::Three).await;
        let (first, second) = (spec(1, "raced"), spec(2, "raced"));
        let (one, two) = tokio::join!(
            cluster.brokers[0].create_topic(&first),
            cluster.brokers[1].create_topic(&second),
        );
        let winner = match (one, two) {
            (Ok(()), Err(CreateError::Exists)) => first,
            (Err(CreateError::Exists), Ok(())) => second,
            other => panic!("both requests of one name were answered {other:?}"),
        };
        settled(&cluster.brokers, &[status(&winner, LogState::Ready)]).await;
        let links = links(&cluster).await;
        assert_eq!(links.topic("raced").await.unwrap().id(), winner.id);
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("racing creations made no bounded progress");
}

/// A topic created and one deleted while a broker is down serve on the
/// two others. The broker applies both when it returns, also when it led
/// the catalog topic before.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_that_was_down_applies_what_it_missed() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let links = links(&cluster).await;
        let early = spec(1, "early");
        assert_eq!(cluster.brokers[1].create_topic(&early).await, Ok(()));
        settled(&cluster.brokers, &[status(&early, LogState::Ready)]).await;

        // Stop the broker that leads the catalog topic.
        let leader = catalog_leader(&cluster);
        let image = cluster.stop(leader).await;
        let late = spec(2, "late");
        assert_eq!(cluster.brokers[0].create_topic(&late).await, Ok(()));
        assert_eq!(cluster.brokers[1].delete_topic(early.id).await, Ok(()));
        let topics = [status(&late, LogState::Ready)];
        settled(&cluster.brokers, &topics).await;
        let written = write(&links, "late", 0, 12).await;
        assert_eq!(
            read(&links, "late", written.len()).await,
            sorted(written.clone())
        );

        cluster.restore_clean(leader, image).await;
        cluster.brokers[leader].ready().await.unwrap();
        settled(&cluster.brokers, &topics).await;
        assert!(links.topic("early").await.is_err());
        let more = write(&links, "late", 1, 12).await;
        assert_eq!(
            read(&links, "late", 24).await.len(),
            written.len() + more.len()
        );
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("a returning broker made no bounded progress");
}

/// A request that the catalog cannot take, for want of a quorum, is
/// answered in time. Asked again once the brokers are back, it takes
/// effect once.
#[tokio::test(flavor = "current_thread")]
async fn a_request_without_a_catalog_quorum_is_answered_in_time() {
    let clock = SdkClock::manual();
    let test = Box::pin(super::clock::progress(&clock, async {
        let mut cluster = cluster_on(DeploymentMode::Three, Some(clock.clone())).await;
        let images = [cluster.stop(2).await, cluster.stop(1).await];
        let lone = spec(1, "lone");
        let asked = clock.now();
        let (created, deleted) = tokio::join!(
            cluster.brokers[0].create_topic(&lone),
            cluster.brokers[0].delete_topic(lone.id),
        );
        assert!(
            matches!(created, Err(CreateError::Failed(_))),
            "{created:?}"
        );
        assert!(
            matches!(deleted, Err(DeleteError::Failed(_))),
            "{deleted:?}"
        );
        assert!(clock.now() <= asked + Duration::from_secs(40));

        let [last, middle] = images;
        cluster.restore_clean(1, middle).await;
        cluster.restore_clean(2, last).await;
        for broker in &cluster.brokers {
            broker.ready().await.unwrap();
        }
        // The entries of the late requests may have reached the catalog: a
        // deletion then stands before or after the creation.
        loop {
            match cluster.brokers[0].create_topic(&lone).await {
                Ok(()) | Err(CreateError::Deleted) => break,
                Err(CreateError::Failed(_)) => {}
                other => panic!("the repeated request was answered {other:?}"),
            }
        }
        let applied = cluster.brokers[0].catalog_applied();
        while (cluster.brokers.iter()).any(|broker| broker.catalog_applied() != applied) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // A broker can still be creating or removing the topic.
        let topics = loop {
            let topics = cluster.brokers[0].topics();
            let ready = topics.iter().all(|topic| topic.state == LogState::Ready);
            if ready && (cluster.brokers.iter()).all(|broker| broker.topics() == topics) {
                break topics;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        };
        assert!(topics.len() <= 1, "{topics:?}");
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(120), test)
        .await
        .expect("a request without a quorum made no bounded progress");
}

/// A broker whose device has no room for a new topic lets the others serve
/// it and goes on with the catalog: it applies the topic's deletion and
/// holds the next topic.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_without_room_for_a_topic_goes_on_with_the_catalog() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let cluster = cluster(DeploymentMode::Three).await;
        // Every broker holds the catalog once this topic came and went.
        let first = spec(1, "first");
        assert_eq!(cluster.brokers[0].create_topic(&first).await, Ok(()));
        settled(&cluster.brokers, &[status(&first, LogState::Ready)]).await;
        assert_eq!(cluster.brokers[0].delete_topic(first.id).await, Ok(()));
        settled(&cluster.brokers, &[]).await;
        // Room for metadata, none for a segment: an election can still be on,
        // and a broker that cannot store its promise stops.
        cluster.controls[2].limit_free_space(Some(64 * 1024));
        let tight = spec(2, "tight");
        assert_eq!(cluster.brokers[0].create_topic(&tight).await, Ok(()));
        let ready = [status(&tight, LogState::Ready)];
        settled(&cluster.brokers[..2], &ready).await;
        // The broker without room answers for itself, and at once.
        let answer = cluster.brokers[2].create_topic(&tight).await;
        assert!(matches!(answer, Err(CreateError::Failed(_))), "{answer:?}");
        assert_ne!(cluster.brokers[2].topics(), ready);

        cluster.controls[2].limit_free_space(None);
        assert_eq!(cluster.brokers[1].delete_topic(tight.id).await, Ok(()));
        settled(&cluster.brokers[..2], &[]).await;
        let next = spec(3, "next");
        assert_eq!(cluster.brokers[2].create_topic(&next).await, Ok(()));
        let next = status(&next, LogState::Ready);
        while (cluster.brokers.iter()).any(|broker| !broker.topics().contains(&next)) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let links = links(&cluster).await;
        let written = write(&links, "next", 0, 12).await;
        assert_eq!(read(&links, "next", written.len()).await, sorted(written));
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("a broker without room made no bounded progress");
}

/// A broker that was down while a topic was created and deleted applies
/// both when it returns: it creates its copy among brokers that have none
/// anymore, and removes it again.
#[tokio::test(flavor = "current_thread")]
async fn a_returning_broker_applies_a_creation_the_others_deleted() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let image = cluster.stop(2).await;
        let brief = spec(1, "brief");
        assert_eq!(cluster.brokers[0].create_topic(&brief).await, Ok(()));
        assert_eq!(cluster.brokers[1].delete_topic(brief.id).await, Ok(()));
        // A deleted topic leaves nothing behind.
        let gone = [];
        settled(&cluster.brokers, &gone).await;

        cluster.restore_clean(2, image).await;
        cluster.brokers[2].ready().await.unwrap();
        settled(&cluster.brokers, &gone).await;
        // The catalog goes on for all three.
        let next = spec(2, "next");
        assert_eq!(cluster.brokers[2].create_topic(&next).await, Ok(()));
        settled(&cluster.brokers, &[status(&next, LogState::Ready)]).await;
        cluster.shutdown().await;
    })
    .await
    .expect("a returning broker made no bounded progress");
}

/// The broker that leads a new partition may create it after a client heard of
/// it from the broker that was asked. A write then goes through in moments,
/// well below the 5 seconds after which a request times out.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_takes_records_right_after_its_creation() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let cluster = cluster(DeploymentMode::Three).await;
        let links = links(&cluster).await;
        for round in 1..24 {
            let topic = spec(round, "fresh");
            let broker = &cluster.brokers[usize::from(round % 3)];
            assert_eq!(broker.create_topic(&topic).await, Ok(()));
            let written = write(&links, "fresh", round, 12);
            let written = tokio::time::timeout(Duration::from_secs(4), written).await;
            assert_eq!(written.expect("the write waited").len(), 12);
            assert_eq!(broker.delete_topic(topic.id).await, Ok(()));
            links.forget_topic(topic.id).await.unwrap();
            settled(&cluster.brokers, &[]).await;
        }
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("writes to new topics made no bounded progress");
}
