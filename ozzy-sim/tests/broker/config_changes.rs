//! A deployment that served starts again with one setting changed. Either it
//! serves every confirmed record and takes more, or it refuses to start, and
//! does so again with the old setting.

use super::runtime_topics::{links, settled, spec, status};
use super::*;
use ozzy_broker::{CheckedConfig, LogState};
use ozzy_config::{
    Deployment, LogClass, PartitionOverride, ReadBytes, Shard, StorageWorkers, Topic, TopicClass,
    TopicDeduplication, TopicDelay,
};
use ozzy_io::simulation::Image;
use ozzy_proto::{EnvelopeLimits, MessageId, data::DataLimits};
use ozzy_runtime::replicated::{
    BrokerLinks, ProducerIdentity, ReaderStart, RecordInput, RetryPolicy, SharedTopicWriter,
    SharedTopicWriterConfig, TopicReader, TopicReaderConfig,
};

/// What a broker does with the changed setting.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Then {
    Serves,
    Refuses,
}
use Then::{Refuses, Serves};

type Case = (&'static str, Then, fn(&mut Deployment));

fn orders(config: &mut Deployment) -> &mut Topic {
    config.topics.get_mut("orders").unwrap()
}

/// Change the workers of every device.
fn workers(config: &mut Deployment, change: fn(&mut StorageWorkers)) {
    for broker in config.brokers.values_mut() {
        for device in broker.devices.values_mut() {
            change(&mut device.workers);
        }
    }
}

/// Change every shard.
fn shards(config: &mut Deployment, change: fn(&mut Shard)) {
    for broker in config.brokers.values_mut() {
        broker.topology.shards.iter_mut().for_each(change);
    }
}

/// Give every broker shards with these IDs.
fn shard_ids(config: &mut Deployment, ids: &[u32]) {
    for broker in config.brokers.values_mut() {
        let first = broker.topology.shards[0].clone();
        let shard = |&id| Shard {
            id,
            ..first.clone()
        };
        broker.topology.shards = ids.iter().map(shard).collect();
    }
}

/// The settings every case starts from: none at its lowest.
fn before(config: &mut Deployment) {
    let topic = orders(config);
    topic.segment_bytes = 4 << 20;
    topic.max_append_bytes = 512 << 10;
    topic.retention = ozzy_config::TopicRetention::default();
    topic.deduplication = Some(TopicDeduplication {
        window_millis: 600_000,
        max_entries: 4096,
        max_bytes: 16 << 20,
    });
    config.runtime_topics = Some(TopicClass {
        max_append_bytes: 512 << 10,
        segment_bytes: 4 << 20,
        ..runtime_topics::class()
    });
    shard_ids(config, &[3, 5]);
}

/// As [`before`], for a topic that delays records instead.
fn before_delayed(config: &mut Deployment) {
    before(config);
    let topic = orders(config);
    topic.deduplication = None;
    topic.delay = Some(TopicDelay {
        max_secs: 60,
        max_entries: 1024,
    });
}

const TOPIC: &[Case] = &[
    ("larger segments", Serves, |c| {
        orders(c).segment_bytes = 8 << 20;
    }),
    ("smaller segments", Refuses, |c| {
        orders(c).segment_bytes = 1 << 20;
    }),
    ("larger appends", Serves, |c| {
        orders(c).max_append_bytes = 2 << 20;
    }),
    ("smaller appends", Serves, |c| {
        orders(c).max_append_bytes = 64 << 10;
    }),
    ("a longer producer session", Serves, |c| {
        orders(c).producer_idle_secs *= 2;
    }),
    ("a shorter producer session", Serves, |c| {
        orders(c).producer_idle_secs /= 2;
    }),
    ("retention by age", Serves, |c| {
        orders(c).retention.max_age_secs = Some(86_400);
    }),
    ("retention by size", Serves, |c| {
        orders(c).retention.max_bytes = Some(64 << 20);
    }),
    ("more message IDs", Serves, |c| {
        deduplication(c).max_entries = 8192;
    }),
    ("more room for message IDs", Serves, |c| {
        deduplication(c).max_bytes = 32 << 20;
    }),
];

/// What the identity of a deployment holds, which no configuration changes.
const IDENTITY: &[Case] = &[
    ("another window", Refuses, |c| {
        deduplication(c).window_millis += 1;
    }),
    ("no deduplication", Refuses, |c| {
        orders(c).deduplication = None;
    }),
    ("more partitions", Refuses, |c| orders(c).partitions += 1),
    ("fewer partitions", Refuses, |c| orders(c).partitions -= 1),
    ("another seed", Refuses, |c| orders(c).partitioner_seed += 1),
    ("a further topic", Refuses, |c| {
        c.topics.insert("further".into(), Topic::default());
    }),
    ("a renamed topic", Refuses, |c| {
        let topic = c.topics.remove("orders").unwrap();
        c.topics.insert("renamed".into(), topic);
    }),
];

const DELAY: &[Case] = &[
    ("more delayed records", Serves, |c| {
        delay(c).max_entries = 4096;
    }),
    ("fewer delayed records", Serves, |c| {
        delay(c).max_entries = 16;
    }),
    ("another maximum delay", Refuses, |c| delay(c).max_secs += 1),
    ("no delay", Refuses, |c| orders(c).delay = None),
];

fn deduplication(config: &mut Deployment) -> &mut TopicDeduplication {
    orders(config).deduplication.as_mut().unwrap()
}

fn delay(config: &mut Deployment) -> &mut TopicDelay {
    orders(config).delay.as_mut().unwrap()
}

const SHARDS: &[Case] = &[
    ("one shard", Serves, |c| shard_ids(c, &[3])),
    ("more shards", Serves, |c| shard_ids(c, &[3, 5, 6, 9])),
    ("other shards", Serves, |c| shard_ids(c, &[1, 2])),
    ("a partition on another shard", Serves, |c| {
        for broker in c.brokers.values_mut() {
            broker.topology.partitions = [3, 5, 3, 5]
                .into_iter()
                .zip(0..)
                .map(|(shard, partition)| PartitionOverride {
                    topic: "orders".into(),
                    partition,
                    shard,
                })
                .collect();
        }
    }),
    ("fewer append slots", Serves, |c| {
        shards(c, |s| s.budget.append_slots = 64);
    }),
    ("more append slots", Serves, |c| {
        shards(c, |s| s.budget.append_slots = 16_384);
    }),
    ("less memory", Serves, |c| {
        shards(c, |s| s.budget.resident_bytes = 32 << 20);
    }),
    ("a small read window", Serves, |c| {
        shards(c, |s| s.budget.read_bytes = ReadBytes::Bytes(16 << 20));
    }),
    ("fewer control slots", Serves, |c| {
        shards(c, |s| s.budget.control_slots = 16);
    }),
];

/// As [`before`], with a second device. Shard 3 writes to the first one and
/// shard 5 to the second, and so do the partitions of the configured topic.
fn before_on_two_devices(config: &mut Deployment) {
    before(config);
    for broker in config.brokers.values_mut() {
        let mut second = broker.devices["ssd"].clone();
        second.root.set_extension("second");
        broker.devices.insert("second".into(), second);
        broker.topology.shards[1].device = "second".into();
        broker.topology.partitions = [3, 5, 3, 5]
            .into_iter()
            .zip(0..)
            .map(|(shard, partition)| PartitionOverride {
                topic: "orders".into(),
                partition,
                shard,
            })
            .collect();
    }
}

/// Give every broker a further shard on `device`.
fn further_shard(config: &mut Deployment, device: &str) {
    for broker in config.brokers.values_mut() {
        let mut shard = broker.topology.shards[0].clone();
        shard.id = 9;
        shard.device = device.into();
        broker.topology.shards.push(shard);
    }
}

const DEVICES: &[Case] = &[
    ("another shard on the first device", Serves, |c| {
        further_shard(c, "ssd");
    }),
    ("another shard on the second device", Serves, |c| {
        further_shard(c, "second");
    }),
    ("shards in another order", Serves, |c| {
        for broker in c.brokers.values_mut() {
            broker.topology.shards.reverse();
        }
    }),
];

const LIMITS: &[Case] = &[
    ("one writer more", Serves, |c| {
        workers(c, |w| w.write_threads += 1);
    }),
    ("fewer jobs", Serves, |c| {
        workers(c, |w| (w.max_inflight, w.queued_jobs) = (4, 32));
    }),
    ("less room for jobs", Serves, |c| {
        workers(c, |w| w.queued_bytes = 16 << 20);
    }),
    ("fewer open files", Serves, |c| {
        workers(c, |w| w.open_handles = 512);
    }),
    ("more topics", Serves, |c| c.limits.max_topics *= 2),
    ("more partitions in all", Serves, |c| {
        c.limits.max_partitions *= 2;
    }),
    ("more clients", Serves, |c| c.limits.max_clients *= 2),
    ("fewer clients", Serves, |c| c.limits.max_clients = 16),
    ("another clock offset", Serves, |c| {
        c.cluster.max_clock_offset_millis *= 2;
    }),
    ("room for logs", Serves, |c| {
        c.logs = Some(LogClass {
            segment_bytes: 1 << 20,
            max_append_bytes: 64 << 10,
            max_logs: 4,
        });
    }),
];

const ROOM: &[Case] = &[
    ("room for fewer partitions than there are", Refuses, |c| {
        c.runtime_topics.as_mut().unwrap().max_partitions = 1;
    }),
    ("room for just the partitions there are", Serves, |c| {
        let class = c.runtime_topics.as_mut().unwrap();
        (class.max_topics, class.max_partitions) = (1, runtime_topics::PARTITIONS as usize);
    }),
    ("no created topics", Refuses, |c| c.runtime_topics = None),
];

fn resources() -> HostResources {
    HostResources {
        cpus: BTreeMap::from([(0, Some(0))]),
        memory_nodes: [0].into(),
        memory_bytes: 16 << 30,
        linux_aio: true,
    }
}

/// `checked` with its deployment changed, as an edited file gives it.
fn changed(checked: &CheckedConfig, change: fn(&mut Deployment)) -> CheckedConfig {
    let mut config = checked.deployment.deployment().clone();
    change(&mut config);
    let deployment = config.validate().unwrap();
    CheckedConfig {
        plan: deployment
            .broker_plan(&checked.plan.name, &resources())
            .unwrap(),
        deployment,
        identity: checked.identity.clone(),
    }
}

/// Partition, offset, ID, and payload of a record.
type Row = (u32, u64, MessageId, Vec<u8>);

/// Confirm `count` records of 1 KiB, spread over the partitions.
async fn send(writer: &mut SharedTopicWriter, count: u8) {
    let mut pending = Vec::new();
    for index in 0..count {
        let id = MessageId::from_bytes(uuid::Uuid::now_v7().into_bytes());
        let record = RecordInput::single(id, vec![index; 1024].into());
        pending.push(writer.send(record, Some(&[index])).await.unwrap());
    }
    for record in pending {
        record.confirmed().await.unwrap();
    }
}

/// The first `count` records of `topic`.
async fn rows(links: &BrokerLinks, topic: &str, count: usize) -> Vec<Row> {
    let config = TopicReaderConfig {
        start: ReaderStart::Earliest,
        ..TopicReaderConfig::default()
    };
    let mut reader = TopicReader::open(links.clone(), topic, config)
        .await
        .unwrap();
    let mut rows = Vec::new();
    while rows.len() < count {
        let record = reader.next().await.unwrap();
        let payload = record.payload.to_vec().concat();
        let offset = record.offset.get();
        rows.push((record.partition, offset, record.message_id, payload));
    }
    reader.close().await.unwrap();
    rows.sort();
    rows
}

const TOPICS: [&str; 2] = ["orders", "made"];
const WAVE: u8 = 64;

/// A configured topic and one created at run time, each with a wave of
/// records.
struct Served {
    cluster: broker::Cluster,
    /// What each stopped broker has on its device.
    images: Vec<Image>,
    configs: Vec<(CheckedConfig, ozzy_config::BrokerIdentity)>,
    producers: Vec<ProducerIdentity>,
    records: Vec<Vec<Row>>,
}

impl Served {
    async fn new(mode: DeploymentMode, before: fn(&mut Deployment)) -> Self {
        let mut cluster = broker::Cluster::configured(mode, None, before).await;
        let topic = spec(1, "made");
        assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
        settled(&cluster.brokers, &[status(&topic, LogState::Ready)]).await;
        let links = links(&cluster).await;
        let (mut producers, mut records) = (Vec::new(), Vec::new());
        for topic in TOPICS {
            let config = SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS);
            let writer = SharedTopicWriter::open(&links, topic, config, RetryPolicy::default());
            let mut writer = writer.await.unwrap();
            send(&mut writer, WAVE).await;
            producers.push(writer.identity());
            writer.close().await.unwrap();
            records.push(rows(&links, topic, WAVE.into()).await);
        }
        links.shutdown().await.unwrap();
        Self {
            images: stop_all(&mut cluster).await,
            configs: cluster.configs.clone(),
            cluster,
            producers,
            records,
        }
    }

    /// Start again with one setting changed, and with the old one if the
    /// brokers refuse that.
    async fn check(&mut self, (name, then, change): Case) {
        println!("{name}");
        let cluster = &mut self.cluster;
        let mut images = self.images.clone();
        for ((checked, _), (old, _)) in cluster.configs.iter_mut().zip(&self.configs) {
            *checked = changed(old, change);
        }
        if then == Refuses {
            let (error, image) = match cluster.try_restore(0, images.remove(0)).await {
                Err(refused) => *refused,
                Ok(()) => cluster.stop_failed(0).await,
            };
            println!("  {error}");
            images.insert(0, image);
            cluster.configs.clone_from(&self.configs);
        }
        for (index, image) in images.into_iter().enumerate() {
            let started = cluster.try_restore(index, image).await;
            started.unwrap_or_else(|refused| panic!("{name}: {}", refused.0));
        }
        for broker in &cluster.brokers {
            broker.ready().await.unwrap();
        }
        let links = links(cluster).await;
        for ((topic, &producer), records) in TOPICS.iter().zip(&self.producers).zip(&self.records) {
            assert_eq!(&rows(&links, topic, records.len()).await, records, "{name}");
            let config = SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS);
            let retry = RetryPolicy::default();
            let writer = SharedTopicWriter::resume(&links, topic, producer, config, retry);
            let mut writer = writer.await.unwrap();
            send(&mut writer, WAVE).await;
            writer.close().await.unwrap();
            let after = rows(&links, topic, records.len() + usize::from(WAVE)).await;
            assert!(records.iter().all(|record| after.contains(record)));
        }
        links.shutdown().await.unwrap();
        stop_all(cluster).await;
    }

    /// Change one setting on one broker after the other, as an operator who
    /// wants no downtime does. Each misses records while it is down, and
    /// the next one stops as soon as it is back.
    async fn roll(&mut self, (name, _, change): Case) {
        println!("{name}");
        let cluster = &mut self.cluster;
        cluster.configs.clone_from(&self.configs);
        for (index, image) in self.images.iter().enumerate() {
            let started = cluster.try_restore(index, image.clone()).await;
            started.unwrap_or_else(|refused| panic!("{name}: {}", refused.0));
        }
        for broker in &cluster.brokers {
            broker.ready().await.unwrap();
        }
        let links = links(cluster).await;
        let mut writers = Vec::new();
        for (topic, &producer) in TOPICS.iter().zip(&self.producers) {
            let config = SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS);
            let retry = RetryPolicy::default();
            let writer = SharedTopicWriter::resume(&links, topic, producer, config, retry);
            writers.push(writer.await.unwrap());
        }
        for index in 0..cluster.brokers.len() {
            println!("  broker {index}");
            let image = cluster.stop(index).await;
            for writer in &mut writers {
                send(writer, WAVE).await;
            }
            let checked = &mut cluster.configs[index].0;
            *checked = changed(checked, change);
            let started = cluster.try_restore(index, image).await;
            started.unwrap_or_else(|refused| panic!("{name}: {}", refused.0));
            cluster.brokers[index].ready().await.unwrap();
        }
        for writer in &mut writers {
            send(writer, WAVE).await;
        }
        for (topic, writer) in TOPICS.iter().zip(writers) {
            writer.close().await.unwrap();
            let waves = 2 + cluster.brokers.len();
            rows(&links, topic, waves * usize::from(WAVE)).await;
        }
        links.shutdown().await.unwrap();
        stop_all(cluster).await;
    }
}

/// Stop every broker, and return what each has on its device.
async fn stop_all(cluster: &mut broker::Cluster) -> Vec<Image> {
    let mut images = Vec::new();
    for index in (0..cluster.brokers.len()).rev() {
        images.insert(0, cluster.stop(index).await);
    }
    images
}

/// Check every case on a copy of the same devices.
async fn check_all(mode: DeploymentMode, before: fn(&mut Deployment), cases: &[Case]) {
    let limit = Duration::from_secs(30);
    let served = tokio::time::timeout(limit, Box::pin(Served::new(mode, before)));
    let mut served = served.await.expect("no bounded progress before a change");
    for &case in cases {
        tokio::time::timeout(limit, Box::pin(served.check(case)))
            .await
            .unwrap_or_else(|_| panic!("{}: no bounded progress", case.0));
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_broker_keeps_its_records_over_a_change_of_a_topic() {
    check_all(DeploymentMode::Single, before, TOPIC).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_broker_keeps_its_records_over_a_change_of_its_identity() {
    check_all(DeploymentMode::Single, before, IDENTITY).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_broker_keeps_its_records_over_a_change_of_its_shards() {
    check_all(DeploymentMode::Single, before, SHARDS).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_broker_keeps_its_records_over_a_change_of_its_limits() {
    check_all(DeploymentMode::Single, before, LIMITS).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_broker_keeps_delayed_records_over_a_change() {
    check_all(DeploymentMode::Single, before_delayed, DELAY).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_broker_keeps_its_records_over_a_change_of_its_devices() {
    check_all(DeploymentMode::Single, before_on_two_devices, DEVICES).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_broker_keeps_created_topics_over_a_change_of_their_room() {
    check_all(DeploymentMode::Single, before, ROOM).await;
}

/// One case of each kind. `stress` has the others.
#[tokio::test(flavor = "current_thread")]
async fn three_brokers_keep_their_records_over_a_change() {
    let some = [TOPIC[3], SHARDS[0], ROOM[2]];
    check_all(DeploymentMode::Three, before, &some).await;
}

mod stress {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn three_brokers_keep_their_records_over_every_change() {
        for cases in [TOPIC, IDENTITY, SHARDS, LIMITS, ROOM] {
            check_all(DeploymentMode::Three, before, cases).await;
        }
        check_all(DeploymentMode::Three, before_delayed, DELAY).await;
        check_all(DeploymentMode::Three, before_on_two_devices, DEVICES).await;
    }
}

/// Room for one record of up to 400 KiB.
const LARGE: DataLimits = DataLimits {
    envelope: EnvelopeLimits {
        max_metadata_bytes: 16 * 1024,
        max_payload_bytes: 400 << 10,
    },
    max_records: 1,
    max_parts: 1,
    max_record_bytes: 400 << 10,
};

async fn large_links(cluster: &broker::Cluster) -> BrokerLinks {
    let clock = SdkClock::default();
    let config = ozzy_sim::client::links_config(&cluster.configs[0].0, 4, clock, LARGE);
    BrokerLinks::connect(&cluster.runtime, config)
        .await
        .unwrap()
}

/// Confirm records of these sizes on one partition.
async fn write_sizes(links: &BrokerLinks, sizes: impl Iterator<Item = usize>) {
    let config = SharedTopicWriterConfig::new(LARGE);
    let writer = SharedTopicWriter::open(links, "orders", config, RetryPolicy::default());
    let mut writer = writer.await.unwrap();
    let mut state = 1_u64;
    let mut pending = Vec::new();
    for size in sizes {
        // Bytes that do not compress.
        let body: Vec<u8> = std::iter::repeat_with(|| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()
        })
        .take(size / 8)
        .flatten()
        .collect();
        let id = MessageId::from_bytes(uuid::Uuid::now_v7().into_bytes());
        let sent = writer.send(RecordInput::single(id, body.into()), Some(b"one"));
        pending.push(sent.await.unwrap());
    }
    for record in pending {
        record.confirmed().await.unwrap();
    }
    writer.close().await.unwrap();
}

/// The size of the last record, which no other has.
const LAST: usize = 24;

/// Read from the first record to the last, or to the first error.
async fn read_sizes(links: &BrokerLinks) -> (Vec<usize>, Option<String>) {
    let config = TopicReaderConfig {
        start: ReaderStart::Earliest,
        ..TopicReaderConfig::default()
    };
    let mut reader = TopicReader::open(links.clone(), "orders", config)
        .await
        .unwrap();
    let mut sizes = Vec::new();
    while sizes.last() != Some(&LAST) {
        match reader.next().await {
            Ok(record) => sizes.push(record.payload.to_vec().concat().len()),
            Err(error) => return (sizes, Some(format!("{error:?}"))),
        }
    }
    reader.close().await.unwrap();
    (sizes, None)
}

/// A log holds a record above a lowered append limit. The broker does not
/// start, wherever in the log it is. It does if the append fits and only the
/// room for payload is too small now: consumers then read up to that record.
/// The old limit brings everything back.
#[tokio::test(flavor = "current_thread")]
async fn a_record_above_a_lowered_limit_is_kept() {
    let test = async {
        for (large, filler, starts) in [
            (300 << 10, 1, false),
            (300 << 10, 600, false),
            (50 << 10, 1, true),
        ] {
            let mut cluster = broker::Cluster::configured(DeploymentMode::Single, None, |config| {
                before(config);
                orders(config).retention.max_bytes = Some(16 << 20);
            })
            .await;
            let around = vec![16 << 10; filler];
            let sizes = [&around[..], &[large], &around, &[LAST]].concat();
            let links = large_links(&cluster).await;
            write_sizes(&links, sizes.iter().copied()).await;
            // With more than retention keeps, it has made a checkpoint.
            let kept = loop {
                let (kept, error) = read_sizes(&links).await;
                if let Some(error) = error {
                    // It removed what was to be read next.
                    assert!(error.starts_with("RetentionGap"), "{error}");
                    continue;
                }
                assert!(sizes.ends_with(&kept));
                if filler == 1 || kept.len() < sizes.len() {
                    break kept;
                }
            };
            links.shutdown().await.unwrap();
            let before_large = kept.iter().position(|size| *size == large).unwrap();

            let old = cluster.configs.clone();
            let mut images = stop_all(&mut cluster).await;
            let lower = |config: &mut Deployment| orders(config).max_append_bytes = 64 << 10;
            cluster.configs[0].0 = changed(&old[0].0, lower);
            match cluster.try_restore(0, images.remove(0)).await {
                Ok(()) => {
                    assert!(starts);
                    let links = large_links(&cluster).await;
                    let (read, error) = read_sizes(&links).await;
                    assert_eq!(read, kept[..before_large]);
                    let code = format!("code: {}", ozzy_proto::nack::code::READ_BOUNDS);
                    let error = error.unwrap();
                    assert!(error.contains(&code), "{error}");
                    let _ = links.shutdown().await;
                    images = stop_all(&mut cluster).await;
                }
                Err(refused) => {
                    let error = refused.0.to_string();
                    assert!(!starts && error.contains("limit exceeded"), "{error}");
                    images = vec![refused.1];
                }
            }
            cluster.configs = old;
            let started = cluster.try_restore(0, images.remove(0)).await;
            started.unwrap_or_else(|refused| panic!("{}", refused.0));
            let links = large_links(&cluster).await;
            let (read, error) = read_sizes(&links).await;
            assert_eq!(error, None);
            // Retention may have gone on.
            assert!(read.contains(&large) && kept.ends_with(&read));
            assert!(filler > 1 || read == kept);
            links.shutdown().await.unwrap();
            cluster.shutdown().await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), Box::pin(test))
        .await
        .expect("a lowered limit made no bounded progress");
}

/// Brokers that disagree on their shards and on what one packet holds still
/// repair each other.
#[tokio::test(flavor = "current_thread")]
async fn a_configuration_changes_on_one_broker_after_the_other() {
    let change: Case = ("other shards and larger appends", Serves, |config| {
        shard_ids(config, &[7]);
        orders(config).max_append_bytes = 2 << 20;
    });
    let limit = Duration::from_secs(60);
    let mut served = Served::new(DeploymentMode::Three, before).await;
    tokio::time::timeout(limit, Box::pin(served.roll(change)))
        .await
        .expect("no bounded progress");
}
