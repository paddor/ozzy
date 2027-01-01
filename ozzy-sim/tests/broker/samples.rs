//! What a release leaves on its devices, a later one opens: it finds every
//! record, group, topic, and principal, and goes on. See `samples/README.md`.

use super::principals::{give, key, links, listed, member, tool};
use super::runtime_topics::{class, read, settled, sorted, spec, status, write};
use super::*;
use bytes::Bytes;
use ozzy_broker::LogState;
use ozzy_proto::{ConsumerMemberId, MessageId, append::AppendDisposition};
use ozzy_runtime::replicated::{
    BrokerLinks, GroupReader, GroupReaderConfig, ReaderStart, RecordInput, RetryPolicy,
    SharedTopicWriter, SharedTopicWriterConfig, TopicReader, TopicReaderConfig, TopicReaderError,
    TopicRecord,
};
use std::collections::BTreeSet;

mod messages;

/// The last release without a sample. Nothing needs to open its stores.
const LAST_WITHOUT: &str = "0.16.2";
/// Names the release whose samples the tests write.
const WRITE: &str = "OZZY_WRITE_SAMPLE";

/// Key 5 may read and write every topic.
const KEY: u8 = 5;
const TOPICS: [&str; 3] = ["orders", "later", "kept"];
/// Records of 100 bytes, in turn to partitions 1 to 3 of `orders`.
const SMALL: std::ops::Range<u64> = 0..40;
/// Records of 1,000 bytes in partition 0. However they are batched, they fill
/// three segments of 1 MiB, and the leader retires two. A copy may end its first
/// one a few records later than the leader does, so it could not retire that one
/// if the leader retired no more.
const LARGE: std::ops::Range<u64> = 40..3340;
/// A record in partition 0 of `orders` that no sample has.
const NEW: u64 = 3340;
/// A record of `later` that was due when it came.
const RELEASED: u64 = 3341;
/// A record of `later` that a sample still holds.
const HELD: u64 = 3342;

/// Broker time at manual clock zero, and when `HELD` is due, in Unix
/// milliseconds. A sample is opened ten seconds before.
const EPOCH_MILLIS: u64 = 1_000_000;
const DUE_MILLIS: u64 = EPOCH_MILLIS + 600_000;
const OPENED: Duration = Duration::from_secs(590);

fn samples() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("samples")
}

/// IDs in no order, as an application may pick them.
fn id(number: u64) -> MessageId {
    let word = (number + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let id = u128::from(word) << 64 | u128::from(word.rotate_left(23));
    MessageId::from_bytes(id.to_be_bytes())
}

fn body(number: u64) -> Bytes {
    let length = if LARGE.contains(&number) { 1000 } else { 100 };
    let text = format!("record {number}, ").into_bytes();
    text.into_iter().cycle().take(length).collect()
}

fn record(number: u64) -> RecordInput {
    RecordInput::single(id(number), body(number))
}

fn configure(config: &mut ozzy_config::Deployment) {
    config.runtime_topics = Some(class());
    let admin = ozzy_config::Admin { keys: vec![key(9)] };
    config.admins.insert("ops".into(), admin);
    for (byte, (name, broker)) in (1..).zip(&mut config.brokers) {
        broker.public_key = Some(key(byte));
        broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
    }
    let orders = config.topics.get_mut("orders").unwrap();
    orders.retention = ozzy_config::TopicRetention {
        max_age_secs: None,
        max_bytes: Some(2 * orders.segment_bytes),
    };
    orders.deduplication = Some(ozzy_config::TopicDeduplication {
        window_millis: 3_600_000,
        max_entries: 4096,
        max_bytes: 16 * 1024 * 1024,
    });
    let later = ozzy_config::Topic {
        partitions: 1,
        max_append_bytes: orders.max_append_bytes,
        segment_bytes: orders.segment_bytes,
        delay: Some(ozzy_config::TopicDelay {
            max_secs: 3600,
            max_entries: 16,
        }),
        ..ozzy_config::Topic::default()
    };
    config.topics.insert("later".into(), later);
}

async fn writer(links: &BrokerLinks, topic: &str, compress_payloads: bool) -> SharedTopicWriter {
    let config = SharedTopicWriterConfig {
        compress_payloads,
        ..SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS)
    };
    SharedTopicWriter::open(links, topic, config, RetryPolicy::default())
        .await
        .unwrap()
}

/// Send `record` to partition 0 and wait until it is confirmed.
async fn store(writer: &mut SharedTopicWriter, record: RecordInput) -> AppendDisposition {
    let pending = writer.send_to_partition(record, 0).await.unwrap();
    pending.confirmed().await.unwrap().record.disposition
}

/// The next `count` records of `kept` for the group "workers", acknowledged.
async fn work(cluster: &broker::Cluster, count: usize) -> Vec<Vec<u8>> {
    let links = member(cluster, KEY).await;
    let mut config = GroupReaderConfig::new(ConsumerMemberId::new());
    config.heartbeat = Duration::from_millis(10);
    let mut reader = GroupReader::open(links.clone(), "kept", "workers", config)
        .await
        .unwrap();
    let mut payloads = Vec::new();
    for _ in 0..count {
        let record = reader.next().await.unwrap();
        payloads.push(record.record.payload.to_vec().concat());
        drop(reader.acknowledge(record.token).unwrap());
    }
    reader.close().await.unwrap();
    links.shutdown().await.unwrap();
    sorted(payloads)
}

/// A reader of `partition` of `topic`, or of all of them.
async fn reader(
    links: &BrokerLinks,
    topic: &str,
    start: ReaderStart,
    partition: Option<u32>,
) -> TopicReader {
    let config = TopicReaderConfig {
        start,
        partitions: partition.map(|partition| vec![partition]),
        ..TopicReaderConfig::default()
    };
    TopicReader::open(links.clone(), topic, config)
        .await
        .unwrap()
}

fn check(record: &TopicRecord, number: u64) {
    assert_eq!(record.message_id, id(number), "record {number}");
    assert!(record.payload.to_vec().concat() == body(number), "{number}");
}

/// Write everything a sample holds.
async fn fill(cluster: &mut broker::Cluster) {
    for broker in &cluster.brokers {
        broker.ready().await.unwrap();
    }
    give(cluster, tool(KEY, &TOPICS, &TOPICS)).await;
    let (kept, dropped) = (spec(1, "kept"), spec(2, "dropped"));
    for topic in [&kept, &dropped] {
        assert_eq!(cluster.brokers[0].create_topic(topic).await, Ok(()));
    }
    assert_eq!(cluster.brokers[0].delete_topic(dropped.id).await, Ok(()));
    settled(&cluster.brokers, &[status(&kept, LogState::Ready)]).await;

    let client = links(cluster, KEY).await;
    let mut compressed = writer(&client, "orders", true).await;
    let mut plain = writer(&client, "orders", false).await;
    let mut pending = Vec::new();
    for number in SMALL {
        let partition = u32::try_from(number % 3).unwrap() + 1;
        let sent = compressed.send_to_partition(record(number), partition);
        pending.push(sent.await.unwrap());
    }
    for number in LARGE {
        let sent = plain.send_to_partition(record(number), 0);
        pending.push(sent.await.unwrap());
    }
    for record in pending {
        record.confirmed().await.unwrap();
    }
    retired(cluster).await;
    let mut later = writer(&client, "later", true).await;
    for (number, due) in [(RELEASED, EPOCH_MILLIS), (HELD, DUE_MILLIS)] {
        let stored = store(&mut later, record(number).with_due_millis(due)).await;
        assert_eq!(stored, AppendDisposition::Scheduled);
    }
    for writer in [compressed, plain, later] {
        writer.close().await.unwrap();
    }
    let first = write(&client, "kept", 0, 24).await;
    client.shutdown().await.unwrap();
    assert_eq!(work(cluster, 24).await, sorted(first));

    // One broker starts again, so another leads, and logs go on after a start.
    let image = cluster.stop(0).await;
    cluster.restore_clean(0, image).await;
    cluster.brokers[0].ready().await.unwrap();
    let client = links(cluster, KEY).await;
    write(&client, "kept", 1, 12).await;
    client.shutdown().await.unwrap();
}

/// Wait until every broker keeps a checkpoint in place of the first segment of
/// partition 0, and the index of the second.
async fn retired(cluster: &broker::Cluster) {
    for (control, (checked, _)) in cluster.controls.iter().zip(&cluster.configs) {
        let mut partitions = checked.plan.partitions.iter();
        let found = partitions.find(|copy| copy.topic == "orders" && copy.partition == 0);
        let store = &found.unwrap().directory;
        loop {
            let image = control.image().await;
            let holds = |name| {
                let mut tree = image.tree(false).unwrap().into_iter();
                let below = store.join(name);
                tree.any(|(path, file)| {
                    path.starts_with(&below) && file.is_some_and(|bytes| !bytes.is_empty())
                })
            };
            if !holds("segments/1.log") && holds("checkpoints") && holds("indexes") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// Find everything `fill` wrote, and go on.
async fn verify(cluster: &broker::Cluster, clock: &SdkClock) {
    for broker in &cluster.brokers {
        broker.ready().await.unwrap();
    }
    let kept = status(&spec(1, "kept"), LogState::Ready);
    settled(&cluster.brokers, &[kept]).await;
    let rows = listed(cluster, 0).await;
    let names: Vec<_> = rows.iter().map(|row| &row.principal.name).collect();
    assert_eq!(names, ["tool-5"]);
    let client = links(cluster, KEY).await;
    records(&client).await;

    // The group has all but the last twelve.
    let second = (0..12).map(|index| format!("kept-1-{index}").into_bytes());
    assert_eq!(work(cluster, 12).await, sorted(second.collect()));
    write(&client, "kept", 2, 12).await;
    assert_eq!(read(&client, "kept", 48).await.len(), 48);

    // The first of these retired: only the checkpoint knows it.
    let mut writer = writer(&client, "orders", true).await;
    for number in [LARGE.start, LARGE.end - 1] {
        let again = store(&mut writer, record(number)).await;
        assert_eq!(again, AppendDisposition::Duplicate, "record {number}");
    }
    let new = store(&mut writer, record(NEW)).await;
    assert_eq!(new, AppendDisposition::Stored);
    writer.close().await.unwrap();
    // Only the new record came since the sample was opened.
    let since = ReaderStart::Timestamp(EPOCH_MILLIS + millis(OPENED));
    let mut newest = reader(&client, "orders", since, Some(0)).await;
    check(&newest.next().await.unwrap(), NEW);
    newest.close().await.unwrap();

    let mut later = reader(&client, "later", ReaderStart::Earliest, None).await;
    check(&later.next().await.unwrap(), RELEASED);
    assert!(EPOCH_MILLIS + millis(clock.now()) < DUE_MILLIS);
    check(&later.next().await.unwrap(), HELD);
    assert!(EPOCH_MILLIS + millis(clock.now()) >= DUE_MILLIS);
    later.close().await.unwrap();
    client.shutdown().await.unwrap();
}

fn millis(duration: Duration) -> u64 {
    duration.as_millis().try_into().unwrap()
}

/// Read what `orders` holds from its start, and from a record in its middle.
async fn records(client: &BrokerLinks) {
    let mut all = reader(client, "orders", ReaderStart::Earliest, None).await;
    let mut small: BTreeSet<_> = SMALL.collect();
    let mut large = Vec::new();
    while !small.is_empty() || large.last() != Some(&(LARGE.end - 1)) {
        let record = all.next().await.unwrap();
        let offset = record.offset.get();
        if record.partition == 0 {
            large.push(LARGE.start + offset);
            check(&record, LARGE.start + offset);
        } else {
            let number = 3 * offset + u64::from(record.partition - 1);
            assert!(small.remove(&number), "record {number} came twice");
            check(&record, number);
        }
    }
    all.close().await.unwrap();
    assert!(large[0] > LARGE.start, "nothing retired");
    assert!((large[0]..LARGE.end).eq(large.iter().copied()), "{large:?}");
    // Another segment may retire meanwhile.
    let mut first = large[0];
    loop {
        let number = first + 100;
        let start = ReaderStart::record_id(0, id(number));
        let mut middle = reader(client, "orders", start, Some(0)).await;
        let found = middle.next().await;
        if let Err(TopicReaderError::RecordNotFound { earliest, .. }) = found
            && LARGE.start + earliest.get() > first
        {
            first = LARGE.start + earliest.get();
            continue;
        }
        check(&found.unwrap(), number);
        check(&middle.next().await.unwrap(), number + 1);
        return middle.close().await.unwrap();
    }
}

/// Open the sample `file` holds, and find everything in it.
async fn opens(file: &[u8]) {
    let clock = SdkClock::manual();
    clock.advance(OPENED).unwrap();
    let sample = broker::Sample::decode(file);
    let test = Box::pin(progress(&clock, async {
        let manual = Some(clock.clone());
        let cluster = broker::Cluster::from_sample(&sample, manual, configure).await;
        verify(&cluster, &clock).await;
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a sample made no bounded progress");
}

/// This version opens what it leaves itself, so the sample of its release will
/// open. With `OZZY_WRITE_SAMPLE` it keeps that sample.
async fn opens_its_own(mode: DeploymentMode, name: &str) {
    let clock = SdkClock::manual();
    let filled = Box::pin(progress(&clock, async {
        let manual = Some(clock.clone());
        let mut cluster = broker::Cluster::configured(mode, manual, configure).await;
        fill(&mut cluster).await;
        cluster.into_sample().await
    }));
    let sample = tokio::time::timeout(Duration::from_secs(60), filled)
        .await
        .expect("a sample was not written in time");
    let file = sample.encode();
    assert!(broker::Sample::decode(&file) == sample, "another sample");
    opens(&file).await;
    if let Ok(release) = std::env::var(WRITE) {
        let release = samples().join(release);
        std::fs::create_dir_all(&release).unwrap();
        std::fs::write(release.join(name), file).unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn one_broker_opens_the_sample_it_leaves() {
    opens_its_own(DeploymentMode::Single, "single.gz").await;
}

#[tokio::test(flavor = "current_thread")]
async fn three_brokers_open_the_sample_they_leave() {
    opens_its_own(DeploymentMode::Three, "three.gz").await;
}

#[tokio::test(flavor = "current_thread")]
async fn samples_of_earlier_releases_open() {
    for release in std::fs::read_dir(samples()).unwrap() {
        let release = release.unwrap().path();
        if release.is_dir() {
            for name in ["single.gz", "three.gz"] {
                let path = release.join(name);
                eprintln!("{}", path.display());
                opens(&std::fs::read(path).unwrap()).await;
            }
        }
    }
}

#[test]
fn this_release_has_a_sample() {
    let version = env!("CARGO_PKG_VERSION");
    let kept = std::env::var_os(WRITE).is_some() || samples().join(version).is_dir();
    assert!(
        kept || version == LAST_WITHOUT,
        "no sample of {version}. Write one with\n\
         {WRITE}={version} cargo nextest run -p ozzy-sim --features broker -E 'test(samples::)'\n\
         and commit it. See ozzy-sim/samples/README.md."
    );
}
