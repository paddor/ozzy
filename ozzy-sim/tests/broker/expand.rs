//! A single broker expanded into three. Its stores stay, two newcomers take
//! their history from it, and writes wait until one of them holds it.

use super::*;
use ozzy_broker::{CheckedConfig, ServingContext, StartupError};
use ozzy_config::BrokerIdentity;
use ozzy_io::simulation::Image;
use ozzy_proto::{ConsumerGroupId, ConsumerMemberId, MessageId, append::AppendDisposition};
use ozzy_runtime::replicated::{
    GroupReader, GroupReaderConfig, RecordInput, RetryPolicy, SharedTopicWriter,
    SharedTopicWriterConfig, TopicReader, TopicReaderConfig,
};

/// A single broker with two confirmed waves and a group that acknowledged a
/// record, on manual broker time with `clock`.
async fn single_with_history(
    clock: Option<&SdkClock>,
) -> (broker::Cluster, Client, ConsumerGroupId) {
    let cluster = broker::Cluster::configured(DeploymentMode::Single, clock.cloned(), |_| {}).await;
    let clock = clock.cloned().unwrap_or_default();
    let mut client = Client::open_with_clock(&cluster.configs[0].0, &cluster.runtime, clock).await;
    for wave in 0..2 {
        let pending = client.queue(wave).await;
        client.confirm(pending).await;
    }
    let links = client.group_links().await;
    let config = GroupReaderConfig::new(ConsumerMemberId::new());
    let mut reader = GroupReader::open(links.clone(), "orders", "workers", config)
        .await
        .unwrap();
    let record = reader.next().await.unwrap();
    drop(reader.acknowledge(record.token).unwrap());
    reader.close().await.unwrap();
    let group = links
        .inspect_group("orders", "workers")
        .await
        .unwrap()
        .unwrap()
        .group;
    links.shutdown().await.unwrap();
    (cluster, client, group)
}

/// Start `config`'s broker on `image` and stop it again, or fail to start.
async fn start_on(
    cluster: &broker::Cluster,
    (checked, local): (CheckedConfig, BrokerIdentity),
    image: Image,
) -> Result<(), StartupError> {
    let context = ServingContext::from(cluster.runtime.context().clone());
    let memory = broker::Memory {
        image,
        limits: broker::IMAGE_LIMITS,
        reverse: true,
    };
    let started = broker::start_image_sized(context, checked, local, &[], memory);
    let (started, _, image) = Box::pin(started).await?;
    started.shutdown().await.unwrap();
    image.await.unwrap();
    Ok(())
}

/// Every record from the start, the group, and one more confirmed wave.
async fn holds_history(client: &mut Client, group: ConsumerGroupId, wave: usize) {
    let mut reader = client.reader(false).await;
    client
        .read(&mut reader, vec![0; client.positions().len()])
        .await;
    let positions = client.positions();
    let pending = client.queue(wave).await;
    client.confirm(pending).await;
    client.read(&mut reader, positions).await;
    reader.close().await.unwrap();
    let links = client.group_links().await;
    let inspection = links.inspect_group("orders", "workers").await.unwrap();
    assert_eq!(inspection.map(|inspection| inspection.group), Some(group));
    links.shutdown().await.unwrap();
}

/// Without the source, the two newcomers serve everything it held.
async fn newcomers_hold_history(
    cluster: &mut broker::Cluster,
    client: &mut Client,
    group: ConsumerGroupId,
    wave: usize,
) {
    cluster.wait_recovered(1).await;
    cluster.wait_recovered(2).await;
    let image = cluster.stop(0).await;
    holds_history(client, group, wave).await;
    cluster.restore_clean(0, image).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_broker_expands_into_three_with_its_history() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history(None).await;
        cluster.expand().await;
        // The producer resumes its identity: its sequences continue.
        let mut client = client.expanded(&cluster.configs[0].0).await;
        holds_history(&mut client, group, 2).await;
        newcomers_hold_history(&mut cluster, &mut client, group, 3).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("expansion made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn an_interrupted_expand_fails_closed_and_the_next_one_finishes() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history(None).await;
        let configs = cluster.expansion();
        let image = cluster.stop(0).await;
        let half = cluster.expand_stores(&configs, image, Some(1)).await;
        for config in [cluster.configs[0].clone(), configs[0].clone()] {
            let started = start_on(&cluster, config, half.clone()).await;
            assert!(started.is_err(), "a half-expanded broker served");
        }
        let full = cluster.expand_stores(&configs, half, None).await;
        let again = cluster.expand_stores(&configs, full, None).await;
        cluster.start_expanded(configs, again).await;
        let mut client = client.expanded(&cluster.configs[0].0).await;
        holds_history(&mut client, group, 2).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("interrupted expansion made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn writes_wait_while_the_source_restarts_during_catch_up() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let (mut cluster, client, group) = single_with_history(Some(&clock)).await;
        let configs = cluster.expansion();
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded_cut(configs, image, true).await;
        // The newcomers start their transfers but cannot finish them.
        for index in [1, 2] {
            cluster.controls[index].hold_completions(true);
        }
        cluster.isolate(0, false);
        let checked = cluster.configs[0].0.clone();
        let writes = async move {
            let mut client = client.expanded(&checked).await;
            let pending = client.queue(2).await;
            client.confirm(pending).await;
            client
        };
        tokio::pin!(writes);
        tokio::select! {
            _ = &mut writes => panic!("a write confirmed before a newcomer held the history"),
            () = clock.until(clock.now() + Duration::from_secs(2)) => {}
        }
        cluster.crash_serve(0, true).await;
        for index in [1, 2] {
            cluster.controls[index].hold_completions(false);
        }
        let mut client = writes.await;
        holds_history(&mut client, group, 3).await;
        newcomers_hold_history(&mut cluster, &mut client, group, 4).await;
        client.close().await;
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("source restart during catch-up made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn newcomers_that_restart_during_catch_up_resume_it() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history(None).await;
        let configs = cluster.expansion();
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded_cut(configs, image, true).await;
        // One newcomer cannot finish its transfer; the other catches up.
        cluster.controls[1].hold_completions(true);
        cluster.isolate(0, false);
        let mut client = client.expanded(&cluster.configs[0].0).await;
        // The held one loses power mid-transfer, then both lose it at once.
        cluster.restart_newcomer(1, true).await;
        cluster.restart_newcomers(true).await;
        holds_history(&mut client, group, 2).await;
        newcomers_hold_history(&mut cluster, &mut client, group, 3).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("newcomer restarts made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn newcomers_without_the_source_elect_nobody() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let (mut cluster, client, group) = single_with_history(Some(&clock)).await;
        let configs = cluster.expansion();
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded_cut(configs, image, true).await;
        // Many election and recovery rounds of broker time.
        clock.until(clock.now() + Duration::from_secs(10)).await;
        for index in [1, 2] {
            let image = cluster.controls[index].image().await;
            for partition in &cluster.configs[index].0.plan.partitions {
                let configuration = image
                    .bytes(&partition.directory.join("CONFIGURATION"), false)
                    .unwrap();
                assert!(
                    ozzy_journal_segment::is_recovery_marker(configuration),
                    "a newcomer voted without the source"
                );
            }
        }
        cluster.isolate(0, false);
        let mut client = client.expanded(&cluster.configs[0].0).await;
        holds_history(&mut client, group, 2).await;
        newcomers_hold_history(&mut cluster, &mut client, group, 3).await;
        client.close().await;
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("healed expansion made no bounded progress");
}

/// A writer on partition-addressed sends of `client`'s links.
async fn partition_writer(client: &Client) -> SharedTopicWriter {
    let config = SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS);
    SharedTopicWriter::open(&client.links, "orders", config, RetryPolicy::default())
        .await
        .unwrap()
}

/// Send `records` to partition 0 and return their dispositions.
async fn send(writer: &mut SharedTopicWriter, records: Vec<RecordInput>) -> Vec<AppendDisposition> {
    let mut pending = Vec::new();
    for record in records {
        pending.push(writer.send_to_partition(record, 0).await.unwrap());
    }
    let mut dispositions = Vec::new();
    for pending in pending {
        dispositions.push(pending.confirmed().await.unwrap().record.disposition);
    }
    dispositions
}

fn record(id: u8, due: Option<u64>) -> RecordInput {
    let record = RecordInput::copy_from_slice(MessageId::from_bytes([id; 16]), &[id; 8]);
    match due {
        Some(due) => record.with_due_millis(due),
        None => record,
    }
}

/// Broker time on `clock`, in Unix milliseconds: a manual clock starts the
/// brokers at one million.
fn broker_millis(clock: &SdkClock) -> u64 {
    1_000_000 + u64::try_from(clock.now().as_millis()).unwrap()
}

/// A single broker whose topic has the policy `configure` sets, on manual
/// broker time with `clock`.
async fn single_with(
    clock: Option<&SdkClock>,
    configure: impl FnOnce(&mut ozzy_config::Topic),
) -> broker::Cluster {
    broker::Cluster::configured(DeploymentMode::Single, clock.cloned(), |config| {
        configure(config.topics.get_mut("orders").unwrap());
    })
    .await
}

/// Partition 0's records from its start: ID byte and offset, `count` of them.
async fn partition_records(client: &Client, count: usize) -> Vec<(u8, u64)> {
    let config = TopicReaderConfig {
        partitions: Some(vec![0]),
        ..TopicReaderConfig::default()
    };
    let mut reader = TopicReader::open(client.links.clone(), "orders", config)
        .await
        .unwrap();
    let mut records = Vec::new();
    while records.len() < count {
        let record = reader.next().await.unwrap();
        records.push((record.message_id.as_bytes()[0], record.offset.get()));
    }
    reader.close().await.unwrap();
    records
}

/// The deduplication state survives an expansion: a repeat of a message ID
/// the single broker stored is a duplicate on the three.
#[tokio::test(flavor = "current_thread")]
async fn deduplication_survives_an_expansion() {
    use AppendDisposition::{Duplicate, Stored};
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = single_with(None, |topic| {
            topic.deduplication = Some(ozzy_config::TopicDeduplication {
                window_millis: 300_000,
                max_entries: 1024,
                max_bytes: 4 * 1024 * 1024,
            });
        })
        .await;
        let client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
        let mut writer = partition_writer(&client).await;
        let sent = send(&mut writer, vec![record(1, None), record(2, None)]).await;
        assert_eq!(sent, [Stored, Stored]);
        assert_eq!(send(&mut writer, vec![record(1, None)]).await, [Duplicate]);
        writer.close().await.unwrap();
        client.close().await;

        cluster.expand().await;
        let client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
        let mut writer = partition_writer(&client).await;
        let repeats = send(&mut writer, vec![record(1, None), record(2, None)]).await;
        assert_eq!(repeats, [Duplicate, Duplicate]);
        assert_eq!(send(&mut writer, vec![record(3, None)]).await, [Stored]);
        assert_eq!(
            partition_records(&client, 3).await,
            [(1, 0), (2, 1), (3, 2)]
        );
        writer.close().await.unwrap();
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("deduplication made no bounded progress");
}

/// A record the single broker holds for later release survives an
/// expansion and releases on the three brokers at its due time.
#[tokio::test(flavor = "current_thread")]
async fn held_records_survive_an_expansion() {
    use AppendDisposition::{Scheduled, Stored};
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let mut cluster = single_with(Some(&clock), |topic| {
            topic.delay = Some(ozzy_config::TopicDelay {
                max_secs: 60,
                max_entries: 1000,
            });
        })
        .await;
        let open = async |cluster: &broker::Cluster| {
            let runtime = &cluster.runtime;
            Client::open_with_clock(&cluster.configs[0].0, runtime, clock.clone()).await
        };
        let client = open(&cluster).await;
        let mut writer = partition_writer(&client).await;
        let due = broker_millis(&clock) + 6_000;
        let sent = send(&mut writer, vec![record(1, None), record(2, Some(due))]).await;
        assert_eq!(sent, [Stored, Scheduled]);
        writer.close().await.unwrap();
        client.close().await;

        cluster.expand().await;
        let client = open(&cluster).await;
        assert_eq!(partition_records(&client, 2).await, [(1, 0), (2, 1)]);
        assert!(broker_millis(&clock) >= due, "a held record released early");
        client.close().await;
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("held records made no bounded progress");
}

/// `serve` never converts: single-broker stores refuse the three-broker
/// configuration, and expanded stores refuse the single one.
#[tokio::test(flavor = "current_thread")]
async fn serve_refuses_a_mode_change_that_expand_did_not_make() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history(None).await;
        let configs = cluster.expansion();
        let image = cluster.stop(0).await;
        let refused = start_on(&cluster, configs[0].clone(), image.clone()).await;
        assert!(refused.is_err(), "single stores served three brokers");
        let image = cluster.expand_stores(&configs, image, None).await;
        let refused = start_on(&cluster, cluster.configs[0].clone(), image.clone()).await;
        assert!(refused.is_err(), "expanded stores served a single broker");
        cluster.start_expanded(configs, image).await;
        let mut client = client.expanded(&cluster.configs[0].0).await;
        holds_history(&mut client, group, 2).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("refused starts made no bounded progress");
}

/// Every broker stops right after the newcomers published their recovery,
/// before the election that follows it. At their restart the newcomers
/// ask for the next view again instead of following the source in its
/// expansion view, where nothing commits: the group elects and serves.
#[tokio::test(flavor = "current_thread")]
async fn a_complete_restart_after_the_recovery_elects_the_next_view() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history(None).await;
        cluster.expand().await;
        cluster.wait_recovered(1).await;
        cluster.wait_recovered(2).await;
        let mut images = Vec::new();
        for index in [2, 1, 0] {
            images.push(cluster.stop(index).await);
        }
        for (index, image) in images.into_iter().rev().enumerate() {
            cluster.restore_clean(index, image).await;
        }
        for broker in &cluster.brokers {
            broker.ready().await.unwrap();
        }
        let mut client = client.expanded(&cluster.configs[0].0).await;
        holds_history(&mut client, group, 2).await;
        newcomers_hold_history(&mut cluster, &mut client, group, 3).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("a restarted expansion made no bounded progress");
}
