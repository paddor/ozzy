//! `expand` on real files: a stopped single broker becomes the first of
//! three, the other two provision as newcomers, and every record stays.

use super::provision::{built, local_identity, provisioned};
use super::*;
use ozzy_broker::log::LogRecord;
use ozzy_broker::{RecoveryIntent, RecoverySelection, StartupError, expand, provision_replacement};
use ozzy_config::{DeploymentIdentity, ValidatedDeployment};
use ozzy_proto::Offset;

const TOPIC: &str = "meta";

fn record(id: u8) -> LogRecord {
    LogRecord {
        id: MessageId::from_bytes([id; 16]),
        parts: [bytes::Bytes::from_static(b"body")].into_iter().collect(),
    }
}

/// The three-broker deployment that grows from `built(root, Single, 9)`.
fn three(root: &Path) -> ValidatedDeployment {
    let mut config = built(root, DeploymentMode::Three, 9).deployment().clone();
    config.cluster.expanded_from = Some("broker-0".to_owned());
    config.validate().unwrap()
}

/// Where broker `index` below `root` keeps its joining marker.
fn marker(root: &Path, index: usize) -> std::path::PathBuf {
    root.join(format!("broker-{index}/data/OZZY_JOINING"))
}

/// The copy of the topic that leads, once one does, with its view and end.
async fn leader(brokers: &[&Broker]) -> (Log, u64, u64) {
    let leading = || {
        let logs = brokers.iter().filter_map(|broker| broker.log(TOPIC, 0));
        logs.map(|log| (*log.status().borrow(), log))
            .find(|(status, _)| status.role == LogRole::Leader)
    };
    let mut found = None;
    eventually("the topic gets a leader", || {
        found = leading();
        found.is_some()
    })
    .await;
    let (status, log) = found.unwrap();
    (log, status.view, status.committed_end.get())
}

/// What each broker shows of the topic, and why it stopped if it did: the
/// evidence of a wait that failed.
async fn report(brokers: &[Broker]) -> String {
    let mut report = Vec::new();
    for (index, broker) in brokers.iter().enumerate() {
        let status = broker.log(TOPIC, 0).map(|log| *log.status().borrow());
        let stopped = tokio::time::timeout(Duration::from_secs(1), broker.closed());
        let stopped = stopped.await.ok();
        report.push(format!("broker-{index}: {status:?}, stopped: {stopped:?}"));
    }
    report.join("\n")
}

/// Append record `id` at the leader's end once a leader takes it: the
/// source in its expansion view takes none. Returns the new end.
async fn append(brokers: &[&Broker], id: u8) -> u64 {
    let appended = async {
        loop {
            let (log, view, end) = leader(brokers).await;
            if let Ok(pending) = log.append(view, Offset::new(end), vec![record(id)])
                && let Ok(appended) = pending.await
            {
                return appended.end.get();
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), appended)
        .await
        .expect("no leader took the append")
}

/// The leader of `brokers` holds every record up to `end`.
async fn holds(brokers: &[&Broker], end: u64) {
    let (log, _, committed) = leader(brokers).await;
    assert!(
        committed >= end,
        "the group lost records: {committed} {end}"
    );
    let read = log
        .read(Offset::new(0), Offset::new(end), 16, 4096)
        .unwrap();
    assert_eq!(read.await.unwrap().records.len() as u64, end);
}

/// A single broker with two records below `root`, expanded into three:
/// the source and both newcomers serve, and both newcomers vote. Returns
/// the deployment, the brokers in order, and the end of the topic.
async fn expanded(root: &Path, runtime: &WriterRuntime) -> (ValidatedDeployment, Vec<Broker>, u64) {
    let single = built(root, DeploymentMode::Single, 9);
    let (checked, local) = provisioned(&single, root, 0).await.unwrap();
    let identity = root.join("shared.identity");
    std::fs::write(&identity, checked.identity.encode().unwrap()).unwrap();
    let broker = start_broker(runtime, checked, local).await;
    let (log, view, end) = leader(&[&broker]).await;
    let appended = log.append(view, Offset::new(end), vec![record(1), record(2)]);
    let end = appended.unwrap().await.unwrap().end.get();
    broker.shutdown().await.unwrap();

    // The source keeps its stores, converted.
    let deployment = three(root);
    let source = local_identity(root, 0);
    let host = host();
    let stores = expand(deployment.clone(), "broker-0", &identity, &source, &host);
    assert_eq!(stores.await.unwrap(), 1);
    let published = DeploymentIdentity::decode(&std::fs::read_to_string(&identity).unwrap());
    assert_eq!(published.unwrap(), deployment.derive_identity().unwrap());
    // A finished expansion only checks.
    let again = expand(deployment.clone(), "broker-0", &identity, &source, &host);
    assert_eq!(again.await.unwrap(), 1);

    // The other two provision as newcomers: nonvoting copies.
    let mut brokers = Vec::new();
    for index in 0..3 {
        let (checked, local) = provisioned(&deployment, root, index).await.unwrap();
        if index > 0 {
            let store = root.join(format!("broker-{index}/data/topics/{TOPIC}/partitions/0"));
            let configuration = std::fs::read(store.join("CONFIGURATION")).unwrap();
            assert!(
                ozzy_journal_segment::is_recovery_marker(&configuration),
                "a newcomer formats a nonvoting copy"
            );
            assert!(marker(root, index).exists());
        }
        brokers.push(start_broker(runtime, checked, local).await);
    }
    let all: Vec<&Broker> = brokers.iter().collect();
    holds(&all, end).await;
    let end = append(&all, 3).await;
    let voting = || {
        brokers[1..]
            .iter()
            .all(|broker| votes(broker.log(TOPIC, 0)))
    };
    let voted = tokio::time::timeout(Duration::from_secs(30), poll_until(voting));
    let voted = voted.await.is_ok();
    assert!(voted, "both newcomers vote:\n{}", report(&brokers).await);
    (deployment, brokers, end)
}

#[tokio::test(flavor = "current_thread")]
async fn expand_turns_a_stopped_single_broker_into_the_first_of_three() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let runtime = WriterRuntime::new().unwrap();
    let (deployment, mut brokers, end) = expanded(root, &runtime).await;

    // Both newcomers hold everything: without the source they elect a leader.
    brokers.remove(0).shutdown().await.unwrap();
    holds(&brokers.iter().collect::<Vec<_>>(), end).await;
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }

    // A newcomer's next start finds every copy recovered and drops its marker.
    assert!(marker(root, 1).exists());
    let (checked, local) = provisioned(&deployment, root, 1).await.unwrap();
    let broker = start_broker(&runtime, checked.clone(), local.clone()).await;
    broker.shutdown().await.unwrap();
    assert!(
        !marker(root, 1).exists(),
        "a recovered newcomer kept its marker"
    );

    // `format` puts no marker back: not on stores that exist, nor on a
    // broker that served.
    let refused = format_partition_journals(&checked, &local).await;
    assert!(refused.is_err());
    let store = root.join(format!("broker-1/data/topics/{TOPIC}/partitions/0"));
    std::fs::remove_dir_all(store).unwrap();
    let refused = format_partition_journals(&checked, &local).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("served"), "{error}");
    assert!(
        !marker(root, 1).exists(),
        "a refused format marked a newcomer"
    );

    // `expand` after the group served checks the identities only.
    let identity = root.join("shared.identity");
    let source = local_identity(root, 0);
    let again = expand(deployment, "broker-0", &identity, &source, &host()).await;
    assert_eq!(again.unwrap(), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn a_newcomer_copy_that_finished_recovery_never_takes_the_sources_word_again() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let runtime = WriterRuntime::new().unwrap();
    let (deployment, mut brokers, end) = expanded(root, &runtime).await;

    // Broker 2's recovered copy is gone, and the operator replaces it. It
    // may have voted, so the marker drops its group at once.
    brokers.pop().unwrap().shutdown().await.unwrap();
    assert!(marker(root, 2).exists());
    let store = root.join(format!("broker-2/data/topics/{TOPIC}/partitions/0"));
    std::fs::remove_dir_all(store).unwrap();
    let (checked, local) = provisioned(&deployment, root, 2).await.unwrap();
    let selections = [RecoverySelection {
        topic: TOPIC.to_owned(),
        partition: 0,
        intent: RecoveryIntent::Replace,
    }];
    let context = runtime.context().clone();
    let started =
        Broker::start_recovering_trusted_with_context(checked, local, &selections, context);
    let replaced = started.await.unwrap();
    assert!(!marker(root, 2).exists(), "a replaced copy kept the marker");

    // It recovers from both others, and holds everything with the source.
    eventually("the replaced copy votes", || votes(replaced.log(TOPIC, 0))).await;
    brokers.pop().unwrap().shutdown().await.unwrap();
    holds(&[&brokers[0], &replaced], end).await;
    replaced.shutdown().await.unwrap();
    brokers.pop().unwrap().shutdown().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn the_source_and_a_newcomer_that_lose_their_stores_come_back_as_replacements() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let runtime = WriterRuntime::new().unwrap();
    let (deployment, mut brokers, end) = expanded(root, &runtime).await;

    // One after the other: a newcomer, then the source.
    for index in [1, 0] {
        brokers.remove(index).shutdown().await.unwrap();
        std::fs::remove_dir_all(root.join(format!("broker-{index}"))).unwrap();
        let name = format!("broker-{index}");
        let identity = local_identity(root, index);
        let host = host();
        let provisioned = provision_replacement(deployment.clone(), &name, &identity, &host);
        let (checked, local) = provisioned.await.unwrap();
        assert!(!marker(root, index).exists(), "a replacement joined");
        let replacement = start_broker(&runtime, checked, local).await;
        eventually("the replacement votes", || votes(replacement.log(TOPIC, 0))).await;
        replacement.end_replacement().unwrap();
        brokers.insert(index, replacement);
    }

    // The two replacements hold everything alone.
    brokers.pop().unwrap().shutdown().await.unwrap();
    holds(&brokers.iter().collect::<Vec<_>>(), end).await;
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
}

/// `deployment` with room for topics created at run time.
fn with_topics(deployment: &ValidatedDeployment) -> ValidatedDeployment {
    let mut config = deployment.deployment().clone();
    config.runtime_topics = Some(ozzy_config::TopicClass {
        max_topics: 2,
        max_partitions: 2,
        segment_bytes: 4 * 1024 * 1024,
        max_append_bytes: 64 * 1024,
        deduplication: None,
    });
    config.validate().unwrap()
}

fn created(id: u8) -> ozzy_broker::TopicSpec {
    ozzy_broker::TopicSpec {
        id: ozzy_proto::TopicId::from_bytes([id; 16]),
        name: format!("made-{id}"),
        partitions: 1,
        partitioner_seed: 0,
        segment_bytes: None,
        retention: ozzy_config::TopicRetention::default(),
        deduplication: None,
        delay: None,
        producer_idle_secs: None,
    }
}

/// The replication group of the catalog topic.
fn catalog_group() -> uuid::Uuid {
    let topic = ozzy_config::catalog_topic_id(uuid::Uuid::from_u128(9));
    ozzy_config::runtime_partition_ids(topic, 0).0
}

/// Where broker `index` below `root` keeps its copy of the catalog topic.
fn catalog(root: &Path, index: usize) -> std::path::PathBuf {
    let label = ozzy_config::log_label(catalog_group());
    root.join(format!("broker-{index}/data/logs/{label}"))
}

fn catalog_record(root: &Path, index: usize) -> ozzy_config::LogRecord {
    let path = catalog(root, index).with_extension("record");
    ozzy_config::LogRecord::decode(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// Wait until every one of `brokers` applied `entries` catalog entries.
async fn applied(brokers: &[Broker], entries: u64) {
    let all = || (brokers.iter()).all(|broker| broker.catalog_applied() == entries);
    let closed = brokers.iter().map(|broker| Box::pin(broker.closed()));
    tokio::select! {
        () = eventually("the catalog is applied", all) => {}
        (result, broker, _) = futures::future::select_all(closed) => {
            panic!("broker {broker} stopped: {result:?}")
        }
    }
}

#[tokio::test(flavor = "current_thread")]
async fn expand_carries_the_catalog_and_created_topics_over() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let runtime = WriterRuntime::new().unwrap();
    let single = with_topics(&built(root, DeploymentMode::Single, 9));
    let deployment = with_topics(&three(root));
    let (checked, local) = provisioned(&single, root, 0).await.unwrap();
    let identity = root.join("shared.identity");
    let alone = checked.identity.encode().unwrap();
    std::fs::write(&identity, &alone).unwrap();
    let source = local_identity(root, 0);
    let host = host();
    let expand = || expand(deployment.clone(), "broker-0", &identity, &source, &host);

    let broker = start_broker(&runtime, checked.clone(), local.clone()).await;
    broker.create_topic(&created(1)).await.unwrap();
    broker.create_topic(&created(4)).await.unwrap();
    broker.shutdown().await.unwrap();

    // The three brokers must have room for the topics.
    let mut config = deployment.deployment().clone();
    config.runtime_topics.as_mut().unwrap().max_topics = 1;
    let tight = config.validate().unwrap();
    let refused = ozzy_broker::expand(tight, "broker-0", &identity, &source, &host);
    let refused = refused.await.unwrap_err().to_string();
    assert!(refused.contains("no room for the 2 topics"), "{refused}");
    assert_eq!(std::fs::read_to_string(&identity).unwrap(), alone);
    let broker = start_broker(&runtime, checked, local).await;
    broker.delete_topic(created(4).id).await.unwrap();
    broker.shutdown().await.unwrap();

    // Stopped after each step, the next call finishes the expansion.
    let record = catalog(root, 0).with_extension("record");
    let before = std::fs::read(&record).unwrap();
    assert_eq!(expand().await.unwrap(), 1);
    let expanded = catalog_record(root, 0);
    assert_eq!(expanded.members.len(), 3);
    for step in 0..2 {
        std::fs::write(&identity, &alone).unwrap();
        if step == 0 {
            std::fs::write(&record, &before).unwrap();
        }
        assert_eq!(expand().await.unwrap(), 1);
        assert_eq!(catalog_record(root, 0), expanded);
    }

    let mut brokers = Vec::new();
    for index in 0..3 {
        let (checked, local) = provisioned(&deployment, root, index).await.unwrap();
        brokers.push(start_broker(&runtime, checked, local).await);
    }
    applied(&brokers, 3).await;
    brokers[2].create_topic(&created(2)).await.unwrap();
    applied(&brokers, 4).await;
    let names = |broker: &Broker| Vec::from_iter(broker.topics().into_iter().map(|one| one.name));
    let listed = || {
        brokers
            .iter()
            .all(|broker| names(broker) == ["made-1", "made-2"])
    };
    eventually("every broker holds both topics", listed).await;

    // A newcomer's copy that finished is a voter's from its next start on.
    // When that is lost, it takes the log of both others, so they must hold it.
    let group = ozzy_proto::GroupId::from_bytes(catalog_group().into_bytes());
    let vote = |brokers: &[Broker]| {
        let mut copies = brokers.iter().map(|broker| broker.runtime_log(group));
        copies.all(votes)
    };
    eventually("every copy of the catalog votes", || vote(&brokers)).await;
    for lost in [false, true] {
        assert_eq!(catalog_record(root, 1).expansion.unwrap().newcomer, !lost);
        brokers.remove(1).shutdown().await.unwrap();
        if lost {
            std::fs::remove_dir_all(catalog(root, 1)).unwrap();
        }
        let (checked, local) = provisioned(&deployment, root, 1).await.unwrap();
        brokers.insert(1, start_broker(&runtime, checked, local).await);
        applied(&brokers, 4).await;
        // It reads the catalog from its leader, maybe before its own copy is
        // back.
        eventually("every copy of the catalog votes", || vote(&brokers)).await;
    }

    // Both newcomers vote: they create a topic without the source.
    brokers.remove(0).shutdown().await.unwrap();
    brokers[0].delete_topic(created(2).id).await.unwrap();
    brokers[0].create_topic(&created(3)).await.unwrap();
    applied(&brokers, 6).await;
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn expand_refuses_another_broker_and_runtime_logs() {
    let root = tempfile::tempdir().unwrap();
    let single = built(root.path(), DeploymentMode::Single, 9);
    let (checked, local) = provisioned(&single, root.path(), 0).await.unwrap();
    let identity = root.path().join("shared.identity");
    std::fs::write(&identity, checked.identity.encode().unwrap()).unwrap();
    let deployment = three(root.path());
    let source = local_identity(root.path(), 0);
    let other = expand(deployment.clone(), "broker-1", &identity, &source, &host()).await;
    assert!(matches!(other, Err(StartupError::Runtime(_))), "{other:?}");
    let logs = root.path().join("broker-0/data/logs");
    std::fs::create_dir_all(&logs).unwrap();
    let path = logs.join("0123.record");
    // The catalog of a deployment that no longer has room for topics.
    let topic = ozzy_config::catalog_topic_id(checked.identity.cluster);
    let (log, incarnation) = ozzy_config::runtime_partition_ids(topic, 0);
    let catalog = ozzy_config::LogRecord {
        cluster: checked.identity.cluster,
        broker: local.broker,
        log,
        incarnation,
        members: vec![local.broker],
        volume: local.volumes["data"],
        store: uuid::Uuid::from_u128(1),
        generation: 1,
        segment_bytes: 4 * 1024 * 1024,
        max_append_bytes: 64 * 1024,
        state: ozzy_config::LogState::Ready,
        expansion: None,
        topic: Some(ozzy_config::RecordedTopic {
            id: topic,
            name: ozzy_config::CATALOG_TOPIC.to_owned(),
            partitions: 1,
            first_partitions: None,
            number: 0,
            partitioner_seed: 0,
            producer_idle_secs: 60,
            retention_revision: std::num::NonZeroU64::MIN,
            retention: ozzy_config::TopicRetention::default(),
            deduplication: None,
            delay: None,
        }),
    };
    let embedder = ozzy_config::LogRecord {
        topic: None,
        ..catalog.clone()
    };
    for (record, reason) in [
        (embedder.encode().unwrap(), "runtime logs"),
        (catalog.encode().unwrap(), "would drop the catalog"),
        ("record".to_owned(), "0123.record"),
    ] {
        std::fs::write(&path, record).unwrap();
        let refused = expand(deployment.clone(), "broker-0", &identity, &source, &host()).await;
        let error = refused.unwrap_err().to_string();
        assert!(error.contains(reason), "{reason}: {error}");
    }
    let kept = DeploymentIdentity::decode(&std::fs::read_to_string(&identity).unwrap());
    assert_eq!(kept.unwrap().mode, DeploymentMode::Single);
    assert!(
        !root.path().join("shared.identity.expanding").exists(),
        "a refused expand staged an identity"
    );
}
