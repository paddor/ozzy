//! `expand` on real files: a stopped single broker becomes the first of
//! three, the other two provision as newcomers, and every record stays.

use super::provision::{built, local_identity, provisioned};
use super::*;
use ozzy_broker::log::LogRecord;
use ozzy_broker::{StartupError, expand};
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

#[tokio::test(flavor = "current_thread")]
async fn expand_turns_a_stopped_single_broker_into_the_first_of_three() {
    let root = tempfile::tempdir().unwrap();
    let runtime = WriterRuntime::new().unwrap();
    let single = built(root.path(), DeploymentMode::Single, 9);
    let (checked, local) = provisioned(&single, root.path(), 0).await.unwrap();
    let identity = root.path().join("shared.identity");
    std::fs::write(&identity, checked.identity.encode().unwrap()).unwrap();
    let broker = start_broker(&runtime, checked, local).await;
    let (log, view, end) = leader(&[&broker]).await;
    let appended = log.append(view, Offset::new(end), vec![record(1), record(2)]);
    let end = appended.unwrap().await.unwrap().end.get();
    broker.shutdown().await.unwrap();

    // The source keeps its stores, converted.
    let deployment = three(root.path());
    let source = local_identity(root.path(), 0);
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
        let (checked, local) = provisioned(&deployment, root.path(), index).await.unwrap();
        if index > 0 {
            let store = root
                .path()
                .join(format!("broker-{index}/data/topics/{TOPIC}/partitions/0"));
            let configuration = std::fs::read(store.join("CONFIGURATION")).unwrap();
            assert!(
                ozzy_journal_segment::is_recovery_marker(&configuration),
                "a newcomer formats a nonvoting copy"
            );
            assert!(
                root.path()
                    .join(format!("broker-{index}/data/OZZY_JOINING"))
                    .exists()
            );
        }
        brokers.push(start_broker(&runtime, checked, local).await);
    }
    let all: Vec<&Broker> = brokers.iter().collect();
    let (log, _, committed) = leader(&all).await;
    assert!(committed >= end, "the expansion lost records");
    let read = log
        .read(Offset::new(0), Offset::new(end), 16, 4096)
        .unwrap();
    assert_eq!(read.await.unwrap().records.len() as u64, end);
    let end = append(&all, 3).await;

    // Both newcomers hold everything: without the source they elect a leader.
    eventually("both newcomers vote", || {
        brokers[1..]
            .iter()
            .all(|broker| votes(broker.log(TOPIC, 0)))
    })
    .await;
    brokers.remove(0).shutdown().await.unwrap();
    let rest: Vec<&Broker> = brokers.iter().collect();
    let (log, _, committed) = leader(&rest).await;
    assert!(committed >= end, "the newcomers lost records");
    let read = log
        .read(Offset::new(0), Offset::new(end), 16, 4096)
        .unwrap();
    assert_eq!(read.await.unwrap().records.len() as u64, end);
    for broker in brokers {
        broker.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "current_thread")]
async fn expand_refuses_another_broker_and_runtime_logs() {
    let root = tempfile::tempdir().unwrap();
    let single = built(root.path(), DeploymentMode::Single, 9);
    let (checked, _) = provisioned(&single, root.path(), 0).await.unwrap();
    let identity = root.path().join("shared.identity");
    std::fs::write(&identity, checked.identity.encode().unwrap()).unwrap();
    let deployment = three(root.path());
    let source = local_identity(root.path(), 0);
    let other = expand(deployment.clone(), "broker-1", &identity, &source, &host()).await;
    assert!(matches!(other, Err(StartupError::Runtime(_))), "{other:?}");
    let logs = root.path().join("broker-0/data/logs");
    std::fs::create_dir_all(&logs).unwrap();
    std::fs::write(logs.join("0123.record"), b"record").unwrap();
    let refused = expand(deployment, "broker-0", &identity, &source, &host()).await;
    let error = refused.unwrap_err().to_string();
    assert!(error.contains("runtime logs"), "{error}");
    let kept = DeploymentIdentity::decode(&std::fs::read_to_string(&identity).unwrap());
    assert_eq!(kept.unwrap().mode, DeploymentMode::Single);
}
