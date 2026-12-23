//! Principals set and removed through the admin endpoints, in single and
//! three mode. Every broker derives them from the catalog.

use super::runtime_topics::{spec, write};
use super::*;
use ozzy::admin::{Admin, Principal, PrincipalRow, PublicKey, Reply, Request};
use ozzy_broker::CreateError;
use ozzy_runtime::replicated::BrokerLinks;

fn key(byte: u8) -> PublicKey {
    PublicKey::from_bytes([byte; 32]).unwrap()
}

/// Brokers with keys 1 to 3 and an administrator with key 9. The deployment
/// has no `[runtime_topics]`.
async fn cluster(mode: DeploymentMode) -> broker::Cluster {
    let cluster = broker::Cluster::configured(mode, None, |config| {
        for (byte, (name, broker)) in (1..).zip(&mut config.brokers) {
            broker.public_key = Some(key(byte));
            broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
        }
        let admin = ozzy_config::Admin { keys: vec![key(9)] };
        config.admins.insert("ops".into(), admin);
    })
    .await;
    for broker in &cluster.brokers {
        broker.ready().await.unwrap();
    }
    cluster
}

/// Ask broker `index` on its admin endpoint.
async fn ask(cluster: &broker::Cluster, index: usize, request: Request) -> Reply {
    let checked = &cluster.configs[index].0;
    let endpoint = checked.local_broker().unwrap().endpoints.admin.clone();
    let admin = Admin::connect(cluster.runtime.context(), &endpoint.unwrap())
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let reply = admin.ask(&request, deadline).await.unwrap();
    admin.close().await;
    reply
}

async fn listed(cluster: &broker::Cluster, index: usize) -> Vec<PrincipalRow> {
    match ask(cluster, index, Request::Principals).await {
        Reply::Principals(rows) => rows,
        other => panic!("no principals: {other:?}"),
    }
}

/// Wait until every running broker lists exactly `rows`.
async fn settled(cluster: &broker::Cluster, rows: &[PrincipalRow]) {
    for index in 0..cluster.brokers.len() {
        while listed(cluster, index).await != rows {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

fn billing(keys: &[u8]) -> Principal {
    Principal {
        name: "billing".into(),
        keys: keys.iter().copied().map(key).collect(),
        read: vec!["invoices.*".parse().unwrap()],
        ..Principal::default()
    }
}

fn set(principal: Principal, replaces: Option<u64>) -> Request {
    Request::SetPrincipal {
        principal,
        replaces,
    }
}

fn refused(reply: &Reply, reason: &str) {
    assert!(
        matches!(reply, Reply::Error(error) if error.contains(reason)),
        "{reason}: {reply:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn every_broker_agrees_on_the_principals() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster(mode).await;
            let last = cluster.brokers.len() - 1;
            settled(&cluster, &[]).await;
            let reply = ask(&cluster, 0, set(billing(&[4]), None)).await;
            assert_eq!(reply, Reply::PrincipalSet);
            let first = listed(&cluster, 0).await;
            assert_eq!(first[0].principal, billing(&[4]));
            settled(&cluster, &first).await;

            // Two administrators saw the same version. One of them wins.
            let version = Some(first[0].version);
            let (one, other) = tokio::join!(
                ask(&cluster, 0, set(billing(&[4, 5]), version)),
                ask(&cluster, last, set(billing(&[4, 6]), version)),
            );
            let (kept, refusal) = if one == Reply::PrincipalSet {
                (billing(&[4, 5]), other)
            } else {
                assert_eq!(other, Reply::PrincipalSet);
                (billing(&[4, 6]), one)
            };
            refused(&refusal, "it has changed");
            let second = listed(&cluster, 0).await;
            assert_eq!(second[0].principal, kept);
            assert!(second[0].version > first[0].version);
            settled(&cluster, &second).await;

            let taken = Principal {
                name: "sly".into(),
                ..billing(&[9])
            };
            refused(&ask(&cluster, 0, set(taken, None)).await, "somebody else");
            let nameless = Principal {
                name: String::new(),
                ..billing(&[7])
            };
            refused(&ask(&cluster, 0, set(nameless, None)).await, "name");
            let remove = |replaces| Request::RemovePrincipal {
                name: "billing".into(),
                replaces,
            };
            let stale = ask(&cluster, last, remove(first[0].version)).await;
            refused(&stale, "it has changed");
            let reply = ask(&cluster, last, remove(second[0].version)).await;
            assert_eq!(reply, Reply::PrincipalRemoved);
            settled(&cluster, &[]).await;
            // The catalog is there for the principals alone.
            let topic = cluster.brokers[0].create_topic(&spec(1, "orders")).await;
            assert_eq!(topic, Err(CreateError::Disabled));
            cluster.shutdown().await;
        }
    })
    .await
    .expect("principals made no bounded progress");
}

/// A broker that was down learns what changed meanwhile, and principals
/// outlast a stop of the whole deployment.
#[tokio::test(flavor = "current_thread")]
async fn principals_outlast_restarts() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let reply = ask(&cluster, 0, set(billing(&[4]), None)).await;
        assert_eq!(reply, Reply::PrincipalSet);
        let first = listed(&cluster, 0).await;
        settled(&cluster, &first).await;

        let image = cluster.stop(2).await;
        let version = Some(first[0].version);
        let reply = ask(&cluster, 0, set(billing(&[5]), version)).await;
        assert_eq!(reply, Reply::PrincipalSet);
        let second = listed(&cluster, 0).await;
        cluster.restore_clean(2, image).await;
        settled(&cluster, &second).await;

        let mut images = Vec::new();
        for index in (0..cluster.brokers.len()).rev() {
            images.push(cluster.stop(index).await);
        }
        for (index, image) in images.into_iter().rev().enumerate() {
            cluster.restore_clean(index, image).await;
        }
        settled(&cluster, &second).await;
        cluster.shutdown().await;
    })
    .await
    .expect("restarts made no bounded progress");
}

/// An entry no broker can read may have taken rights away. Nobody but the
/// administrators has any from then on, and a restart does not forget it.
#[tokio::test(flavor = "current_thread")]
async fn an_unreadable_entry_locks_the_principals_out() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster(DeploymentMode::Single).await;
        let reply = ask(&cluster, 0, set(billing(&[4]), None)).await;
        assert_eq!(reply, Reply::PrincipalSet);
        let mut config = ozzy_sim::client::links_config(
            &cluster.configs[0].0,
            4,
            SdkClock::default(),
            ozzy_sim::client::DATA_LIMITS,
        );
        // Only a broker may write to the catalog.
        config.local = key(1).fresh_node_id();
        let links = BrokerLinks::connect(&cluster.runtime, config)
            .await
            .unwrap();
        write(&links, ozzy_config::CATALOG_TOPIC, 0, 1).await;
        links.shutdown().await.unwrap();
        while !matches!(
            ask(&cluster, 0, Request::Principals).await,
            Reply::Error(error) if error.contains("entry 1 is unreadable")
        ) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let image = cluster.stop(0).await;
        cluster.restore_clean(0, image).await;
        let reply = ask(&cluster, 0, set(billing(&[5]), Some(0))).await;
        refused(&reply, "entry 1 is unreadable");
        cluster.shutdown().await;
    })
    .await
    .expect("an unreadable entry made no bounded progress");
}
