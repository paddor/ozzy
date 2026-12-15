//! `[runtime_topics]` added to a deployment that already served, also one
//! that grew from a single broker.

use super::runtime_topics::{class, links, read, settled, sorted, spec, status, write};
use super::*;
use ozzy_broker::{Broker, CheckedConfig, LogState};

/// Stop every broker and start it again with the class in its
/// configuration.
async fn restart_with_the_class(cluster: &mut broker::Cluster) {
    let mut images = Vec::new();
    for index in (0..cluster.brokers.len()).rev() {
        images.push(cluster.stop(index).await);
    }
    let resources = HostResources {
        cpus: BTreeMap::from([(0, Some(0))]),
        memory_nodes: [0].into(),
        memory_bytes: 16 << 30,
        linux_aio: true,
    };
    for (checked, _) in &mut cluster.configs {
        let mut config = checked.deployment.deployment().clone();
        config.runtime_topics = Some(class());
        let deployment = config.validate().unwrap();
        let plan = deployment.broker_plan(&checked.plan.name, &resources);
        *checked = CheckedConfig {
            plan: plan.unwrap(),
            deployment,
            identity: checked.identity.clone(),
        };
    }
    for (index, image) in images.into_iter().rev().enumerate() {
        cluster.restore_clean(index, image).await;
    }
    for broker in &cluster.brokers {
        broker.ready().await.unwrap();
    }
}

/// The view of every partition of the configured topic on `broker`.
fn views(broker: &Broker) -> Vec<u64> {
    let view = |partition| {
        broker
            .log("orders", partition)
            .unwrap()
            .status()
            .borrow()
            .view
    };
    (0..4).map(view).collect()
}

/// Wait until every broker left the views in `old`: the election that
/// follows the newcomers' recovery is done.
async fn left(cluster: &broker::Cluster, old: &[u64]) {
    let later = |broker: &Broker| views(broker).iter().zip(old).all(|(new, old)| new > old);
    while !cluster.brokers.iter().all(later) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Confirm one wave of records on the configured topic. Returns how many.
async fn configured_wave(cluster: &broker::Cluster) -> usize {
    let mut client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
    let pending = client.queue(0).await;
    let count = pending.len();
    client.confirm(pending).await;
    client.close().await;
    count
}

/// Create a topic, and write and read it beside the records of the
/// configured topic.
async fn serves_a_created_topic(cluster: &broker::Cluster, configured: usize) {
    let made = spec(1, "made");
    let last = cluster.brokers.len() - 1;
    assert_eq!(cluster.brokers[last].create_topic(&made).await, Ok(()));
    settled(&cluster.brokers, &[status(&made, LogState::Ready)]).await;
    let links = links(cluster).await;
    let written = write(&links, "made", 0, 12).await;
    assert_eq!(read(&links, "made", 12).await, sorted(written));
    assert_eq!(read(&links, "orders", configured).await.len(), configured);
    links.shutdown().await.unwrap();
}

/// Brokers that served without the class take it at a restart: they
/// create the catalog topic and serve created topics beside what they
/// held.
#[tokio::test(flavor = "current_thread")]
async fn a_deployment_that_served_takes_the_class_at_a_restart() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = broker::Cluster::configured(mode, None, |_| {}).await;
            let configured = configured_wave(&cluster).await;
            assert_eq!(
                cluster.brokers[0].create_topic(&spec(1, "made")).await,
                Err(ozzy_broker::CreateError::Disabled)
            );
            restart_with_the_class(&mut cluster).await;
            serves_a_created_topic(&cluster, configured).await;
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a deployment with a new class made no bounded progress");
}

/// A single broker that expanded into three takes the class afterwards.
/// A topic created then lives on all three as an ordinary copy: the two
/// newcomers serve it without the source.
#[tokio::test(flavor = "current_thread")]
async fn an_expanded_deployment_takes_the_class_afterwards() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut cluster = broker::Cluster::configured(DeploymentMode::Single, None, |_| {}).await;
        let configured = configured_wave(&cluster).await;
        cluster.expand().await;
        let expansion = views(&cluster.brokers[0]);
        cluster.wait_recovered(1).await;
        cluster.wait_recovered(2).await;
        left(&cluster, &expansion).await;
        restart_with_the_class(&mut cluster).await;
        serves_a_created_topic(&cluster, configured).await;

        cluster.stop(0).await;
        let links = links(&cluster).await;
        write(&links, "made", 1, 12).await;
        assert_eq!(read(&links, "made", 24).await.len(), 24);
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("an expanded deployment with a new class made no bounded progress");
}
