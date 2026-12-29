//! `[runtime_topics]` added to a deployment that already served, also one
//! that grew from a single broker, or changed after topics were created.

use super::runtime_topics::{class, cluster, links, read, settled, sorted, spec, status, write};
use super::*;
use ozzy::admin::{Principal, Reply};
use ozzy_broker::{CheckedConfig, LogState};
use ozzy_config::{Deployment, TopicClass, TopicRetention};

/// Stop every broker and start it again with the class in its
/// configuration.
async fn restart_with_the_class(cluster: &mut broker::Cluster) {
    restart_with(cluster, |config| config.runtime_topics = Some(class())).await;
}

/// Stop every broker and start it again with its configuration changed.
async fn restart_with(cluster: &mut broker::Cluster, change: impl Fn(&mut Deployment)) {
    let mut images = Vec::new();
    for index in (0..cluster.brokers.len()).rev() {
        images.push(cluster.stop(index).await);
    }
    for (checked, _) in &mut cluster.configs {
        let mut config = checked.deployment.deployment().clone();
        change(&mut config);
        let deployment = config.validate().unwrap();
        let plan = deployment.broker_plan(&checked.plan.name, &broker::host());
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
        cluster.wait_recovered(1).await;
        cluster.wait_recovered(2).await;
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

/// Give the class and every configured topic `times` the append bound of
/// `class`, which clients then negotiate, and the class such segments.
fn resize(config: &mut Deployment, times: u64) {
    let max_append_bytes = times * class().max_append_bytes;
    for topic in config.topics.values_mut() {
        topic.max_append_bytes = max_append_bytes;
    }
    config.runtime_topics = Some(TopicClass {
        segment_bytes: times * class().segment_bytes,
        max_append_bytes,
        ..class()
    });
}

/// The class sizes only the topics created under it. Those from before keep
/// theirs, take changes, and are copied to a replaced broker.
#[tokio::test(flavor = "current_thread")]
async fn a_created_topic_outlives_a_change_of_the_class() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            let first = spec(1, "first");
            assert_eq!(cluster.brokers[0].create_topic(&first).await, Ok(()));
            settled(&cluster.brokers, &[status(&first, LogState::Ready)]).await;
            let before = links(&cluster).await;
            write(&before, "first", 0, 12).await;
            before.shutdown().await.unwrap();

            restart_with(&mut cluster, |config| resize(config, 4)).await;
            // The same request again still is the same topic.
            assert_eq!(cluster.brokers[0].create_topic(&first).await, Ok(()));
            let day = TopicRetention {
                max_age_secs: Some(86_400),
                max_bytes: None,
            };
            let changed = cluster.brokers[0].set_retention(first.id, day.into());
            assert_eq!(changed.await, Ok(()));
            let second = spec(2, "second");
            assert_eq!(cluster.brokers[0].create_topic(&second).await, Ok(()));
            let both = [
                status(&first, LogState::Ready),
                status(&second, LogState::Ready),
            ];
            settled(&cluster.brokers, &both).await;
            if mode == DeploymentMode::Three {
                cluster.replace(1).await;
                cluster.brokers[1].replaced().await.unwrap();
                assert_eq!(cluster.brokers[1].topics(), both);
                cluster.stop(2).await;
            }
            let after = links(&cluster).await;
            write(&after, "first", 1, 12).await;
            write(&after, "second", 0, 12).await;
            assert_eq!(read(&after, "first", 24).await.len(), 24);
            assert_eq!(read(&after, "second", 12).await.len(), 12);
            after.shutdown().await.unwrap();
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a deployment with a changed class made no bounded progress");
}

/// A topic with more partitions than a consumer group can plan is refused
/// before anything of it is kept, so the brokers start again.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_too_large_for_groups_leaves_nothing_behind() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = broker::Cluster::configured(mode, None, |_| {}).await;
            let configured = configured_wave(&cluster).await;
            let class = TopicClass {
                max_partitions: 4096,
                ..class()
            };
            let roomy = |config: &mut Deployment| config.runtime_topics = Some(class);
            restart_with(&mut cluster, roomy).await;
            let most = ozzy_proto::group::max_partitions(class.max_append_bytes);
            let large = ozzy_broker::TopicSpec {
                partitions: u32::try_from(most).unwrap() + 1,
                ..spec(2, "large")
            };
            let refused = cluster.brokers[0].create_topic(&large).await;
            assert!(
                matches!(&refused, Err(ozzy_broker::CreateError::Invalid(reason))
                    if reason.contains("partitions")),
                "{refused:?}"
            );
            settled(&cluster.brokers, &[]).await;
            restart_with(&mut cluster, |_| {}).await;
            serves_a_created_topic(&cluster, configured).await;
            cluster.shutdown().await;
        }
    })
    .await
    .expect("brokers asked for a topic too large made no bounded progress");
}

/// Brokers with keys have a catalog for their principals before they have
/// the class. It takes the topics too once they get it.
#[tokio::test(flavor = "current_thread")]
async fn a_deployment_with_keys_takes_the_class_at_a_restart() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = principals::cluster(mode).await;
            let billing = Principal {
                name: "billing".into(),
                keys: vec![principals::key(4)],
                ..Principal::default()
            };
            let set = principals::ask(&cluster, 0, principals::set(billing, None)).await;
            assert_eq!(set, Reply::PrincipalSet);
            let rows = principals::listed(&cluster, 0).await;

            restart_with_the_class(&mut cluster).await;
            principals::settled(&cluster, &rows).await;
            let made = spec(1, "made");
            assert_eq!(cluster.brokers[0].create_topic(&made).await, Ok(()));
            settled(&cluster.brokers, &[status(&made, LogState::Ready)]).await;
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a deployment with keys and a new class made no bounded progress");
}
