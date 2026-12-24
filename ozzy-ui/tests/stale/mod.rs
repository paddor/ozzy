//! Commands through a broker whose list of topics is behind: it was down, or
//! its device is slow.

use super::*;
use ozzy_broker::{Broker, LogState, TopicSpec, log::LogRole};
use ozzy_proto::{GroupId, TopicId};

/// Three brokers with an admin endpoint and room for created topics.
async fn cluster() -> Cluster {
    let prefix = format!("inproc://ozzy-admin-{}", uuid::Uuid::now_v7());
    let cluster = Cluster::configured(DeploymentMode::Three, None, |config| {
        for (name, broker) in &mut config.brokers {
            broker.endpoints.admin = Some(format!("{prefix}-{name}"));
        }
        config.runtime_topics = Some(ozzy_config::TopicClass {
            max_topics: 2,
            max_partitions: 4,
            segment_bytes: 4 << 20,
            max_append_bytes: 64 << 10,
            deduplication: None,
        });
    });
    let cluster = cluster.await;
    for broker in &cluster.brokers {
        broker.ready().await.unwrap();
    }
    cluster
}

/// A client of broker `index` alone.
async fn only(cluster: &Cluster, index: usize) -> Brokers {
    let checked = &cluster.configs[index].0;
    let endpoint = checked.local_broker().unwrap().endpoints.admin.clone();
    let endpoint = endpoint.unwrap();
    let admin = Admin::connect(cluster.runtime.context(), endpoint.as_str()).await;
    Brokers::new(vec![(checked.plan.name.clone(), endpoint, admin.unwrap())])
}

/// Topic `events`, which keeps its records for a week.
fn events(id: u8) -> TopicSpec {
    TopicSpec {
        id: TopicId::from_bytes([id; 16]),
        name: "events".into(),
        partitions: 2,
        partitioner_seed: 7,
        segment_bytes: None,
        retention: ozzy_config::TopicRetention {
            max_age_secs: Some(7 * 86_400),
            max_bytes: None,
        },
        deduplication: None,
        delay: None,
        producer_idle_secs: None,
    }
}

/// Wait until each of `brokers` serves exactly `topic`.
async fn serve(brokers: &[Broker], topic: &TopicSpec) {
    let serves = |broker: &Broker| {
        let topics = broker.topics();
        let held = topics.iter().map(|held| (held.id, held.state));
        held.eq([(topic.id, LogState::Ready)])
    };
    while !brokers.iter().all(serves) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Whether `broker` leads the topic that orders the changes of topics.
fn leads_catalog(cluster: &Cluster, broker: &Broker) -> bool {
    let catalog = ozzy_config::catalog_topic_id(cluster.configs[0].0.identity.cluster);
    let (group, _) = ozzy_config::runtime_partition_ids(catalog, 0);
    let log = broker.runtime_log(GroupId::from_bytes(*group.as_bytes()));
    log.unwrap().status().borrow().role == LogRole::Leader
}

/// A topic goes by its name, although the broker still knows an earlier topic
/// that had it.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_created_again_is_deleted_through_a_broker_that_was_down() {
    let checked = async {
        let mut cluster = cluster().await;
        let (old, new) = (events(1), events(2));
        assert_eq!(cluster.brokers[0].create_topic(&old).await, Ok(()));
        serve(&cluster.brokers, &old).await;
        let first = cluster.stop(0).await;
        assert_eq!(cluster.brokers[0].delete_topic(old.id).await, Ok(()));
        assert_eq!(cluster.brokers[0].create_topic(&new).await, Ok(()));
        serve(&cluster.brokers, &new).await;
        let third = cluster.stop(1).await;
        let second = cluster.stop(0).await;

        // Without another broker it cannot read what it missed.
        cluster.restore_clean(0, first).await;
        serve(&cluster.brokers, &old).await;
        let behind = only(&cluster, 0).await;
        let others = async {
            cluster.restore_clean(1, second).await;
            cluster.restore_clean(2, third).await;
        };
        let (gone, ()) = tokio::join!(run(&behind, "delete-topic events"), others);
        assert_eq!(gone.unwrap(), "deleted topic events\n");
        assert_eq!(cluster.brokers[0].topics(), []);
        behind.close().await;
        cluster.shutdown().await;
    };
    let checked = tokio::time::timeout(Duration::from_secs(60), Box::pin(checked)).await;
    checked.expect("deleting a topic made no bounded progress");
}

/// A command changes the limit it names and no other, also when its broker has
/// not recorded the last change yet.
#[tokio::test(flavor = "current_thread")]
async fn a_limit_changed_through_a_slow_broker_leaves_the_other_one_alone() {
    let checked = async {
        let cluster = cluster().await;
        let topic = events(1);
        assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
        serve(&cluster.brokers, &topic).await;
        let follows = |broker: &Broker| !leads_catalog(&cluster, broker);
        let slow = cluster.brokers.iter().position(follows).unwrap();
        let quick = (slow + 1) % 3;
        let (at_slow, at_quick) = (only(&cluster, slow).await, only(&cluster, quick).await);

        cluster.controls[slow].hold_completions(true);
        let set = run(&at_quick, "set-retention events --age 30d").await;
        assert_eq!(set.unwrap(), "topic events keeps at most 30d\n");
        let applied = cluster.brokers[quick].catalog_applied();
        let release = async {
            while cluster.brokers[quick].catalog_applied() == applied {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            cluster.controls[slow].hold_completions(false);
        };
        let set = run(&at_slow, "set-retention events --bytes 512MiB");
        let (set, ()) = tokio::join!(set, release);
        assert_eq!(set.unwrap(), "topic events keeps at most 30d and 512MiB\n");
        let topics = run(&at_slow, "topics").await.unwrap();
        let limits = ["30d", "512", "MiB"];
        assert_eq!(row(&topics, "events")[4..7], limits, "{topics}");
        at_slow.close().await;
        at_quick.close().await;
        cluster.shutdown().await;
    };
    let checked = tokio::time::timeout(Duration::from_secs(60), Box::pin(checked)).await;
    checked.expect("changing a limit made no bounded progress");
}
