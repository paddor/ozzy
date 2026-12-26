//! An operator changes the retention targets of a topic while clients use it.

use super::handover::{admins, ask, leader, move_leader, refused, status};
use super::runtime_topics::{class, links, read, settled, spec, status as topic_status, write};
use super::*;
use ozzy::BrokerLinks;
use ozzy::admin::{Admin, PartitionLog, PartitionState, PartitionStatus, Reply, Request};
use ozzy_broker::{LogState, RetentionError, TopicSpec};
use ozzy_config::TopicRetention;
use ozzy_proto::{GroupId, TopicId};

async fn cluster(mode: DeploymentMode) -> broker::Cluster {
    cluster_on(mode, None).await
}

/// As `cluster`, on manual broker time with `clock`.
async fn cluster_on(mode: DeploymentMode, clock: Option<SdkClock>) -> broker::Cluster {
    let cluster = broker::Cluster::configured(mode, clock, |config| {
        config.runtime_topics = Some(class());
        for (name, broker) in &mut config.brokers {
            broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
        }
    })
    .await;
    for broker in &cluster.brokers {
        broker.ready().await.unwrap();
    }
    cluster
}

fn age(secs: u64) -> TopicRetention {
    TopicRetention {
        max_age_secs: Some(secs),
        max_bytes: None,
    }
}

/// What the broker behind `admin` committed for `group`.
async fn log(admin: &Admin, group: GroupId) -> PartitionLog {
    loop {
        if let Some(log) = status(admin, group).await.log {
            return log;
        }
    }
}

/// Wait until every broker holds `groups` with the age limit `secs`, and
/// return the revision of that policy, which they share.
async fn follow(admins: &[Admin], groups: &[GroupId], secs: Option<u64>) -> u64 {
    let mut revision = 0;
    for admin in admins {
        for group in groups {
            loop {
                let log = log(admin, *group).await;
                let held = log.retention_age_millis.map(|millis| millis.get() / 1000);
                if held == secs {
                    assert!(revision == 0 || revision == log.policy_revision);
                    revision = log.policy_revision;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
    revision
}

#[tokio::test(flavor = "current_thread")]
async fn a_topic_follows_the_last_retention_it_was_given() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let links = links(&cluster).await;
        let created = spec(1, "created");
        assert_eq!(cluster.brokers[0].create_topic(&created).await, Ok(()));
        let ready = [topic_status(&created, LogState::Ready)];
        settled(&cluster.brokers, &ready).await;
        let groups: Vec<_> = (0..created.partitions).map(|n| created.group(n)).collect();
        write(&links, "created", 0, 12).await;
        let consoles = admins(&cluster).await;
        assert_eq!(follow(&consoles, &groups, None).await, 1);

        // A broker that is down misses the change.
        let image = cluster.stop(2).await;
        let day = age(86_400);
        let changed = cluster.brokers[1]
            .set_retention(created.id, day.into())
            .await;
        assert_eq!(changed, Ok(()));
        let revision = follow(&consoles[..2], &groups, day.max_age_secs).await;
        assert!(revision > 1);

        // It follows the others once it is back, and does not bring the old
        // policy back when it leads.
        cluster.restore_clean(2, image).await;
        for admin in consoles {
            admin.close().await;
        }
        let consoles = admins(&cluster).await;
        for group in &groups {
            move_leader(&cluster, &consoles, *group, 2).await;
        }
        write(&links, "created", 1, 12).await;
        let held = follow(&consoles, &groups, day.max_age_secs).await;
        assert_eq!(held, revision);
        assert_eq!(read(&links, "created", 24).await.len(), 24);

        // The new leader proposes the next one, through any broker.
        let second = Request::SetRetention {
            topic: created.id,
            age_secs: Some(1),
            bytes: None,
        };
        assert_eq!(ask(&consoles[0], second).await, Reply::RetentionSet);
        assert!(follow(&consoles, &groups, Some(1)).await > revision);
        // Nothing had to expire before, and a limit now removes records soon.
        for admin in &consoles {
            for group in &groups {
                while log(admin, *group).await.first_offset == 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        }
        for admin in consoles {
            admin.close().await;
        }
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("a change of retention made no bounded progress");
}

/// The targets outlast a restart. What the topic cannot have, and topics that
/// are not the catalog's, are refused without an entry.
#[tokio::test(flavor = "current_thread")]
async fn retention_outlasts_a_restart_and_refuses_what_it_cannot_change() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            let created = spec(1, "created");
            assert_eq!(cluster.brokers[0].create_topic(&created).await, Ok(()));
            let broker = &cluster.brokers[0];
            assert_eq!(
                broker.set_retention(created.id, age(60).into()).await,
                Ok(())
            );
            assert_eq!(
                broker.set_retention(created.id, age(90).into()).await,
                Ok(())
            );
            let ready = [topic_status(&created, LogState::Ready)];
            settled(&cluster.brokers, &ready).await;

            let applied = cluster.brokers[0].catalog_applied();
            let tiny = TopicRetention {
                max_age_secs: None,
                max_bytes: Some(1),
            };
            let broker = &cluster.brokers[0];
            let refused_bytes = broker.set_retention(created.id, tiny.into()).await;
            assert!(
                matches!(refused_bytes, Err(RetentionError::Invalid(_))),
                "{refused_bytes:?}"
            );
            let unknown = TopicId::from_bytes([9; 16]);
            assert_eq!(
                broker.set_retention(unknown, age(60).into()).await,
                Err(RetentionError::Unknown)
            );
            let consoles = admins(&cluster).await;
            let Reply::Topics(topics) = ask(&consoles[0], Request::Topics).await else {
                panic!("no topics");
            };
            let mut rows = topics.rows.iter();
            let configured = rows.find(|row| row.name == "orders").unwrap();
            let request = Request::SetRetention {
                topic: configured.id,
                age_secs: Some(60),
                bytes: None,
            };
            refused(&ask(&consoles[0], request).await, "the configuration sets");
            assert_eq!(cluster.brokers[0].catalog_applied(), applied);
            for admin in consoles {
                admin.close().await;
            }

            for index in 0..cluster.brokers.len() {
                let image = cluster.stop(index).await;
                cluster.restore_clean(index, image).await;
                cluster.brokers[index].ready().await.unwrap();
            }
            settled(&cluster.brokers, &ready).await;
            let groups: Vec<_> = (0..created.partitions).map(|n| created.group(n)).collect();
            let consoles = admins(&cluster).await;
            follow(&consoles, &groups, Some(90)).await;
            let Reply::Topics(topics) = ask(&consoles[0], Request::Topics).await else {
                panic!("no topics");
            };
            let mut rows = topics.rows.iter();
            let row = rows.find(|row| row.name == "created").unwrap();
            assert_eq!(row.policy.retention_age_secs, 90);
            for admin in consoles {
                admin.close().await;
            }
            cluster.shutdown().await;
        }
    })
    .await
    .expect("retention made no bounded progress over a restart");
}

/// The status of `group` behind `admin` once `check` holds for it.
async fn until(
    admin: &Admin,
    group: GroupId,
    check: impl Fn(&PartitionStatus) -> bool,
) -> PartitionStatus {
    loop {
        let status = status(admin, group).await;
        if check(&status) {
            return status;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Whether a copy holds no record but those from offset `first` on, in one
/// segment.
fn retired(status: &PartitionStatus, first: u64) -> bool {
    let log = status.log.as_ref();
    log.is_some_and(|log| log.first_offset == first && log.segments == 1)
}

/// The others elect a new leader for `group`, a partition of the topic
/// `created`, while broker 0, which leads it, hears nothing from their copies.
/// They hand it over, so their view after that starts with more than broker 0
/// has. Then they retire all of that, and `later` waves of records too.
async fn overtake(
    cluster: &broker::Cluster,
    consoles: &[Admin],
    links: &BrokerLinks,
    group: GroupId,
    later: u8,
) {
    cluster.isolate(0, true);
    let (old, _) = tokio::join!(
        until(&consoles[0], group, |old| old.accepted > old.committed),
        write(links, "created", 1, 4),
    );
    write(links, "created", 2, 4).await;
    let next = status(&consoles[1], group).await.leader;
    let from = if next == Some(cluster.node(1)) { 1 } else { 2 };
    let to = 3 - from;
    let node = cluster.node(to);
    let reply = ask(&consoles[from], Request::MoveLeader { group, to: node }).await;
    assert_eq!(reply, Reply::LeaderMoving);
    let leads = |new: &PartitionStatus| new.ready && new.leader == Some(node);
    let new = until(&consoles[to], group, leads).await;
    assert!(new.accepted > old.accepted);
    let first = 12 + 4 * u64::from(later);
    assert!(!retired(&new, first));
    for wave in 0..later {
        write(links, "created", 3 + wave, 4).await;
    }
    until(&consoles[to], group, |new| retired(new, first)).await;
    let old = status(&consoles[0], group).await;
    assert_eq!((old.ready, old.leader), (true, Some(cluster.node(0))));
}

/// A former leader is told of a new policy before it hears of the others'
/// view. Its proposal waits behind a write that it cannot confirm, and ends
/// with its role. The others retired what its copy needs next, so it takes
/// their checkpoint. The broker proposes the policy after that when it leads
/// again.
#[tokio::test(flavor = "current_thread")]
async fn a_former_leader_catches_up_with_a_policy_it_did_not_propose() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let (cluster, topic) = led_by_first(&clock).await;
        let (consoles, links) = (admins(&cluster).await, links(&cluster).await);
        let group = topic.group(0);
        overtake(&cluster, &consoles, &links, group, 0).await;
        let changed = cluster.brokers[0]
            .set_retention(topic.id, age(20).into())
            .await;
        assert_eq!(changed, Ok(()));
        cluster.isolate(0, false);
        until(&consoles[0], group, |old| retired(old, 12)).await;

        move_leader(&cluster, &consoles, group, 0).await;
        let before = follow(&consoles, &[group], Some(20)).await;
        let changed = cluster.brokers[1]
            .set_retention(topic.id, age(30).into())
            .await;
        assert_eq!(changed, Ok(()));
        assert!(follow(&consoles, &[group], Some(30)).await > before);
        assert_eq!(leader(&cluster, &consoles, group).await, 0);
        for console in consoles {
            console.close().await;
        }
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a former leader made no bounded progress");
}

/// The view a copy is to take over started with less than what its leader has
/// retired by now. Nobody has the operations in between any more, so the copy
/// takes the leader's checkpoint. It used to ask for them until the next view.
#[tokio::test(flavor = "current_thread")]
async fn a_copy_catches_up_with_a_leader_that_retired_the_start_of_its_view() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let (cluster, topic) = led_by_first(&clock).await;
        let (consoles, links) = (admins(&cluster).await, links(&cluster).await);
        let group = topic.group(0);
        overtake(&cluster, &consoles, &links, group, 1).await;
        cluster.isolate(0, false);
        let voting = |old: &PartitionStatus| {
            old.state == PartitionState::Normal && old.ready && retired(old, 16)
        };
        until(&consoles[0], group, voting).await;
        move_leader(&cluster, &consoles, group, 0).await;
        write(&links, "created", 4, 4).await;
        for console in consoles {
            console.close().await;
        }
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a copy made no bounded progress towards its new leader's view");
}

/// Three brokers on `clock` with the topic `created`, of one partition that
/// broker 0 leads. It keeps records for ten seconds and has four.
async fn led_by_first(clock: &SdkClock) -> (broker::Cluster, TopicSpec) {
    let cluster = cluster_on(DeploymentMode::Three, Some(clock.clone())).await;
    let topic = TopicSpec {
        partitions: 1,
        retention: age(10),
        ..spec(1, "created")
    };
    assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
    settled(&cluster.brokers, &[topic_status(&topic, LogState::Ready)]).await;
    let (consoles, links) = (admins(&cluster).await, links(&cluster).await);
    move_leader(&cluster, &consoles, topic.group(0), 0).await;
    write(&links, "created", 0, 4).await;
    for console in consoles {
        console.close().await;
    }
    links.shutdown().await.unwrap();
    (cluster, topic)
}

/// A broker without room to record a change keeps serving the topic. The next
/// change goes through once there is room, and one that failed is made without
/// anybody asking again.
#[tokio::test(flavor = "current_thread")]
async fn a_change_that_failed_on_a_broker_is_made_once_it_can() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let cluster = cluster_on(DeploymentMode::Three, Some(clock.clone())).await;
        let created = spec(1, "created");
        assert_eq!(cluster.brokers[0].create_topic(&created).await, Ok(()));
        let ready = [topic_status(&created, LogState::Ready)];
        settled(&cluster.brokers, &ready).await;
        let groups: Vec<_> = (0..created.partitions).map(|n| created.group(n)).collect();
        let consoles = admins(&cluster).await;
        let full = async |secs| {
            cluster.controls[0].limit_free_space(Some(0));
            let failed = cluster.brokers[0].set_retention(created.id, age(secs).into());
            let failed = failed.await;
            assert!(
                matches!(failed, Err(RetentionError::Failed(_))),
                "{failed:?}"
            );
            cluster.controls[0].limit_free_space(None);
        };
        full(60).await;
        let changed = cluster.brokers[0].set_retention(created.id, age(90).into());
        assert_eq!(changed.await, Ok(()));
        follow(&consoles, &groups, Some(90)).await;
        // Broker 0 leads one of the partitions, whose copies wait for it.
        full(120).await;
        follow(&consoles, &groups, Some(120)).await;
        assert_eq!(cluster.brokers[0].topics(), ready);
        for admin in consoles {
            admin.close().await;
        }
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a change that failed made no bounded progress");
}
