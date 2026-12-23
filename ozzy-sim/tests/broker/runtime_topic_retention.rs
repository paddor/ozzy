//! An operator changes the retention targets of a topic while clients use it.

use super::handover::{admins, ask, leader, refused, status};
use super::runtime_topics::{class, links, read, settled, spec, status as topic_status, write};
use super::*;
use ozzy::admin::{Admin, PartitionLog, Reply, Request};
use ozzy_broker::{LogState, RetentionError};
use ozzy_config::TopicRetention;
use ozzy_proto::{GroupId, TopicId};

async fn cluster(mode: DeploymentMode) -> broker::Cluster {
    let cluster = broker::Cluster::configured(mode, None, |config| {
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
        let changed = cluster.brokers[1].set_retention(created.id, day).await;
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
            let from = leader(&cluster, &consoles, *group).await;
            if from != 2 {
                let request = Request::MoveLeader {
                    group: *group,
                    to: cluster.node(2),
                };
                while ask(&consoles[from], request.clone()).await != Reply::LeaderMoving {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                while leader(&cluster, &consoles, *group).await != 2 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        }
        write(&links, "created", 1, 12).await;
        let held = follow(&consoles, &groups, day.max_age_secs).await;
        assert_eq!(held, revision);
        assert_eq!(read(&links, "created", 24).await.len(), 24);

        // The new leader proposes the next one, through any broker.
        let second = Request::SetRetention {
            topic: created.id,
            age_secs: 1,
            bytes: 0,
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
            assert_eq!(broker.set_retention(created.id, age(60)).await, Ok(()));
            assert_eq!(broker.set_retention(created.id, age(90)).await, Ok(()));
            let ready = [topic_status(&created, LogState::Ready)];
            settled(&cluster.brokers, &ready).await;

            let applied = cluster.brokers[0].catalog_applied();
            let tiny = TopicRetention {
                max_age_secs: None,
                max_bytes: Some(1),
            };
            let broker = &cluster.brokers[0];
            let refused_bytes = broker.set_retention(created.id, tiny).await;
            assert!(
                matches!(refused_bytes, Err(RetentionError::Invalid(_))),
                "{refused_bytes:?}"
            );
            let unknown = TopicId::from_bytes([9; 16]);
            assert_eq!(
                broker.set_retention(unknown, age(60)).await,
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
                age_secs: 60,
                bytes: 0,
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
