//! An operator moves the leader of a partition while clients use it.

use super::runtime_topics::{class, spec};
use super::*;
use ozzy::admin::{Admin, PartitionStatus, Reply, Request};
use ozzy_proto::{GroupId, NodeId};
use ozzy_runtime::profiling::{Event, totals};

/// Three brokers with admin endpoints.
pub(super) async fn cluster() -> broker::Cluster {
    let cluster = broker::Cluster::configured(DeploymentMode::Three, None, |config| {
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

pub(super) async fn admins(cluster: &broker::Cluster) -> Vec<Admin> {
    let mut admins = Vec::new();
    for (checked, _) in &cluster.configs {
        let endpoint = checked.local_broker().unwrap().endpoints.admin.clone();
        let connected = Admin::connect(cluster.runtime.context(), endpoint.unwrap().as_str()).await;
        admins.push(connected.unwrap());
    }
    admins
}

pub(super) async fn ask(admin: &Admin, request: Request) -> Reply {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    admin.ask(&request, deadline).await.unwrap()
}

/// The group of `partition` of the client's topic.
pub(super) async fn group(admin: &Admin, partition: u32) -> GroupId {
    let Reply::Broker(broker) = ask(admin, Request::Broker).await else {
        panic!("no broker facts");
    };
    let mut partitions = broker.partitions.iter();
    let found = partitions.find(|row| row.partition == partition && !row.topic.starts_with('_'));
    found.unwrap().group
}

pub(super) async fn status(admin: &Admin, group: GroupId) -> PartitionStatus {
    let Reply::Partitions(partitions) = ask(admin, Request::Partitions).await else {
        panic!("no partitions");
    };
    let mut rows = partitions.rows.into_iter();
    rows.find(|row| row.group == group).unwrap()
}

/// The broker that says it leads `group`.
pub(super) async fn leader(cluster: &broker::Cluster, admins: &[Admin], group: GroupId) -> usize {
    loop {
        for (index, admin) in admins.iter().enumerate() {
            let status = status(admin, group).await;
            if status.ready && status.leader == Some(cluster.node(index)) {
                return index;
            }
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Move the leader of `group` to broker `to`. A leader keeps its partition if
/// the target does not catch up in time, so this asks until `to` leads.
pub(super) async fn move_leader(
    cluster: &broker::Cluster,
    admins: &[Admin],
    group: GroupId,
    to: usize,
) {
    let request = Request::MoveLeader {
        group,
        to: cluster.node(to),
    };
    loop {
        let from = leader(cluster, admins, group).await;
        if from == to {
            return;
        }
        ask(&admins[from], request.clone()).await;
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

pub(super) fn refused(reply: &Reply, why: &str) {
    assert!(
        matches!(reply, Reply::Refused(error) if error.message.contains(why)),
        "{why}: {reply:?}"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_leader_moves_to_each_broker_while_a_producer_writes() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let cluster = cluster().await;
        let admins = admins(&cluster).await;
        let mut client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
        let mut reader = client.reader(false).await;
        let group = group(&admins[0], 0).await;
        let mut wave = 0;
        for _ in 0..4 {
            let from = leader(&cluster, &admins, group).await;
            let to = (from + 1) % 3;
            let move_to = |to| Request::MoveLeader {
                group,
                to: cluster.node(to),
            };
            // Only the leader hands a partition over, and to another copy.
            refused(&ask(&admins[to], move_to(from)).await, "does not lead");
            refused(&ask(&admins[from], move_to(from)).await, "no other copy");
            let stranger = Request::MoveLeader {
                group,
                to: NodeId::from_bytes([9; 16]),
            };
            refused(&ask(&admins[from], stranger).await, "no other copy");
            let positions = client.positions();
            let mut pending = client.queue_varied(wave).await;
            // What the log holds may still be on its way to the target.
            let reply = ask(&admins[from], move_to(to)).await;
            assert_eq!(reply, Reply::LeaderMoving);
            pending.extend(client.queue_varied(wave + 1).await);
            wave += 2;
            client.confirm(pending).await;
            client.read(&mut reader, positions).await;
            assert_eq!(leader(&cluster, &admins, group).await, to);
        }
        let unknown = Request::MoveLeader {
            group: GroupId::from_bytes([7; 16]),
            to: cluster.node(0),
        };
        refused(&ask(&admins[0], unknown).await, "no such partition");
        // Each of them led for the first time since it started, and served its
        // writers from the moment it told them so.
        assert_eq!(totals().get(Event::SdkAdmissionRefusal), 0);
        reader.close().await.unwrap();
        client.replay().await;
        client.close().await;
        for admin in admins {
            admin.close().await;
        }
        cluster.shutdown().await;
    })
    .await
    .expect("moving a leader made no bounded progress");
}

/// The target must have everything first. Until it does, writes wait; when
/// that takes too long, the leader goes on.
#[tokio::test(flavor = "current_thread")]
async fn a_leader_stays_when_the_target_does_not_catch_up() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let cluster = cluster().await;
        let admins = admins(&cluster).await;
        let mut client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
        let group = group(&admins[0], 0).await;
        let from = leader(&cluster, &admins, group).await;
        let to = (from + 1) % 3;
        let request = Request::MoveLeader {
            group,
            to: cluster.node(to),
        };
        let view = status(&admins[from], group).await.view;
        cluster.controls[to].hold_completions(true);
        // The two others confirm this.
        let pending = client.queue(0).await;
        client.confirm(pending).await;
        let reply = ask(&admins[from], request.clone()).await;
        assert_eq!(reply, Reply::LeaderMoving);
        refused(&ask(&admins[from], request).await, "handed over already");
        let pending = client.queue(1).await;
        client.confirm(pending).await;
        let status = status(&admins[from], group).await;
        assert_eq!((status.view, status.ready), (view, true));
        let Reply::Logs(logs) = ask(&admins[from], Request::Logs).await else {
            panic!("no logs");
        };
        let told = "orders/0: keeps its leader: ";
        assert!(logs.iter().any(|entry| entry.message.starts_with(told)));
        cluster.controls[to].hold_completions(false);
        client.replay().await;
        client.close().await;
        for admin in admins {
            admin.close().await;
        }
        cluster.shutdown().await;
    })
    .await
    .expect("a refused move made no bounded progress");
}

/// The source of an expansion makes the catalog topic, still empty, and leads
/// it alone. An operator who spreads the leaders before a newcomer has its copy
/// must not take it from the source: nobody else could lead it, and nobody
/// would again.
#[tokio::test(flavor = "current_thread")]
async fn the_source_of_an_expansion_keeps_the_catalog_until_it_is_copied() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = broker::Cluster::new(DeploymentMode::Single).await;
        let configs = cluster.expansion_with(|config| {
            config.runtime_topics = Some(class());
            for (name, broker) in &mut config.brokers {
                broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
            }
        });
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded_cut(configs, image, true).await;
        // The newcomers get links and cannot finish a copy.
        for index in [1, 2] {
            cluster.controls[index].hold_completions(true);
        }
        cluster.isolate(0, false);

        let admins = admins(&cluster).await;
        let topic = ozzy_config::catalog_topic_id(cluster.configs[0].0.identity.cluster);
        let (catalog, _) = ozzy_config::runtime_partition_ids(topic, 0);
        let catalog = GroupId::from_bytes(*catalog.as_bytes());
        for to in [1, 2] {
            let request = Request::MoveLeader {
                group: catalog,
                to: cluster.node(to),
            };
            let reply = loop {
                let reply = ask(&admins[0], request.clone()).await;
                let Reply::Refused(error) = &reply else {
                    break reply;
                };
                // The shard has the copy and its links a little later.
                let early = ["no such partition", "does not lead", "not connected"];
                if !early.iter().any(|early| error.message.contains(early)) {
                    break reply;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            refused(&reply, "still copy the partition");
        }

        for index in [1, 2] {
            cluster.controls[index].hold_completions(false);
        }
        let created = cluster.brokers[0].create_topic(&spec(1, "created")).await;
        assert_eq!(created, Ok(()));
        move_leader(&cluster, &admins, catalog, 1).await;
        for admin in admins {
            admin.close().await;
        }
        cluster.shutdown().await;
    })
    .await
    .expect("the catalog of an expansion made no bounded progress");
}

/// A broker about to stop hands over all it leads, the catalog too, and so
/// does the next one. The last has nobody to hand them to and does not wait.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_that_leaves_hands_over_what_it_leads() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = broker::Cluster::configured(DeploymentMode::Three, None, |config| {
            config.runtime_topics = Some(class());
            for (name, broker) in &mut config.brokers {
                broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
            }
        })
        .await;
        for broker in &cluster.brokers {
            broker.ready().await.unwrap();
        }
        let admins = admins(&cluster).await;
        let mut client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
        let orders = group(&admins[0], 0).await;
        let topic = ozzy_config::catalog_topic_id(cluster.configs[0].0.identity.cluster);
        let (catalog, _) = ozzy_config::runtime_partition_ids(topic, 0);
        let catalog = GroupId::from_bytes(*catalog.as_bytes());
        move_leader(&cluster, &admins, orders, 2).await;

        let mut pending = client.queue_varied(0).await;
        assert_eq!(cluster.brokers[2].leave().await, 0);
        pending.extend(client.queue_varied(1).await);
        client.confirm(pending).await;
        // It still runs, as a follower that knows who serves.
        for group in [orders, catalog] {
            let status = status(&admins[2], group).await;
            assert!(status.ready && status.leader.is_some_and(|it| it != cluster.node(2)));
        }

        // With one broker gone, the only other one takes it all.
        let next = leader(&cluster, &admins, orders).await;
        let last = 1 - next;
        cluster.stop(2).await;
        assert_eq!(cluster.brokers[next].leave().await, 0);
        assert_eq!(leader(&cluster, &admins[..2], orders).await, last);
        client.replay().await;
        client.close().await;
        cluster.stop(next).await;
        cluster.brokers[0].leave().await;
        for admin in admins {
            admin.close().await;
        }
        cluster.shutdown().await;
    })
    .await
    .expect("leaving brokers made no bounded progress");
}
