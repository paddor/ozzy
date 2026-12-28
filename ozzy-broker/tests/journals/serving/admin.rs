//! The admin endpoint answers broker, counter, partition, and connection
//! requests, and resets and deletes consumer groups.

use super::*;
use crate::admin_client::AdminClient;
use ozzy_proto::{
    ConsumerMemberId, Offset,
    admin::{self, RefusalKind, Reply, Request},
    group::Start,
};
use ozzy_runtime::replicated::{GroupReader, GroupReaderConfig};
use std::{collections::BTreeSet, num::NonZeroU64};

async fn assert_counters(client: &mut AdminClient) {
    let Reply::Counters(counters) = client.ask(Request::Counters).await else {
        panic!("counters reply expected");
    };
    assert!(counters.events.iter().any(|(name, _)| name == "shard_turn"));
    assert_eq!(counters.totals.len(), counters.events.len());
    assert!(
        counters
            .threads
            .iter()
            .any(|(name, _)| name.starts_with("ozzy/shard/"))
    );
    assert_eq!(counters.threads.last().unwrap().0, "exited");
}

/// Every shard answers, and every partition has a configured leader once the
/// brokers serve. Leaders report both followers' acknowledgments. An idle
/// journal answers with its committed state; a busy one is asked again.
async fn assert_partitions(client: &mut AdminClient, broker: &admin::Broker) {
    let groups = broker
        .partitions
        .iter()
        .map(|partition| partition.group)
        .collect::<BTreeSet<_>>();
    let members = broker.brokers.iter().map(|(_, id)| *id).collect::<Vec<_>>();
    let partitions = loop {
        let Reply::Partitions(partitions) = client.ask(Request::Partitions).await else {
            panic!("partitions reply expected");
        };
        if partitions.rows.iter().all(|row| row.log.is_some()) {
            break partitions;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    assert_eq!(partitions.missing_shards, 0);
    assert_eq!(
        partitions
            .rows
            .iter()
            .map(|row| row.group)
            .collect::<BTreeSet<_>>(),
        groups
    );
    for row in &partitions.rows {
        assert_eq!(row.state, admin::PartitionState::Normal);
        assert!(row.leader.is_some_and(|leader| members.contains(&leader)));
        assert!(row.durable <= row.written && row.written <= row.accepted);
        let followers = row
            .followers
            .iter()
            .map(|(id, _)| *id)
            .collect::<BTreeSet<_>>();
        if row.leader == Some(broker.id) {
            let others = members.iter().copied().filter(|id| *id != broker.id);
            assert_eq!(followers, others.collect());
        } else {
            assert!(followers.is_empty());
        }
        let log = row.log.as_ref().unwrap();
        assert_eq!((log.first_offset, log.next_offset), (0, 0));
        assert_eq!(
            (log.retention_age_millis, log.retention_bytes),
            (NonZeroU64::new(3_600_000), None)
        );
        assert_eq!(log.policy_revision, 1);
        assert!(log.segments >= 1 && log.segment_bytes > 0, "{log:?}");
        assert_eq!(
            (log.dedup_entries, log.dedup_limit),
            (0, NonZeroU64::new(1024))
        );
    }
}

/// Links to both other brokers come up; no client is connected.
async fn assert_connections(client: &mut AdminClient, broker: &admin::Broker) {
    let others = broker
        .brokers
        .iter()
        .map(|(_, id)| *id)
        .filter(|id| *id != broker.id)
        .collect::<Vec<_>>();
    loop {
        let Reply::Connections(connections) = client.ask(Request::Connections).await else {
            panic!("connections reply expected");
        };
        assert_eq!(connections.clients, 0);
        let ids = connections.brokers.iter().map(|(id, _)| *id);
        assert!(ids.eq(others.iter().copied()));
        if connections.brokers.iter().all(|(_, up)| *up) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_endpoint_reports_broker_counters_partitions_and_links() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = std::path::PathBuf::from(format!("/ozzy-simulation-{}", Uuid::now_v7()));
        let runtime = WriterRuntime::new().unwrap();
        let deployment = deployment_with(&root, DeploymentMode::Three, 4, |config| {
            for (name, broker) in &mut config.brokers {
                broker.endpoints.admin = Some(format!("inproc://admin-test-{name}"));
            }
            let orders = config.topics.get_mut("orders").unwrap();
            orders.retention.max_age_secs = Some(3600);
            orders.deduplication = Some(ozzy_config::TopicDeduplication {
                window_millis: 60_000,
                max_entries: 1024,
                max_bytes: 4 * 1024 * 1024,
            });
        });
        let shards = deployment
            .iter()
            .map(|(checked, _)| (checked.plan.name.clone(), checked.plan.shards.len() as u32))
            .collect::<Vec<_>>();
        let brokers = Box::pin(ozzy_sim::broker::start_brokers(&runtime, deployment, false)).await;
        for broker in &brokers {
            broker.ready().await.unwrap();
        }
        // The fixture gives later brokers more shards, with sparse IDs.
        for (index, (name, shards)) in shards.iter().enumerate() {
            let endpoint = format!("inproc://admin-test-{name}");
            let mut client = AdminClient::connect(runtime.context(), &endpoint).await;
            let Reply::Broker(broker) = client.ask(Request::Broker).await else {
                panic!("broker reply expected");
            };
            assert_eq!(client.broker(), Some(broker.id));
            assert_eq!(&broker.name, name);
            assert_eq!(broker.brokers.len(), 3);
            assert_eq!(broker.partitions.len(), 4);
            assert_eq!(broker.shards, *shards);
            assert_partitions(&mut client, &broker).await;
            assert_connections(&mut client, &broker).await;
            if index == 0 {
                assert_counters(&mut client).await;
                let mut unknown = admin::encode_request(9, &Request::Broker).unwrap();
                unknown[0] = 0x7f;
                assert_eq!(
                    client.ask_raw(unknown).await,
                    Reply::refused(RefusalKind::Invalid, "unknown request")
                );
            }
            client.close().await;
        }
        for broker in brokers {
            broker.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}

/// The admin owner logs what an operator does; the recent log has it.
async fn assert_logged(client: &mut AdminClient, message: &str) {
    let Reply::Logs(logs) = client.ask(Request::Logs).await else {
        panic!("logs reply expected");
    };
    assert!(
        logs.iter()
            .any(|entry| entry.message == message && entry.thread == "ozzy/admin"),
        "{logs:?}"
    );
}

/// Any broker resets and deletes a group, wherever its partitions lead: the admin
/// owner routes through its own client link.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_endpoint_resets_and_deletes_a_consumer_group() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let root = std::path::PathBuf::from(format!("/ozzy-simulation-{}", Uuid::now_v7()));
        let runtime = WriterRuntime::new().unwrap();
        let deployment = deployment_with(&root, DeploymentMode::Three, 4, |config| {
            for (name, broker) in &mut config.brokers {
                broker.endpoints.admin = Some(format!("inproc://admin-delete-{name}"));
            }
        });
        let checked = deployment[0].0.clone();
        let last = deployment[2].0.plan.name.clone();
        let brokers = Box::pin(ozzy_sim::broker::start_brokers(&runtime, deployment, false)).await;
        for broker in &brokers {
            broker.ready().await.unwrap();
        }
        let mut writer = ozzy_sim::client::Client::open_with_runtime(&checked, &runtime).await;
        let pending = writer.queue(0).await;
        writer.confirm(pending).await;
        let links = writer.group_links().await;
        let config = GroupReaderConfig::new(ConsumerMemberId::new());
        let mut reader = GroupReader::open(links.clone(), "orders", "workers", config)
            .await
            .unwrap();
        let record = reader.next().await.unwrap();
        drop(reader.acknowledge(record.token).unwrap());
        reader.close().await.unwrap();
        let inspection = links.inspect_group("orders", "workers").await.unwrap();
        let group = inspection.unwrap().group;

        let endpoint = format!("inproc://admin-delete-{last}");
        let mut client = AdminClient::connect(runtime.context(), &endpoint).await;
        let delete = |topic: &str| Request::DeleteGroup {
            topic: topic.into(),
            name: "workers".into(),
        };
        let reset = |name: &str| Request::ResetGroup {
            topic: "orders".into(),
            name: name.into(),
            partition: None,
            to: Start::Offset(Offset::new(1)),
        };
        let offsets = (0..4).map(|partition| (partition, Offset::new(1)));
        assert_eq!(
            client.ask(reset("workers")).await,
            Reply::GroupReset(Some(offsets.collect()))
        );
        assert_eq!(client.ask(reset("others")).await, Reply::GroupReset(None));
        assert_logged(
            &mut client,
            "admin reset consumer group orders/workers to offsets 0:1, 1:1, 2:1, 3:1",
        )
        .await;
        assert_eq!(
            client.ask(delete("orders")).await,
            Reply::GroupDeleted(Some(group))
        );
        assert_eq!(
            links.inspect_group("orders", "workers").await.unwrap(),
            None
        );
        assert_eq!(
            client.ask(delete("orders")).await,
            Reply::GroupDeleted(None)
        );
        assert!(matches!(
            client.ask(delete("missing")).await,
            Reply::Refused(_)
        ));
        let deleted = format!("admin deleted consumer group orders/workers ({group})");
        assert_logged(&mut client, &deleted).await;
        client.close().await;
        links.shutdown().await.unwrap();
        writer.close().await;
        for broker in brokers {
            broker.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}

/// Ask every admin endpoint for its topics until each lists `name` in
/// `state`, or not at all for `None`.
async fn assert_topic(clients: &mut [AdminClient], name: &str, state: Option<admin::TopicState>) {
    for client in clients {
        loop {
            let Reply::Topics(topics) = client.ask(Request::Topics).await else {
                panic!("topics reply expected");
            };
            let row = topics.rows.iter().find(|row| row.name == name);
            if row.map(|row| row.state) == state {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// A topic created over one broker's admin endpoint serves on every
/// broker. It has more partitions than the configured topics: a group on
/// it is deleted over another broker's endpoint, and so is the topic.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admin_endpoint_creates_and_deletes_a_topic_with_a_group() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let root = std::path::PathBuf::from(format!("/ozzy-simulation-{}", Uuid::now_v7()));
        let runtime = WriterRuntime::new().unwrap();
        let deployment = deployment_with(&root, DeploymentMode::Three, 2, |config| {
            config.runtime_topics = Some(ozzy_config::TopicClass {
                max_topics: 1,
                max_partitions: 6,
                segment_bytes: 4 * 1024 * 1024,
                max_append_bytes: 64 * 1024,
                deduplication: None,
            });
            for (name, broker) in &mut config.brokers {
                broker.endpoints.admin = Some(format!("inproc://admin-topic-{name}"));
            }
        });
        let checked = deployment[0].0.clone();
        let names: Vec<_> = (deployment.iter())
            .map(|(checked, _)| checked.plan.name.clone())
            .collect();
        let brokers = Box::pin(ozzy_sim::broker::start_brokers(&runtime, deployment, false)).await;
        for broker in &brokers {
            broker.ready().await.unwrap();
        }
        let mut clients = Vec::new();
        for name in &names {
            let endpoint = format!("inproc://admin-topic-{name}");
            clients.push(AdminClient::connect(runtime.context(), &endpoint).await);
        }
        let events = admin::NewTopic {
            name: "events".into(),
            partitions: 6,
            policy: admin::TopicPolicy::default(),
        };
        let create = Request::CreateTopic(events);
        let Reply::TopicCreated(topic) = clients[0].ask(create.clone()).await else {
            panic!("a created topic expected");
        };
        assert_topic(&mut clients, "events", Some(admin::TopicState::Ready)).await;
        // The name is taken, and the class is full.
        assert!(matches!(clients[1].ask(create).await, Reply::Refused(_)));

        let limits = ozzy_sim::client::DATA_LIMITS;
        let clock = ozzy_runtime::replicated::SdkClock::default();
        let config = ozzy_sim::client::links_config(&checked, 8, clock, limits);
        let mut member = config.clone();
        let links = BrokerLinks::connect(&runtime, config).await.unwrap();
        let mut writer = SharedTopicWriter::open(
            &links,
            "events",
            SharedTopicWriterConfig::new(limits),
            RetryPolicy::default(),
        )
        .await
        .unwrap();
        let record = RecordInput::single(MessageId::from_bytes([7; 16]), "event".into());
        let pending = writer.send(record, None).await.unwrap();
        pending.confirmed().await.unwrap();
        writer.close().await.unwrap();
        links.shutdown().await.unwrap();
        // A group member links as a consumer of its own.
        member.local = NodeId::from_bytes(*Uuid::now_v7().as_bytes());
        member.parameters = handshake::Parameters::group(limits, handshake::CONSUMER).unwrap();
        member.parameters.capabilities |= handshake::OWNER_ROUTING;
        member.append = None;
        let links = BrokerLinks::connect(&runtime, member).await.unwrap();
        let member = GroupReaderConfig::new(ConsumerMemberId::new());
        let mut reader = GroupReader::open(links.clone(), "events", "workers", member)
            .await
            .unwrap();
        let record = reader.next().await.unwrap();
        drop(reader.acknowledge(record.token).unwrap());
        reader.close().await.unwrap();
        let inspection = links.inspect_group("events", "workers").await.unwrap();
        let group = inspection.unwrap().group;

        let delete = Request::DeleteGroup {
            topic: "events".into(),
            name: "workers".into(),
        };
        assert_eq!(
            clients[2].ask(delete).await,
            Reply::GroupDeleted(Some(group))
        );
        assert_eq!(
            clients[2].ask(Request::DeleteTopic(topic)).await,
            Reply::TopicDeleted { live: true }
        );
        assert_topic(&mut clients, "events", None).await;
        assert_eq!(
            clients[1].ask(Request::DeleteTopic(topic)).await,
            Reply::TopicDeleted { live: false }
        );
        assert!(links.topic("events").await.is_err());
        let unknown = ozzy_proto::TopicId::from_bytes([9; 16]);
        assert!(matches!(
            clients[1].ask(Request::DeleteTopic(unknown)).await,
            Reply::Refused(_)
        ));
        links.shutdown().await.unwrap();
        for client in clients {
            client.close().await;
        }
        for broker in brokers {
            broker.shutdown().await.unwrap();
        }
    })
    .await
    .unwrap();
}
