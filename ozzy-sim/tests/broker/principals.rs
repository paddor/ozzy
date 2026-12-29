//! Principals set and removed through the admin endpoints, in single and
//! three mode: every broker derives them from the catalog, and clients of
//! the SDK get exactly their rights.

use super::runtime_topics::{read, spec, write};
use super::*;
use bytes::Bytes;
use ozzy::admin::{Admin, Principal, PrincipalRow, PublicKey, RefusalKind, Reply, Request};
use ozzy_broker::CreateError;
use ozzy_proto::{ConsumerMemberId, MessageId, NodeId, handshake, nack};
use ozzy_runtime::replicated::{
    BrokerLinkError, BrokerLinks, BrokerLinksConfig, GroupReader, GroupReaderConfig, ReaderStart,
    RecordInput, RetryPolicy, SharedTopicWriter, SharedTopicWriterConfig, TopicReader,
    TopicReaderConfig, TopicReaderError,
};

pub(super) fn key(byte: u8) -> PublicKey {
    PublicKey::from_bytes([byte; 32]).unwrap()
}

/// Brokers with keys 1 to 3 and an administrator with key 9. The deployment
/// has no `[runtime_topics]`.
pub(super) async fn cluster(mode: DeploymentMode) -> broker::Cluster {
    cluster_on(mode, None).await
}

/// Why a broker lists no principals.
const CUT_OFF: &str = "this broker reaches no other";

/// As `cluster`, on manual broker time with `clock`.
pub(super) async fn cluster_on(mode: DeploymentMode, clock: Option<SdkClock>) -> broker::Cluster {
    let cluster = broker::Cluster::configured(mode, clock, |config| {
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

/// Ask broker `index` on its admin endpoint, as the administrator.
pub(super) async fn ask(cluster: &broker::Cluster, index: usize, request: Request) -> Reply {
    let checked = &cluster.configs[index].0;
    let endpoint = checked.local_broker().unwrap().endpoints.admin.clone();
    ask_as(cluster, &endpoint.unwrap(), 9, request).await
}

/// Ask on the admin endpoint `endpoint` as the holder of key `byte`.
async fn ask_as(cluster: &broker::Cluster, endpoint: &str, byte: u8, request: Request) -> Reply {
    let node = key(byte).fresh_node_id();
    let admin = Admin::connect_as(cluster.runtime.context(), endpoint, node)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let reply = admin.ask(&request, deadline).await.unwrap();
    admin.close().await;
    reply
}

/// The principals broker `index` lists, once it reaches another broker.
pub(super) async fn listed(cluster: &broker::Cluster, index: usize) -> Vec<PrincipalRow> {
    loop {
        match ask(cluster, index, Request::Principals).await {
            Reply::Principals(rows) => return rows,
            Reply::Refused(error) if error.message.contains(CUT_OFF) => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            other => panic!("no principals: {other:?}"),
        }
    }
}

/// Wait until every running broker lists exactly `rows`.
pub(super) async fn settled(cluster: &broker::Cluster, rows: &[PrincipalRow]) {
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

pub(super) fn set(principal: Principal, replaces: Option<u64>) -> Request {
    Request::SetPrincipal {
        principal,
        replaces,
    }
}

fn refused(reply: &Reply, reason: &str) {
    assert!(
        matches!(reply, Reply::Refused(error) if error.message.contains(reason)),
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
/// An administrator starts over with a reset.
#[tokio::test(flavor = "current_thread")]
async fn an_unreadable_entry_locks_the_principals_out() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster(DeploymentMode::Single).await;
        let reply = ask(&cluster, 0, set(billing(&[4]), None)).await;
        assert_eq!(reply, Reply::PrincipalSet);
        // Only a broker may write to the catalog.
        let links = links(&cluster, 1).await;
        write(&links, ozzy_config::CATALOG_TOPIC, 0, 1).await;
        links.shutdown().await.unwrap();
        while !matches!(
            ask(&cluster, 0, Request::Principals).await,
            Reply::Refused(error) if error.message.contains("entry 1 is unreadable")
        ) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let image = cluster.stop(0).await;
        cluster.restore_clean(0, image).await;
        let reply = ask(&cluster, 0, set(billing(&[5]), Some(0))).await;
        refused(&reply, "entry 1 is unreadable");

        // A reset is the way out. It holds after a restart too.
        let reset = ask(&cluster, 0, Request::ResetPrincipals).await;
        assert_eq!(reset, Reply::PrincipalsReset);
        assert_eq!(listed(&cluster, 0).await, []);
        let reply = ask(&cluster, 0, set(billing(&[5]), None)).await;
        assert_eq!(reply, Reply::PrincipalSet);
        let rows = listed(&cluster, 0).await;
        let image = cluster.stop(0).await;
        cluster.restore_clean(0, image).await;
        settled(&cluster, &rows).await;
        cluster.shutdown().await;
    })
    .await
    .expect("an unreadable entry made no bounded progress");
}

/// Links of the holder of key `byte` to every broker.
pub(super) async fn links(cluster: &broker::Cluster, byte: u8) -> BrokerLinks {
    connect(cluster, byte, |_| true).await
}

/// Links of the holder of key `byte` to the brokers at the `to` indexes.
pub(super) async fn connect(
    cluster: &broker::Cluster,
    byte: u8,
    to: impl Fn(usize) -> bool,
) -> BrokerLinks {
    let mut config = links_config(cluster, byte);
    let node = |index: usize| {
        let id = cluster.configs[index].1.broker;
        NodeId::from_bytes(*id.as_bytes())
    };
    let brokers = (0..cluster.configs.len()).filter(|&index| to(index));
    let wanted: Vec<_> = brokers.map(node).collect();
    config
        .brokers
        .retain(|broker| wanted.contains(&broker.node));
    BrokerLinks::connect(&cluster.runtime, config)
        .await
        .unwrap()
}

/// Links of the holder of key `byte` for one member of consumer groups.
pub(super) async fn member(cluster: &broker::Cluster, byte: u8) -> BrokerLinks {
    let mut config = links_config(cluster, byte);
    let limits = ozzy_sim::client::DATA_LIMITS;
    config.parameters = handshake::Parameters::group(limits, handshake::CONSUMER).unwrap();
    config.parameters.capabilities |= handshake::OWNER_ROUTING | handshake::OWNER_READ;
    config.append = None;
    BrokerLinks::connect(&cluster.runtime, config)
        .await
        .unwrap()
}

fn links_config(cluster: &broker::Cluster, byte: u8) -> BrokerLinksConfig {
    let limits = ozzy_sim::client::DATA_LIMITS;
    let checked = &cluster.configs[0].0;
    let mut config = ozzy_sim::client::links_config(checked, 8, SdkClock::default(), limits);
    config.local = key(byte).fresh_node_id();
    // Brokers do not answer strangers at all; do not wait long for it.
    config.request_timeout = Duration::from_millis(500);
    config
}

/// Set `principal` in place of what the brokers hold under its name.
pub(super) async fn give(cluster: &broker::Cluster, principal: Principal) {
    let rows = listed(cluster, 0).await;
    let current = rows.iter().find(|row| row.principal.name == principal.name);
    let version = current.map(|row| row.version);
    let reply = ask(cluster, 0, set(principal, version)).await;
    assert_eq!(reply, Reply::PrincipalSet);
    let rows = listed(cluster, 0).await;
    settled(cluster, &rows).await;
}

/// The principal `tool` with key `byte`, and what it may read and write.
pub(super) fn tool(byte: u8, read: &[&str], write: &[&str]) -> Principal {
    let patterns = |names: &[&str]| names.iter().map(|name| name.parse().unwrap()).collect();
    Principal {
        name: format!("tool-{byte}"),
        keys: vec![key(byte)],
        read: patterns(read),
        write: patterns(write),
        ..Principal::default()
    }
}

/// Whether the brokers refused for want of a right.
fn unauthorized(error: &BrokerLinkError) -> bool {
    matches!(
        error,
        BrokerLinkError::Rejected {
            code: nack::code::UNAUTHORIZED,
            retry: nack::RetryClass::Permanent,
            ..
        }
    )
}

/// Whether a lookup of `topic` was refused for want of a right.
async fn hidden(links: &BrokerLinks, topic: &str) -> bool {
    links
        .topic(topic)
        .await
        .is_err_and(|error| unauthorized(&error))
}

async fn reader(links: &BrokerLinks) -> TopicReader {
    let config = TopicReaderConfig {
        start: ReaderStart::Earliest,
        ..TopicReaderConfig::default()
    };
    TopicReader::open(links.clone(), "orders", config)
        .await
        .unwrap()
}

/// Whether the brokers refused to give `links` records of `orders`.
pub(super) async fn may_not_read(links: &BrokerLinks) -> bool {
    let refused = reader(links).await.next().await.unwrap_err();
    matches!(&refused, TopicReaderError::Broker(error) if unauthorized(error))
}

/// Whether the brokers refused to take a record of `links` for `orders`.
async fn may_not_write(links: &BrokerLinks) -> bool {
    let config = SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS);
    let writer = SharedTopicWriter::open(links, "orders", config, RetryPolicy::default());
    let mut writer = writer.await.unwrap();
    let body = Bytes::from_static(b"refused");
    let record = RecordInput::single(MessageId::from_bytes([9; 16]), body);
    let pending = writer.send(record, Some(&[1])).await.unwrap();
    let refused = format!("{:?}", pending.confirmed().await.unwrap_err());
    refused.contains("Rejected { code: 3, retry: Permanent")
}

/// Clients of the SDK meet the rights an administrator gives them, and each
/// change of those reaches them while they are connected.
#[tokio::test(flavor = "current_thread")]
async fn clients_do_what_their_rights_allow() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster(mode).await;
            let client = links(&cluster, 5).await;
            // Brokers do not answer a key they do not know.
            let unknown = client.topic("orders").await;
            assert!(matches!(unknown, Err(BrokerLinkError::Timeout)));

            give(&cluster, tool(5, &[], &["orders"])).await;
            assert_eq!(write(&client, "orders", 0, 8).await.len(), 8);
            assert!(may_not_read(&client).await);
            // It cannot tell what there is besides.
            for topic in ["missing", ozzy_config::CATALOG_TOPIC] {
                assert!(hidden(&client, topic).await, "{topic}");
            }

            give(&cluster, tool(5, &["ord*"], &[])).await;
            assert_eq!(read(&client, "orders", 8).await.len(), 8);
            assert!(may_not_write(&client).await);
            client.shutdown().await.unwrap();

            // Administrators need nobody to give them rights.
            let admin = links(&cluster, 9).await;
            write(&admin, "orders", 1, 8).await;
            assert_eq!(read(&admin, "orders", 16).await.len(), 16);
            assert!(hidden(&admin, ozzy_config::CATALOG_TOPIC).await);
            admin.shutdown().await.unwrap();
            cluster.shutdown().await;
        }
    })
    .await
    .expect("clients with rights made no bounded progress");
}

/// Whoever reads a topic joins its groups. Deleting one is for managers, who
/// need not read.
#[tokio::test(flavor = "current_thread")]
async fn deleting_a_group_needs_more_than_reading() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let cluster = cluster(DeploymentMode::Three).await;
        give(&cluster, tool(5, &["orders"], &[])).await;
        let manager = Principal {
            manage: vec!["orders".parse().unwrap()],
            ..tool(6, &[], &[])
        };
        give(&cluster, manager).await;
        let admin = links(&cluster, 9).await;
        write(&admin, "orders", 0, 8).await;
        admin.shutdown().await.unwrap();

        let (member, manager) = (member(&cluster, 5).await, member(&cluster, 6).await);
        let config = GroupReaderConfig::new(ConsumerMemberId::new());
        let mut reader = GroupReader::open(member.clone(), "orders", "workers", config)
            .await
            .unwrap();
        for _ in 0..8 {
            let record = reader.next().await.unwrap();
            drop(reader.acknowledge(record.token).unwrap());
        }
        reader.close().await.unwrap();
        let refused = member.delete_group("orders", "workers").await.unwrap_err();
        assert!(unauthorized(&refused), "{refused:?}");
        let group = member.inspect_group("orders", "workers").await.unwrap();
        let deleted = manager.delete_group("orders", "workers").await.unwrap();
        assert_eq!(deleted, Some(group.unwrap().group));
        assert!(may_not_read(&manager).await);
        member.shutdown().await.unwrap();
        manager.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("a group with rights made no bounded progress");
}

/// A reader that gets every record live sees none written after its key was
/// revoked.
#[tokio::test(flavor = "current_thread")]
async fn a_revoked_reader_gets_no_further_record() {
    tokio::time::timeout(Duration::from_secs(60), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster(mode).await;
            give(&cluster, tool(5, &["orders"], &[])).await;
            let (revoked, admin) = (links(&cluster, 5).await, links(&cluster, 9).await);
            let mut reader = reader(&revoked).await;
            write(&admin, "orders", 0, 16).await;
            for _ in 0..16 {
                reader.next().await.unwrap();
            }

            let rows = listed(&cluster, 0).await;
            let remove = Request::RemovePrincipal {
                name: rows[0].principal.name.clone(),
                replaces: rows[0].version,
            };
            assert_eq!(ask(&cluster, 0, remove).await, Reply::PrincipalRemoved);
            settled(&cluster, &[]).await;
            write(&admin, "orders", 1, 16).await;
            // Nothing arrives, or the reader fails.
            let late = tokio::time::timeout(Duration::from_secs(1), reader.next()).await;
            assert!(!matches!(late, Ok(Ok(_))), "a revoked reader got a record");
            assert!(revoked.topic("orders").await.is_err());
            admin.shutdown().await.unwrap();
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a revocation made no bounded progress");
}

/// A key revoked while a broker was down opens nothing on that broker when
/// it is back, not even before it caught up with the catalog.
#[tokio::test(flavor = "current_thread")]
async fn a_returning_broker_admits_nobody_revoked_meanwhile() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        give(&cluster, tool(5, &["orders"], &[])).await;
        let before = connect(&cluster, 5, |index| index == 2).await;
        assert!(before.topic("orders").await.is_ok());
        before.shutdown().await.unwrap();

        let image = cluster.stop(2).await;
        let rows = listed(&cluster, 0).await;
        let remove = Request::RemovePrincipal {
            name: rows[0].principal.name.clone(),
            replaces: rows[0].version,
        };
        assert_eq!(ask(&cluster, 0, remove).await, Reply::PrincipalRemoved);
        let client = connect(&cluster, 5, |index| index == 2).await;
        cluster.restore_clean(2, image).await;
        let mut lookups = 0;
        let caught_up = settled(&cluster, &[]);
        let trying = async {
            loop {
                assert!(client.topic("orders").await.is_err());
                lookups += 1;
            }
        };
        tokio::select! {
            () = caught_up => {}
            () = trying => {}
        }
        assert!(client.topic("orders").await.is_err());
        // An administrator is known from the start.
        let admin = connect(&cluster, 9, |index| index == 2).await;
        assert!(admin.topic("orders").await.is_ok());
        admin.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("a returning broker made no bounded progress");
}

/// Nobody signs users in from a list no change can reach.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_that_reaches_no_other_lists_no_principals() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        give(&cluster, tool(5, &["orders"], &[])).await;
        let rows = listed(&cluster, 0).await;
        let _gone = cluster.stop(2).await;
        let image = cluster.stop(1).await;
        let refusal = loop {
            match ask(&cluster, 0, Request::Principals).await {
                Reply::Principals(_) => tokio::time::sleep(Duration::from_millis(1)).await,
                other => break other,
            }
        };
        refused(&refusal, CUT_OFF);
        cluster.restore_clean(1, image).await;
        assert_eq!(listed(&cluster, 0).await, rows);
        cluster.shutdown().await;
    })
    .await
    .expect("a broker cut off from the others made no bounded progress");
}

/// The admin endpoint answers a principal as far as its rights go.
#[tokio::test(flavor = "current_thread")]
async fn the_admin_endpoint_checks_rights() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let cluster = cluster(DeploymentMode::Three).await;
        let manager = Principal {
            manage: vec!["orders".parse().unwrap()],
            ..tool(5, &[], &[])
        };
        let observer = Principal {
            observe: true,
            ..tool(6, &[], &[])
        };
        give(&cluster, manager).await;
        give(&cluster, observer).await;
        let endpoint = cluster.configs[0].0.local_broker().unwrap();
        let endpoint = endpoint.endpoints.admin.clone().unwrap();
        let delete = |topic: &str| Request::DeleteGroup {
            topic: topic.into(),
            name: "readers".into(),
        };
        let refusal = Reply::refused(RefusalKind::NotAllowed, "not allowed");
        for (byte, request, allowed) in [
            (5, Request::Topics, false),
            (5, delete("orders"), true),
            (5, delete("invoices"), false),
            (5, Request::Principals, false),
            (6, Request::Topics, true),
            (6, delete("orders"), false),
            (6, Request::Principals, false),
            (7, Request::Topics, false),
            // Brokers trust each other, but principals are for administrators.
            (1, Request::Topics, true),
            (1, Request::Principals, false),
        ] {
            let reply = ask_as(&cluster, &endpoint, byte, request.clone()).await;
            assert_eq!(reply != refusal, allowed, "{byte} {request:?}: {reply:?}");
        }
        cluster.shutdown().await;
    })
    .await
    .expect("the admin endpoint made no bounded progress");
}
