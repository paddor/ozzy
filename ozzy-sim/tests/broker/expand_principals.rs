//! The catalog topic of a single broker that expands into three: the
//! newcomers take the principals from the source and from nobody else.

use super::principals::{
    ask, cluster_on, give, key, links, listed, may_not_read, set, settled, tool,
};
use super::runtime_topics::{read, write};
use super::*;
use ozzy::admin::{PrincipalRow, Reply, Request};
use ozzy_broker::CheckedConfig;
use ozzy_config::{BrokerIdentity, LogRecord};
use ozzy_io::simulation::Image;

/// The single broker of `cluster` with two newcomers, which have keys 2
/// and 3.
fn expansion(cluster: &broker::Cluster) -> Vec<(CheckedConfig, BrokerIdentity)> {
    cluster.expansion_with(|config| {
        let source = config.cluster.expanded_from.clone();
        let newcomers =
            (config.brokers.iter_mut()).filter(|(name, _)| Some(*name) != source.as_ref());
        for (byte, (name, broker)) in (2..).zip(newcomers) {
            broker.public_key = Some(key(byte));
            broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
        }
    })
}

/// A single broker that a reader and a writer use. A third principal came
/// and went.
async fn single(clock: Option<SdkClock>) -> (broker::Cluster, Vec<PrincipalRow>) {
    let cluster = cluster_on(DeploymentMode::Single, clock).await;
    give(&cluster, tool(5, &["orders"], &[])).await;
    give(&cluster, tool(6, &[], &["orders"])).await;
    give(&cluster, tool(7, &["orders"], &["orders"])).await;
    let rows = listed(&cluster, 0).await;
    let gone = rows.iter().find(|row| row.principal.name == "tool-7");
    let remove = Request::RemovePrincipal {
        name: "tool-7".into(),
        replaces: gone.unwrap().version,
    };
    assert_eq!(ask(&cluster, 0, remove).await, Reply::PrincipalRemoved);
    let writer = links(&cluster, 6).await;
    write(&writer, "orders", 0, 8).await;
    writer.shutdown().await.unwrap();
    let rows = listed(&cluster, 0).await;
    assert_eq!(rows.len(), 2);
    (cluster, rows)
}

/// The record of broker `index`'s catalog copy in `image`, and whether the
/// copy still recovers.
fn catalog(cluster: &broker::Cluster, index: usize, image: &Image) -> (LogRecord, bool) {
    let checked = &cluster.configs[index].0;
    let topic = ozzy_config::catalog_topic_id(checked.identity.cluster);
    let (group, _) = ozzy_config::runtime_partition_ids(topic, 0);
    let root = &checked.local_broker().unwrap().devices["ssd"].root;
    let store = root
        .join(ozzy_config::LOG_DIRECTORY)
        .join(ozzy_config::log_label(group));
    let record = image.bytes(&store.with_extension("record"), false).unwrap();
    let record = LogRecord::decode(std::str::from_utf8(record).unwrap()).unwrap();
    let configuration = image.bytes(&store.join("CONFIGURATION"), false).unwrap();
    (
        record,
        ozzy_journal_segment::is_recovery_marker(configuration),
    )
}

#[tokio::test(flavor = "current_thread")]
async fn principals_outlast_an_expansion() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, rows) = single(None).await;
        let configs = expansion(&cluster);
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        // Another call finds nothing left to do.
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded(configs, image).await;
        settled(&cluster, &rows).await;
        for index in [1, 2] {
            cluster.wait_recovered(index).await;
            while catalog(&cluster, index, &cluster.controls[index].image().await).1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }

        // The newcomers go on without the source, with the same rights.
        let source = cluster.stop(0).await;
        let reader = links(&cluster, 5).await;
        assert_eq!(read(&reader, "orders", 8).await.len(), 8);
        reader.shutdown().await.unwrap();
        let mut narrowed = rows[0].principal.clone();
        narrowed.read.clear();
        narrowed.observe = true;
        let changed = ask(&cluster, 1, set(narrowed, Some(rows[0].version))).await;
        assert_eq!(changed, Reply::PrincipalSet);
        let rows = listed(&cluster, 1).await;
        cluster.restore_clean(0, source).await;
        settled(&cluster, &rows).await;
        let reader = links(&cluster, 6).await;
        assert!(may_not_read(&reader).await);
        reader.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("principals in an expansion made no bounded progress");
}

/// Two newcomers are a quorum of three. They must not start a catalog of
/// their own: it would lack every principal, and every revocation.
#[tokio::test(flavor = "current_thread")]
async fn newcomers_start_no_catalog_without_the_source() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let (mut cluster, rows) = single(Some(clock.clone())).await;
        let configs = expansion(&cluster);
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded_cut(configs, image, true).await;
        // Neither before nor after a restart.
        for _ in 0..2 {
            // Many election and recovery rounds of broker time.
            clock.until(clock.now() + Duration::from_secs(10)).await;
            for index in [1, 2] {
                let image = cluster.controls[index].image().await;
                let (record, recovers) = catalog(&cluster, index, &image);
                assert!(recovers, "a newcomer voted without the source");
                assert!(record.expansion.unwrap().newcomer);
            }
            cluster.restart_newcomers(true).await;
        }
        cluster.isolate(0, false);
        settled(&cluster, &rows).await;
        // From its next start on, a recovered copy is like any other.
        for index in [1, 2] {
            while catalog(&cluster, index, &cluster.controls[index].image().await).1 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
        cluster.restart_newcomers(false).await;
        settled(&cluster, &rows).await;
        for index in [1, 2] {
            let image = cluster.controls[index].image().await;
            let (record, recovers) = catalog(&cluster, index, &image);
            assert!(!recovers && !record.expansion.unwrap().newcomer);
        }
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("newcomers without the source made no bounded progress");
}
