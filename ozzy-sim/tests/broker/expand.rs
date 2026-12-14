//! A single broker expanded into three. Its stores stay, two newcomers take
//! their history from it, and writes wait until one of them holds it.

use super::*;
use ozzy_proto::{ConsumerGroupId, ConsumerMemberId};
use ozzy_runtime::replicated::{GroupReader, GroupReaderConfig};

/// A single broker with two confirmed waves and a group that acknowledged a
/// record.
async fn single_with_history() -> (broker::Cluster, Client, ConsumerGroupId) {
    let cluster = broker::Cluster::new(DeploymentMode::Single).await;
    let mut client = Client::open_with_runtime(&cluster.configs[0].0, &cluster.runtime).await;
    for wave in 0..2 {
        let pending = client.queue(wave).await;
        client.confirm(pending).await;
    }
    let links = client.group_links().await;
    let config = GroupReaderConfig::new(ConsumerMemberId::new());
    let mut reader = GroupReader::open(links.clone(), "orders", "workers", config)
        .await
        .unwrap();
    let record = reader.next().await.unwrap();
    drop(reader.acknowledge(record.token).unwrap());
    reader.close().await.unwrap();
    let group = links
        .inspect_group("orders", "workers")
        .await
        .unwrap()
        .unwrap()
        .group;
    links.shutdown().await.unwrap();
    (cluster, client, group)
}

/// Every record from the start, the group, and one more confirmed wave.
async fn holds_history(client: &mut Client, group: ConsumerGroupId, wave: usize) {
    let mut reader = client.reader(false).await;
    client
        .read(&mut reader, vec![0; client.positions().len()])
        .await;
    let positions = client.positions();
    let pending = client.queue(wave).await;
    client.confirm(pending).await;
    client.read(&mut reader, positions).await;
    reader.close().await.unwrap();
    let links = client.group_links().await;
    let inspection = links.inspect_group("orders", "workers").await.unwrap();
    assert_eq!(inspection.map(|inspection| inspection.group), Some(group));
    links.shutdown().await.unwrap();
}

/// Without the source, the two newcomers serve everything it held.
async fn newcomers_hold_history(
    cluster: &mut broker::Cluster,
    client: &mut Client,
    group: ConsumerGroupId,
    wave: usize,
) {
    cluster.wait_recovered(1).await;
    cluster.wait_recovered(2).await;
    let image = cluster.stop(0).await;
    holds_history(client, group, wave).await;
    cluster.restore_clean(0, image).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_single_broker_expands_into_three_with_its_history() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history().await;
        cluster.expand().await;
        // The producer resumes its identity: its sequences continue.
        let mut client = client.expanded(&cluster.configs[0].0).await;
        holds_history(&mut client, group, 2).await;
        newcomers_hold_history(&mut cluster, &mut client, group, 3).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("expansion made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn an_interrupted_expand_fails_closed_and_the_next_one_finishes() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history().await;
        let configs = cluster.expansion();
        let image = cluster.stop(0).await;
        let half = cluster.expand_stores(&configs, image, Some(1)).await;
        let memory = |image| broker::Memory {
            image,
            limits: broker::IMAGE_LIMITS,
            reverse: true,
        };
        for (checked, local) in [cluster.configs[0].clone(), configs[0].clone()] {
            let context = ozzy_broker::ServingContext::from(cluster.runtime.context().clone());
            let started =
                broker::start_image_sized(context, checked, local, &[], memory(half.clone())).await;
            assert!(started.is_err(), "a half-expanded broker served");
        }
        let full = cluster.expand_stores(&configs, half, None).await;
        let again = cluster.expand_stores(&configs, full, None).await;
        cluster.start_expanded(configs, again).await;
        let mut client = client.expanded(&cluster.configs[0].0).await;
        holds_history(&mut client, group, 2).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("interrupted expansion made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn writes_wait_while_the_source_restarts_during_catch_up() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history().await;
        let configs = cluster.expansion();
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded_cut(configs, image, true).await;
        // The newcomers start their transfers but cannot finish them.
        for index in [1, 2] {
            cluster.controls[index].hold_completions(true);
        }
        cluster.isolate(0, false);
        let checked = cluster.configs[0].0.clone();
        let writes = async move {
            let mut client = client.expanded(&checked).await;
            let pending = client.queue(2).await;
            client.confirm(pending).await;
            client
        };
        tokio::pin!(writes);
        tokio::select! {
            _ = &mut writes => panic!("a write confirmed before a newcomer held the history"),
            () = tokio::time::sleep(Duration::from_secs(2)) => {}
        }
        cluster.crash_serve(0, true).await;
        for index in [1, 2] {
            cluster.controls[index].hold_completions(false);
        }
        let mut client = writes.await;
        holds_history(&mut client, group, 3).await;
        newcomers_hold_history(&mut cluster, &mut client, group, 4).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("source restart during catch-up made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn newcomers_that_restart_during_catch_up_resume_it() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history().await;
        let configs = cluster.expansion();
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded_cut(configs, image, true).await;
        // One newcomer cannot finish its transfer; the other catches up.
        cluster.controls[1].hold_completions(true);
        cluster.isolate(0, false);
        let mut client = client.expanded(&cluster.configs[0].0).await;
        // The held one loses power mid-transfer, then both restart.
        cluster.restart_newcomer(1, true).await;
        cluster.restart_newcomer(2, false).await;
        cluster.restart_newcomer(1, false).await;
        holds_history(&mut client, group, 2).await;
        newcomers_hold_history(&mut cluster, &mut client, group, 3).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("newcomer restarts made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn newcomers_without_the_source_elect_nobody() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (mut cluster, client, group) = single_with_history().await;
        let configs = cluster.expansion();
        let image = cluster.stop(0).await;
        let image = cluster.expand_stores(&configs, image, None).await;
        cluster.start_expanded_cut(configs, image, true).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
        for index in [1, 2] {
            let image = cluster.controls[index].image().await;
            for partition in &cluster.configs[index].0.plan.partitions {
                let configuration = image
                    .bytes(&partition.directory.join("CONFIGURATION"), false)
                    .unwrap();
                assert!(
                    ozzy_journal_segment::is_recovery_marker(configuration),
                    "a newcomer voted without the source"
                );
            }
        }
        cluster.isolate(0, false);
        let mut client = client.expanded(&cluster.configs[0].0).await;
        holds_history(&mut client, group, 2).await;
        newcomers_hold_history(&mut cluster, &mut client, group, 3).await;
        client.close().await;
        cluster.shutdown().await;
    })
    .await
    .expect("healed expansion made no bounded progress");
}
