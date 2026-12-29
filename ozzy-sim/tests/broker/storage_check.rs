//! A broker reads its sealed segments again and says which are damaged. It goes
//! on with them: the other copies can still repair it.

use super::clock::progress;
use super::handover::{admins, group, status};
use super::log::{append, keep_orders, leader, order_logs};
use super::quarantine_room::append_large;
use super::*;
use ozzy_config::StorageCheck;

/// Short, for every simulated second takes some real time.
const INTERVAL: u64 = 5;

/// A cluster whose brokers check their devices every few seconds.
async fn checked(mode: DeploymentMode, clock: &SdkClock) -> broker::Cluster {
    broker::Cluster::configured(mode, Some(clock.clone()), |config| {
        keep_orders(config);
        for (name, broker) in &mut config.brokers {
            broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
            for device in broker.devices.values_mut() {
                device.check = Some(StorageCheck {
                    interval_secs: INTERVAL,
                    ..StorageCheck::default()
                });
            }
        }
    })
    .await
}

/// Wait until the brokers count `expected` damaged segments in partition 0.
async fn damaged(cluster: &broker::Cluster, expected: &[u32]) {
    let consoles = admins(cluster).await;
    let first = group(&consoles[0], 0).await;
    for (console, expected) in consoles.iter().zip(expected) {
        loop {
            let log = status(console, first).await.log;
            if log.is_some_and(|log| log.damaged_segments == *expected) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    for console in consoles {
        console.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn the_only_copy_serves_on_with_a_damaged_segment_that_it_reports() {
    reports_damage(DeploymentMode::Single).await;
}

#[tokio::test(flavor = "current_thread")]
async fn one_of_three_copies_serves_on_with_a_damaged_segment_that_it_reports() {
    reports_damage(DeploymentMode::Three).await;
}

async fn reports_damage(mode: DeploymentMode) {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let cluster = checked(mode, &clock).await;
        let logs = order_logs(&cluster);
        let (at, status) = leader(&logs, None).await;
        append_large(&logs[at], status.view, 1..60).await;
        let last = cluster.brokers.len() - 1;
        let mut expected = vec![0; cluster.brokers.len()];
        damaged(&cluster, &expected).await;

        // The first segment is sealed, and holds far more than this.
        let placement = &cluster.configs[last].0.plan.partitions[0];
        assert_eq!(placement.partition, 0);
        let segment = placement.directory.join("segments/1.log");
        cluster.controls[last].damage(segment, 100_000);
        expected[last] = 1;
        damaged(&cluster, &expected).await;

        let end = status.committed_end.get() + 59;
        append(&logs[at], status.view, end, &[99]).await.unwrap();
        drop(logs);
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a storage check made no bounded progress");
}
