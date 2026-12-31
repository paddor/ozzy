//! A broker gives up the vote of its copies on a device that is almost full.
//! It says so before the vote is gone, and a copy that runs out of room later
//! waits for it while the broker serves.

use super::clock::progress;
use super::handover::{admins, ask, group};
use super::log::{append, keep_orders, leader, order_logs};
use super::*;
use ozzy_broker::log::{AppendError, Log, LogRecord, LogRole};
use ozzy_proto::admin::{CheckpointWait, PartitionState, Reply, Request};
use ozzy_proto::{MessageId, Offset};

const MIB: usize = 1 << 20;

/// Seventeen of these take a segment.
fn large(id: u8) -> LogRecord {
    let mut word = u64::from(id) + 1;
    let body: Vec<u8> = std::iter::repeat_with(|| {
        word = word.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (word >> 56) as u8
    })
    .take(60_000)
    .collect();
    LogRecord {
        id: MessageId::from_bytes([id; 16]),
        parts: [body.into()].into_iter().collect(),
    }
}

/// Append one record for each of `ids`. The log refuses one while its segment
/// is almost used up and the device has not allocated the next one yet.
pub(super) async fn append_large(log: &Log, view: u64, ids: std::ops::Range<u8>) {
    for id in ids {
        loop {
            let at = log.status().borrow().committed_end;
            let appended = log.append(view, Offset::new(at.get()), vec![large(id)]);
            match appended.unwrap().await {
                Err(AppendError::Full) => tokio::time::sleep(Duration::from_millis(1)).await,
                appended => {
                    appended.unwrap();
                    break;
                }
            }
        }
    }
}

/// The MiB that a refusal to start says the device needs.
fn needed(error: &ozzy_broker::StartupError) -> usize {
    let text = error.to_string();
    assert!(text.contains("Nothing changed."), "{text}");
    assert!(text.contains("recover --replace orders/"), "{text}");
    let (_, rest) = text.split_once("at least ").unwrap();
    rest.split_once(" MiB").unwrap().0.parse().unwrap()
}

/// Wait until broker 2 has no room for the log of partition 0.
async fn lacks_room(cluster: &broker::Cluster) {
    let consoles = admins(cluster).await;
    let first = group(&consoles[2], 0).await;
    loop {
        let Reply::Partitions(partitions) = ask(&consoles[2], Request::Partitions).await else {
            panic!("no partitions");
        };
        let mut rows = partitions.rows.iter();
        let row = rows.find(|row| row.group == first);
        if row.unwrap().state == PartitionState::CatchingUp(Some(CheckpointWait::Room)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    for console in consoles {
        console.close().await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_quarantine_without_room_is_refused_or_waits() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let time = Some(clock.clone());
        let configured = broker::Cluster::configured(DeploymentMode::Three, time, |config| {
            keep_orders(config);
            for (name, broker) in &mut config.brokers {
                broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
            }
        });
        let mut cluster = configured.await;
        let (at, status) = leader(&order_logs(&cluster), None).await;
        append_large(&order_logs(&cluster)[at], status.view, 1..7).await;
        let image = cluster.stop(2).await;

        // The voters go on, and their log gets longer than the old one.
        let logs = order_logs(&cluster);
        let (at, status) = leader(&logs, None).await;
        append_large(&logs[at], status.view, 10..110).await;

        let refused = cluster.restore_on_full_device(2, image.clone(), 8 * MIB);
        let needed = needed(&refused.await.unwrap_err());
        assert!(needed > 8);
        let started = cluster.restore_on_full_device(2, image, (needed + 1) * MIB);
        started.await.unwrap();
        lacks_room(&cluster).await;
        append_large(&logs[at], status.view, 110..112).await;

        // It starts again without any room at all. Smaller partitions may
        // have recovered by now, and nobody takes their vote again.
        let image = cluster.stop(2).await;
        let started = cluster.resume_on_full_device(2, image, 0);
        started.await.unwrap();
        lacks_room(&cluster).await;
        append_large(&logs[at], status.view, 112..114).await;

        cluster.controls[2].limit_free_space(None);
        cluster.wait_recovered(2).await;
        drop(logs);
        // Now it votes: together with another one it confirms records.
        cluster.stop(at.min(1)).await;
        let logs = order_logs(&cluster);
        let (at, status) = leader(&logs, None).await;
        assert!(matches!(status.role, LogRole::Leader));
        let end = status.committed_end.get();
        assert_eq!(end, 110);
        for offset in 0..end {
            let next = Offset::new(offset + 1);
            let read = logs[at].read(Offset::new(offset), next, 1, 64 * 1024);
            assert_eq!(read.unwrap().await.unwrap().records.len(), 1);
        }
        append(&logs[at], status.view, end, &[99]).await.unwrap();
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a quarantine made no bounded progress");
}
