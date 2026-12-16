//! Created topics across the faults of whole brokers: every broker stopped
//! at once, and a broker that lost every store.

use super::runtime_topics::{cluster, links, read, settled, sorted, spec, status, write};
use super::*;
use ozzy_broker::LogState;

/// A created topic and the catalog come back when every broker stopped:
/// the records are there, the topic takes more, and the catalog takes new
/// requests.
#[tokio::test(flavor = "current_thread")]
async fn created_topics_come_back_after_every_broker_stopped() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            let kept = spec(1, "kept");
            let dropped = spec(2, "dropped");
            assert_eq!(cluster.brokers[0].create_topic(&kept).await, Ok(()));
            assert_eq!(cluster.brokers[0].create_topic(&dropped).await, Ok(()));
            assert_eq!(cluster.brokers[0].delete_topic(dropped.id).await, Ok(()));
            let topics = [
                status(&kept, LogState::Ready),
                status(&dropped, LogState::Deleted),
            ];
            settled(&cluster.brokers, &topics).await;
            let first = links(&cluster).await;
            let written = write(&first, "kept", 0, 12).await;
            first.shutdown().await.unwrap();

            let mut images = Vec::new();
            for index in (0..cluster.brokers.len()).rev() {
                images.push(cluster.stop(index).await);
            }
            for (index, image) in images.into_iter().rev().enumerate() {
                cluster.restore_clean(index, image).await;
            }
            // A client that asks while the brokers bring their topics back
            // is answered once they have them.
            let links = links(&cluster).await;
            assert_eq!(read(&links, "kept", 12).await, sorted(written));
            for broker in &cluster.brokers {
                broker.ready().await.unwrap();
            }
            settled(&cluster.brokers, &topics).await;
            write(&links, "kept", 1, 12).await;
            assert_eq!(read(&links, "kept", 24).await.len(), 24);
            // The name of the deleted topic is free, as before the stop.
            let again = spec(3, "dropped");
            let last = cluster.brokers.len() - 1;
            assert_eq!(cluster.brokers[last].create_topic(&again).await, Ok(()));
            let topics = [
                status(&kept, LogState::Ready),
                status(&dropped, LogState::Deleted),
                status(&again, LogState::Ready),
            ];
            settled(&cluster.brokers, &topics).await;
            links.shutdown().await.unwrap();
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a complete restart made no bounded progress");
}

/// A broker that lost every store takes the catalog and the created
/// topics from the other two, as nonvoting copies first. A topic deleted
/// before is created and deleted again on its way. Once it applied the
/// catalog as far as the others, its copies carry the topic without one
/// of them.
#[tokio::test(flavor = "current_thread")]
async fn a_replaced_broker_takes_the_created_topics_from_the_other_two() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let kept = spec(1, "kept");
        let dropped = spec(2, "dropped");
        assert_eq!(cluster.brokers[0].create_topic(&dropped).await, Ok(()));
        assert_eq!(cluster.brokers[0].delete_topic(dropped.id).await, Ok(()));
        assert_eq!(cluster.brokers[0].create_topic(&kept).await, Ok(()));
        let topics = [
            status(&kept, LogState::Ready),
            status(&dropped, LogState::Deleted),
        ];
        settled(&cluster.brokers, &topics).await;
        let first = links(&cluster).await;
        let written = write(&first, "kept", 0, 12).await;
        first.shutdown().await.unwrap();

        cluster.replace(1).await;
        assert!(cluster.brokers[1].replacing());
        settled(&cluster.brokers, &topics).await;
        let applied = cluster.brokers[0].catalog_applied();
        while cluster.brokers[1].catalog_applied() < applied {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        // It holds every topic that existed: later ones are voting copies.
        cluster.brokers[1].end_replacement().unwrap();
        for partition in 0..kept.partitions {
            let log = cluster.brokers[1]
                .runtime_log(kept.group(partition))
                .unwrap();
            let mut status = log.status();
            let votes = |status: &ozzy_broker::log::LogStatus| {
                use ozzy_broker::log::LogRole::{Follower, Leader};
                matches!(status.role, Leader | Follower)
            };
            status.wait_for(votes).await.unwrap();
        }
        cluster.brokers[1].ready().await.unwrap();

        // The replacement and one other broker serve everything.
        cluster.stop(2).await;
        let links = links(&cluster).await;
        assert_eq!(read(&links, "kept", 12).await, sorted(written));
        write(&links, "kept", 1, 12).await;
        assert_eq!(read(&links, "kept", 24).await.len(), 24);
        let late = spec(3, "late");
        assert_eq!(cluster.brokers[1].create_topic(&late).await, Ok(()));
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("a replaced broker made no bounded progress");
}

/// A broker loses power at different points while it creates its copies
/// of a new topic. Its restart discards what was unfinished and applies
/// the catalog again: the topic is ready on every broker and serves.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_that_loses_power_during_a_creation_finishes_it_at_restart() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let mut topics = Vec::new();
        // Device events on the broker from the request to the power loss.
        for (id, cut) in [(1, 1), (2, 4), (3, 9), (4, 16)] {
            let cut_topic = spec(id, "cut");
            let from = cluster.controls[1].physical_events();
            let creating = cluster.brokers[0].create_topic(&cut_topic);
            let crashing = async {
                loop {
                    let events = cluster.controls[1].physical_events();
                    let done = cluster.brokers[1].topics().last()
                        == Some(&status(&cut_topic, LogState::Ready));
                    if events >= from + cut || done {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                cluster.crash(1, true).await;
            };
            let (created, ()) = tokio::join!(creating, crashing);
            assert_eq!(created, Ok(()));
            cluster.brokers[1].ready().await.unwrap();
            cluster.wait_recovered(1).await;
            topics.push(status(&cut_topic, LogState::Ready));
            settled(&cluster.brokers, &topics).await;

            let links = links(&cluster).await;
            let written = write(&links, "cut", id, 6).await;
            assert_eq!(read(&links, "cut", 6).await, sorted(written));
            links.shutdown().await.unwrap();
            assert_eq!(cluster.brokers[2].delete_topic(cut_topic.id).await, Ok(()));
            *topics.last_mut().unwrap() = status(&cut_topic, LogState::Deleted);
            settled(&cluster.brokers, &topics).await;
        }
        cluster.shutdown().await;
    })
    .await
    .expect("a creation cut by a power loss made no bounded progress");
}
