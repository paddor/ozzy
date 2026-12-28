//! Created topics across the faults of whole brokers: every broker stopped
//! at once, and a broker that lost every store.

use super::clock::progress;
use super::runtime_topics::{
    class, cluster, cluster_on, elected, links, read, settled, sorted, spec, status, write,
};
use super::*;
use bytes::Bytes;
use ozzy_broker::{CreateError, DeleteError, LogState, TopicSpec};
use ozzy_proto::MessageId;
use ozzy_runtime::replicated::{
    RecordInput, RetryPolicy, SdkClock, SharedTopicWriter, SharedTopicWriterConfig,
};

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
            let topics = [status(&kept, LogState::Ready)];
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
/// before is created and deleted again on its way. Once it says that it
/// replaced the lost one, its copies carry the topic without one of the
/// others.
#[tokio::test(flavor = "current_thread")]
async fn a_replaced_broker_takes_the_created_topics_from_the_other_two() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let kept = spec(1, "kept");
        let dropped = spec(2, "dropped");
        assert_eq!(cluster.brokers[0].create_topic(&dropped).await, Ok(()));
        assert_eq!(cluster.brokers[0].delete_topic(dropped.id).await, Ok(()));
        assert_eq!(cluster.brokers[0].create_topic(&kept).await, Ok(()));
        let topics = [status(&kept, LogState::Ready)];
        settled(&cluster.brokers, &topics).await;
        let first = links(&cluster).await;
        let written = write(&first, "kept", 0, 12).await;
        first.shutdown().await.unwrap();

        cluster.replace(1).await;
        assert!(cluster.brokers[1].replacing());
        cluster.brokers[1].replaced().await.unwrap();
        // It holds every topic that existed: later ones are voting copies.
        cluster.brokers[1].end_replacement().unwrap();
        assert_eq!(cluster.brokers[1].topics(), topics);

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

/// A topic is created by two brokers while the third hears nothing. Then one
/// of the two loses every store and the other stops. The replacement does not
/// take the broker that lacks the topic at its word: it goes on until the
/// broker that has the topic is back.
#[tokio::test(flavor = "current_thread")]
async fn a_replacement_goes_on_until_both_others_told_it_their_topics() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let topic = spec(1, "kept");
        cluster.isolate(0, true);
        assert_eq!(cluster.brokers[1].create_topic(&topic).await, Ok(()));
        let topics = [status(&topic, LogState::Ready)];
        settled(&cluster.brokers[1..], &topics).await;
        let stopped = cluster.stop(2).await;
        cluster.replace(1).await;
        cluster.isolate(0, false);
        let replaced = cluster.brokers[1].replaced();
        tokio::pin!(replaced);
        let early = tokio::time::timeout(Duration::from_secs(4), &mut replaced).await;
        assert!(early.is_err(), "replaced without the broker that knows");

        cluster.restore_clean(2, stopped).await;
        replaced.await.unwrap();
        assert_eq!(cluster.brokers[1].topics(), topics);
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
            topics.pop();
            settled(&cluster.brokers, &topics).await;
        }
        cluster.shutdown().await;
    })
    .await
    .expect("a creation cut by a power loss made no bounded progress");
}

/// A deletion that the device refused can be repeated, also that of a topic
/// the broker never held whole. Neither keeps the broker from the next topic.
#[tokio::test(flavor = "current_thread")]
async fn a_repeated_deletion_ends_and_lets_other_topics_go_on() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster_on(mode, Some(clock.clone())).await;
            let (broker, device) = (&cluster.brokers[0], &cluster.controls[0]);
            let dropped = spec(1, "dropped");
            assert_eq!(broker.create_topic(&dropped).await, Ok(()));
            settled(&cluster.brokers, &[status(&dropped, LogState::Ready)]).await;
            elected(&cluster).await;
            device.fail_removals(true);
            let failed = broker.delete_topic(dropped.id).await;
            assert!(matches!(failed, Err(DeleteError::Failed(_))), "{failed:?}");
            device.fail_removals(false);
            assert_eq!(broker.delete_topic(dropped.id).await, Ok(()));
            settled(&cluster.brokers, &[]).await;

            device.limit_free_space(Some(0));
            let tight = spec(2, "tight");
            let failed = broker.create_topic(&tight).await;
            assert!(matches!(failed, Err(CreateError::Failed(_))), "{failed:?}");
            device.limit_free_space(None);
            for _ in 0..2 {
                assert_eq!(broker.delete_topic(tight.id).await, Ok(()));
            }
            let next = spec(3, "dropped");
            assert_eq!(broker.create_topic(&next).await, Ok(()));
            cluster.shutdown().await;
        }
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a repeated deletion made no bounded progress");
}

/// A broker that could not delete a topic still has its name. The next topic
/// of that name waits there until the broker made up for the deletion, which
/// it does by itself.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_waits_for_the_name_of_one_that_is_still_to_be_removed() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster_on(mode, Some(clock.clone())).await;
            let (broker, device) = (&cluster.brokers[0], &cluster.controls[0]);
            let dropped = spec(1, "name");
            assert_eq!(broker.create_topic(&dropped).await, Ok(()));
            settled(&cluster.brokers, &[status(&dropped, LogState::Ready)]).await;
            elected(&cluster).await;
            device.fail_removals(true);
            let failed = broker.delete_topic(dropped.id).await;
            assert!(matches!(failed, Err(DeleteError::Failed(_))), "{failed:?}");
            let next = spec(2, "name");
            let failed = broker.create_topic(&next).await;
            assert!(matches!(failed, Err(CreateError::Failed(_))), "{failed:?}");
            device.fail_removals(false);
            settled(&cluster.brokers, &[status(&next, LogState::Ready)]).await;
            cluster.shutdown().await;
        }
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a topic that waits for its name made no bounded progress");
}

/// A broker without room for its copy of a new topic discards what it made and
/// tries again: with room it has the copy, without a restart. The room ends at
/// different points of the creation, and at some of them the broker cannot
/// remove what it made either.
#[tokio::test(flavor = "current_thread")]
async fn a_copy_that_found_no_room_is_made_once_there_is_some() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let mut cluster = cluster_on(DeploymentMode::Three, Some(clock.clone())).await;
        let cases = [
            (0, false),
            (6 << 10, true),
            (64 << 10, false),
            (64 << 10, true),
            (5 << 20, true),
        ];
        for (id, (room, stuck)) in (1..).zip(cases) {
            let late = spec(id, &format!("late-{id}"));
            let device = cluster.controls[2].clone();
            device.limit_free_space(Some(room));
            device.fail_removals(stuck);
            assert_eq!(cluster.brokers[0].create_topic(&late).await, Ok(()));
            let answer = cluster.brokers[2].create_topic(&late).await;
            assert!(matches!(answer, Err(CreateError::Failed(_))), "{answer:?}");
            device.limit_free_space(None);
            device.fail_removals(false);
            settled(&cluster.brokers, &[status(&late, LogState::Ready)]).await;
            if id < 5 {
                assert_eq!(cluster.brokers[1].delete_topic(late.id).await, Ok(()));
                settled(&cluster.brokers, &[]).await;
            }
        }
        // The last copy is whole: it comes back, and carries its topic
        // without one of the others.
        let topics = [status(&spec(5, "late-5"), LogState::Ready)];
        let image = cluster.stop(2).await;
        cluster.restore_clean(2, image).await;
        cluster.brokers[2].ready().await.unwrap();
        settled(&cluster.brokers, &topics).await;
        cluster.stop(0).await;
        let links = links(&cluster).await;
        let written = write(&links, "late-5", 1, 6).await;
        assert_eq!(read(&links, "late-5", 6).await, sorted(written));
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a copy that found no room made no bounded progress");
}

/// Deleting a topic makes room, so it works on a device without any, also if
/// others take what it frees. A broker that loses power meanwhile goes on with
/// it when it starts.
#[tokio::test(flavor = "current_thread")]
async fn a_full_device_does_not_keep_a_topic_from_being_deleted() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            let kept = spec(9, "kept");
            assert_eq!(cluster.brokers[0].create_topic(&kept).await, Ok(()));
            let topics = [status(&kept, LogState::Ready)];
            settled(&cluster.brokers, &topics).await;
            for (id, cut) in [(1, None), (2, Some(2)), (3, Some(8)), (4, Some(20))] {
                let full = spec(id, "full");
                assert_eq!(cluster.brokers[0].create_topic(&full).await, Ok(()));
                let both = [status(&full, LogState::Ready), topics[0].clone()];
                settled(&cluster.brokers, &both).await;
                let first = links(&cluster).await;
                write(&first, "full", id, 6).await;
                first.shutdown().await.unwrap();
                cluster.controls[0].limit_free_space(Some(0));
                let Some(cut) = cut else {
                    assert_eq!(cluster.brokers[0].delete_topic(full.id).await, Ok(()));
                    settled(&cluster.brokers, &topics).await;
                    cluster.controls[0].limit_free_space(None);
                    continue;
                };
                {
                    let mut deleting = std::pin::pin!(cluster.brokers[0].delete_topic(full.id));
                    // Counted from when the deletion is decided.
                    let mut from = None;
                    loop {
                        let events = cluster.controls[0].physical_events();
                        if from.is_none() && cluster.brokers[0].topics() != both {
                            from = Some(events);
                        }
                        if from.is_some_and(|from| events >= from + cut) {
                            break;
                        }
                        let step = tokio::time::sleep(Duration::from_millis(1));
                        tokio::select! {
                            _ = &mut deleting => break,
                            () = step => {}
                        }
                    }
                }
                cluster.crash(0, true).await;
                cluster.brokers[0].ready().await.unwrap();
                settled(&cluster.brokers, &topics).await;
            }
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a deletion on a full device made no bounded progress");
}

/// The files of a deleted topic never come back after its record is gone, at
/// whatever moment the broker loses power: nothing would remove them. The
/// moments are those around the removal of the record.
#[tokio::test(flavor = "current_thread")]
async fn a_power_loss_brings_no_part_of_a_deleted_topic_back() {
    let deleting = async {
        for cut in (60..100).step_by(4) {
            let mut cluster = cluster(DeploymentMode::Single).await;
            let topic = TopicSpec {
                partitions: 1,
                ..spec(1, "gone")
            };
            assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
            let first = links(&cluster).await;
            write(&first, "gone", 1, 6).await;
            first.shutdown().await.unwrap();
            {
                let device = &cluster.controls[0];
                let mut deletion = std::pin::pin!(cluster.brokers[0].delete_topic(topic.id));
                let ready = [status(&topic, LogState::Ready)];
                let mut from = None;
                while from.is_none_or(|from| device.physical_events() < from + cut) {
                    if from.is_none() && cluster.brokers[0].topics() != ready {
                        from = Some(device.physical_events());
                    }
                    tokio::select! {
                        biased;
                        _ = &mut deletion => break,
                        () = tokio::task::yield_now() => {}
                    }
                }
            }
            cluster.crash(0, true).await;
            cluster.brokers[0].ready().await.unwrap();
            settled(&cluster.brokers, &[]).await;
            let store = cluster.log_store(0, topic.group(0));
            let image = cluster.controls[0].image().await;
            let left = image.exists(&store.with_extension("trash").join("CURRENT"), false);
            assert!(!left, "power lost after {cut} events");
            cluster.shutdown().await;
        }
    };
    let deleted = tokio::time::timeout(Duration::from_secs(120), deleting).await;
    deleted.expect("every deletion finishes");
}

/// The topic that filled the device may go, although its records wait for room.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_whose_records_wait_for_room_can_be_deleted() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster(mode).await;
            let mut full = spec(1, "full");
            full.segment_bytes = Some(1 << 20);
            assert_eq!(cluster.brokers[0].create_topic(&full).await, Ok(()));
            settled(&cluster.brokers, &[status(&full, LogState::Ready)]).await;
            let links = links(&cluster).await;
            for control in &cluster.controls {
                control.limit_free_space(Some(0));
            }
            let limits = ozzy_sim::client::DATA_LIMITS;
            let config = SharedTopicWriterConfig::new(limits);
            let retry = RetryPolicy::default();
            let writer = SharedTopicWriter::open(&links, "full", config, retry).await;
            let mut writer = writer.unwrap();
            // Bytes that do not compress.
            let mut state = 1_u64;
            let mut body = || {
                let word = || {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    state.to_le_bytes()
                };
                Bytes::from_iter(std::iter::repeat_with(word).take(100).flatten())
            };
            let mut sent = 0_u64;
            let filling = async {
                loop {
                    sent += 1;
                    let id = MessageId::from_bytes(u128::from(sent).to_le_bytes());
                    let record = RecordInput::single(id, body());
                    let sent = writer.send(record, Some(b"one")).await.unwrap();
                    let wait = Duration::from_secs(1);
                    if tokio::time::timeout(wait, sent.confirmed()).await.is_err() {
                        break;
                    }
                }
            };
            filling.await;
            assert!(sent > 10, "{sent}");
            assert_eq!(cluster.brokers[0].delete_topic(full.id).await, Ok(()));
            settled(&cluster.brokers, &[]).await;
            drop(writer);
            let _ = links.shutdown().await;
            cluster.shutdown().await;
        }
    })
    .await
    .expect("the deletion of a full topic made no bounded progress");
}

/// The device had room for some partitions of a topic only. A deletion that it
/// refuses for these has failed, whatever the others answer.
#[tokio::test(flavor = "current_thread")]
async fn a_deletion_that_failed_on_one_partition_is_not_done() {
    tokio::time::timeout(Duration::from_secs(60), async {
        // The IDs decide which partition answers first.
        for id in 1..=4 {
            let cluster = cluster(DeploymentMode::Single).await;
            let (broker, device) = (&cluster.brokers[0], &cluster.controls[0]);
            let topic = spec(id, "part");
            device.limit_free_space(Some(10 << 20));
            let failed = broker.create_topic(&topic).await;
            assert!(matches!(failed, Err(CreateError::Failed(_))), "{failed:?}");
            device.fail_removals(true);
            let failed = broker.delete_topic(topic.id).await;
            assert!(matches!(failed, Err(DeleteError::Failed(_))), "{failed:?}");
            device.fail_removals(false);
            assert_eq!(broker.delete_topic(topic.id).await, Ok(()));
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a failed deletion made no bounded progress");
}

/// A broker without room for its copy of the catalog when it starts makes it
/// once there is room, without a restart: it catches up on the topics the
/// others created and takes requests again.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_that_started_without_room_for_the_catalog_joins_it_later() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        // Room for metadata, none for a segment.
        let full = (2, 64 * 1024);
        let manual = Some(clock.clone());
        let cluster =
            broker::Cluster::configured_full(DeploymentMode::Three, manual, full, |config| {
                config.runtime_topics = Some(class());
            });
        let cluster = cluster.await;
        for broker in &cluster.brokers {
            broker.ready().await.unwrap();
        }
        let missed = spec(1, "missed");
        assert_eq!(cluster.brokers[0].create_topic(&missed).await, Ok(()));
        let mut topics = vec![status(&missed, LogState::Ready)];
        settled(&cluster.brokers[..2], &topics).await;
        // Time passes only once the broker tried, and failed.
        clock.until(clock.now() + Duration::from_secs(1)).await;
        assert_eq!(cluster.brokers[2].topics(), []);

        cluster.controls[2].limit_free_space(None);
        settled(&cluster.brokers, &topics).await;
        let next = spec(2, "next");
        assert_eq!(cluster.brokers[2].create_topic(&next).await, Ok(()));
        topics.push(status(&next, LogState::Ready));
        settled(&cluster.brokers, &topics).await;
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a broker with room again made no bounded progress");
}

/// A broker had no room for its copies of a topic and could not remove what it
/// made of them. After a restart it has the catalog back before that is gone. It makes the
/// copies once that is gone, holds the whole topic, and can delete it.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_is_whole_when_the_catalog_comes_back_before_its_remains_are_gone() {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let mut cluster = cluster_on(DeploymentMode::Three, Some(clock.clone())).await;
        elected(&cluster).await;
        // Room for metadata, none for a segment.
        cluster.controls[1].limit_free_space(Some(64 * 1024));
        cluster.controls[1].fail_removals(true);
        // The ID puts the partitions on the shard without the catalog.
        let topic = spec(4, "tight");
        assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
        let failed = cluster.brokers[1].create_topic(&topic).await;
        assert!(matches!(failed, Err(CreateError::Failed(_))), "{failed:?}");

        let image = cluster.stop(1).await;
        cluster.restore_holding_removals(1, image).await;
        // Time passes only once the broker applied the catalog and waits.
        clock.until(clock.now() + Duration::from_secs(1)).await;
        let ready = [status(&topic, LogState::Ready)];
        assert!(cluster.controls[1].held_writes() > 0);
        assert_ne!(cluster.brokers[1].topics(), ready);

        cluster.controls[1].hold_removals(false);
        assert_eq!(cluster.brokers[1].create_topic(&topic).await, Ok(()));
        assert_eq!(cluster.brokers[1].topics(), ready);
        settled(&cluster.brokers, &ready).await;
        assert_eq!(cluster.brokers[1].delete_topic(topic.id).await, Ok(()));
        settled(&cluster.brokers, &[]).await;
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a topic with remains made no bounded progress");
}
