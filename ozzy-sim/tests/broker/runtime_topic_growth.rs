//! A topic gets more partitions while clients use it.

use super::clock::progress;
use super::handover::{admins, ask, move_leader, refused};
use super::runtime_topic_groups::{member_config, member_links};
use super::runtime_topics::{
    PARTITIONS, class, cluster, cluster_on, cluster_with, links, links_config, read, settled,
    sorted, spec, write,
};
use super::*;
use bytes::Bytes;
use ozzy::admin::{Reply, Request};
use ozzy_broker::{Broker, ChangeError, LogState, TopicSpec, TopicStatus};
use ozzy_proto::{ConsumerMemberId, MessageId, TopicId};
use ozzy_runtime::replicated::{
    BrokerLinks, GroupReader, GroupReaderConfig, GroupStart, ReaderStart, RecordInput, RetryPolicy,
    SharedTopicWriter, SharedTopicWriterConfig, TopicCheckpoint, TopicReader, TopicReaderConfig,
    WriterRuntime,
};
use std::collections::BTreeSet;

/// As many as the class has room for.
const GROWN: u32 = 2 * PARTITIONS;

/// The status of `topic` with `partitions` partitions, once they serve.
fn ready(topic: &TopicSpec, partitions: u32) -> TopicStatus {
    TopicStatus {
        id: topic.id,
        name: topic.name.clone(),
        partitions,
        state: LogState::Ready,
    }
}

/// Create a topic called "created" on every broker of `cluster`.
async fn create(cluster: &broker::Cluster) -> TopicSpec {
    let created = spec(1, "created");
    assert_eq!(cluster.brokers[0].create_topic(&created).await, Ok(()));
    settled(&cluster.brokers, &[ready(&created, PARTITIONS)]).await;
    created
}

/// Give `topic` all the partitions there is room for, through `broker`.
async fn grow(broker: &Broker, topic: &TopicSpec) {
    assert_eq!(broker.add_partitions(topic.id, GROWN).await, Ok(()));
}

fn record(wave: u8, index: u8) -> (RecordInput, Vec<u8>) {
    let body = Bytes::from(format!("{wave}-{index}"));
    let id = MessageId::from_bytes([wave, index, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1]);
    (RecordInput::single(id, body.clone()), body.to_vec())
}

async fn writer(links: &BrokerLinks) -> SharedTopicWriter {
    let config = SharedTopicWriterConfig {
        // As many handles as the test has, none to spare.
        max_producers: 2,
        ..SharedTopicWriterConfig::new(ozzy_sim::client::DATA_LIMITS)
    };
    let opened = SharedTopicWriter::open(links, "created", config, RetryPolicy::default());
    opened.await.unwrap()
}

/// Send record after record with `writer` until it uses every partition, and
/// return their payloads once each is confirmed.
async fn follow(writer: &mut SharedTopicWriter, wave: u8) -> Vec<Vec<u8>> {
    let mut written = Vec::new();
    let mut index = 0;
    while writer.metadata().partition_count() < GROWN as usize {
        let (input, body) = record(wave, index);
        let sent = writer.send(input, Some(&[index])).await.unwrap();
        sent.confirmed().await.unwrap();
        written.push(body);
        index = index.checked_add(1).expect("it never uses the new ones");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    written
}

/// Write a record to each partition of the topic with `writer`.
async fn write_each(writer: &mut SharedTopicWriter, wave: u8) -> Vec<Vec<u8>> {
    let mut written = Vec::new();
    for number in 0..GROWN {
        let (input, body) = record(wave, number as u8);
        let sent = writer.send_to_partition(input, number).await.unwrap();
        sent.confirmed().await.unwrap();
        written.push(body);
    }
    written
}

async fn payloads(reader: &mut TopicReader, count: usize) -> Vec<Vec<u8>> {
    let mut read = Vec::new();
    while read.len() < count {
        read.push(reader.next().await.unwrap().payload.to_vec().concat());
    }
    read
}

/// A member of group "workers" that starts at `start` if it creates it.
async fn member(links: &BrokerLinks, start: GroupStart) -> GroupReader {
    let mut config = GroupReaderConfig::new(ConsumerMemberId::new());
    config.heartbeat = Duration::from_millis(10);
    config.start = start;
    let opened = GroupReader::open(links.clone(), "created", "workers", config);
    opened.await.unwrap()
}

/// Read and acknowledge `count` records with `members`, whoever gets them.
async fn work(members: &mut [&mut GroupReader], count: usize) -> Vec<Vec<u8>> {
    let mut read = BTreeSet::new();
    while read.len() < count {
        let next = members.iter_mut().map(|reader| Box::pin(reader.next()));
        let (record, index, _) = futures::future::select_all(next).await;
        let record = record.unwrap();
        read.insert(record.record.payload.to_vec().concat());
        drop(members[index].acknowledge(record.token).unwrap());
    }
    read.into_iter().collect()
}

/// Writers, readers, and consumer groups that are open notice the partitions
/// and use them. Nothing that was written is lost or read twice.
#[tokio::test(flavor = "current_thread")]
async fn open_clients_use_the_partitions_a_topic_gets() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster(mode).await;
            let created = create(&cluster).await;
            let links = links(&cluster).await;
            let mut written = write(&links, "created", 0, 12).await;
            let mut first = writer(&links).await;
            let mut second = first.try_clone().unwrap();
            let config = TopicReaderConfig::default();
            let opened = TopicReader::open(links.clone(), "created", config);
            let mut reader = opened.await.unwrap();
            let mut seen = payloads(&mut reader, 12).await;
            let checkpoint = reader.checkpoint();
            let own = member_links(&cluster).await;
            let mut early = member(&own, GroupStart::Earliest).await;
            let mut worked = work(&mut [&mut early], 12).await;

            grow(cluster.brokers.last().unwrap(), &created).await;
            settled(&cluster.brokers, &[ready(&created, GROWN)]).await;
            let mut after = follow(&mut first, 1).await;
            after.extend(write_each(&mut first, 2).await);
            // Its handles share the sequence of a partition.
            after.extend(follow(&mut second, 3).await);
            after.extend(write_each(&mut second, 4).await);
            after.extend(write_each(&mut first, 5).await);

            seen.extend(payloads(&mut reader, after.len()).await);
            reader.close().await.unwrap();
            let other = member_links(&cluster).await;
            let mut joined = member(&other, GroupStart::Earliest).await;
            worked.extend(work(&mut [&mut early, &mut joined], after.len()).await);
            // One that stopped before goes on with the new partitions too.
            let config = TopicReaderConfig {
                start: ReaderStart::Checkpoint(checkpoint),
                ..TopicReaderConfig::default()
            };
            let opened = TopicReader::open(links.clone(), "created", config);
            let mut resumed = opened.await.unwrap();
            let rest = payloads(&mut resumed, after.len()).await;
            assert_eq!(sorted(rest), sorted(after.clone()));
            written.extend(after);
            assert_eq!(sorted(seen), sorted(written.clone()));
            assert_eq!(sorted(worked), sorted(written));

            resumed.close().await.unwrap();
            for reader in [early, joined] {
                reader.close().await.unwrap();
            }
            first.close().await.unwrap();
            second.close().await.unwrap();
            for links in [own, other, links] {
                links.shutdown().await.unwrap();
            }
            cluster.shutdown().await;
        }
    })
    .await
    .expect("clients made no bounded progress while a topic grew");
}

/// What a topic has when its group starts at the end is behind the group. What
/// comes into a partition added later is not, whenever a member hears of it.
#[tokio::test(flavor = "current_thread")]
async fn a_group_that_starts_at_the_end_reads_all_of_the_added_partitions() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let cluster = cluster(mode).await;
            let created = create(&cluster).await;
            let links = links(&cluster).await;
            write(&links, "created", 0, 12).await;
            let own = member_links(&cluster).await;
            let mut late = member(&own, GroupStart::Latest).await;
            while own
                .inspect_group("created", "workers")
                .await
                .unwrap()
                .is_none()
            {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }

            grow(&cluster.brokers[0], &created).await;
            let mut writer = writer(&links).await;
            let mut added = Vec::new();
            for number in PARTITIONS..GROWN {
                let (input, body) = record(1, number as u8);
                let sent = writer.send_to_partition(input, number).await;
                sent.unwrap().confirmed().await.unwrap();
                added.push(body);
            }
            assert_eq!(work(&mut [&mut late], added.len()).await, sorted(added));
            writer.close().await.unwrap();
            late.close().await.unwrap();
            for links in [own, links] {
                links.shutdown().await.unwrap();
            }
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a group made no bounded progress while its topic grew");
}

/// A topic of the configuration has what that says. A created one never has
/// fewer partitions than before, nor more than there is room for. What it got
/// outlasts a restart, with the position of its group.
#[tokio::test(flavor = "current_thread")]
async fn a_topic_keeps_the_partitions_it_got_and_gets_no_others() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            let created = create(&cluster).await;
            let consoles = admins(&cluster).await;
            let Reply::Topics(topics) = ask(&consoles[0], Request::Topics).await else {
                panic!("no topics");
            };
            let configured = topics.rows.iter().find(|row| row.name == "orders").unwrap();
            let request = |topic, partitions| Request::AddPartitions { topic, partitions };
            let asked = ask(&consoles[0], request(configured.id, 100)).await;
            refused(&asked, "the configuration sets the partition count");
            let asked = ask(&consoles[0], request(created.id, PARTITIONS - 1)).await;
            refused(&asked, "no partition ever goes");
            let asked = ask(&consoles[0], request(created.id, GROWN)).await;
            assert_eq!(asked, Reply::PartitionsAdded);
            for broker in &cluster.brokers {
                let add = |id, partitions| broker.add_partitions(id, partitions);
                assert_eq!(add(created.id, GROWN).await, Ok(()));
                assert_eq!(add(created.id, GROWN + 1).await, Err(ChangeError::Full));
                assert!(matches!(
                    add(created.id, PARTITIONS).await,
                    Err(ChangeError::Invalid(_))
                ));
                let unknown = TopicId::from_bytes([9; 16]);
                assert_eq!(add(unknown, 9).await, Err(ChangeError::Unknown));
            }
            settled(&cluster.brokers, &[ready(&created, GROWN)]).await;
            let client = links(&cluster).await;
            let mut written = write(&client, "created", 0, 24).await;
            let own = member_links(&cluster).await;
            let mut worker = member(&own, GroupStart::Earliest).await;
            assert_eq!(work(&mut [&mut worker], 24).await, sorted(written.clone()));
            worker.close().await.unwrap();
            for links in [own, client] {
                links.shutdown().await.unwrap();
            }
            for admin in consoles {
                admin.close().await;
            }

            let mut images = Vec::new();
            for index in (0..cluster.brokers.len()).rev() {
                images.push(cluster.stop(index).await);
            }
            for (index, image) in images.into_iter().rev().enumerate() {
                cluster.restore_clean(index, image).await;
            }
            for broker in &cluster.brokers {
                broker.ready().await.unwrap();
            }
            settled(&cluster.brokers, &[ready(&created, GROWN)]).await;
            let client = links(&cluster).await;
            let own = member_links(&cluster).await;
            let mut worker = member(&own, GroupStart::Earliest).await;
            let more = write(&client, "created", 1, 24).await;
            assert_eq!(work(&mut [&mut worker], 24).await, sorted(more.clone()));
            written.extend(more);
            assert_eq!(read(&client, "created", 48).await, sorted(written));
            worker.close().await.unwrap();
            for links in [own, client] {
                links.shutdown().await.unwrap();
            }
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a grown topic made no bounded progress over a restart");
}

/// The broker that was down takes its copies of the added partitions, and leads
/// them and the coordinator of a group whose plan it did not see.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_that_was_down_follows_a_topic_that_grew() {
    tokio::time::timeout(Duration::from_secs(120), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let created = create(&cluster).await;
        let links = links(&cluster).await;
        let mut written = write(&links, "created", 0, 12).await;
        let own = member_links(&cluster).await;
        let mut worker = member(&own, GroupStart::Earliest).await;
        let mut received = work(&mut [&mut worker], 12).await;

        let image = cluster.stop(2).await;
        grow(&cluster.brokers[1], &created).await;
        settled(&cluster.brokers[..2], &[ready(&created, GROWN)]).await;
        written.extend(write(&links, "created", 1, 24).await);
        received.extend(work(&mut [&mut worker], 24).await);

        cluster.restore_clean(2, image).await;
        cluster.brokers[2].ready().await.unwrap();
        settled(&cluster.brokers, &[ready(&created, GROWN)]).await;
        let consoles = admins(&cluster).await;
        for number in 0..GROWN {
            let partition = TopicSpec {
                partitions: GROWN,
                ..created.clone()
            };
            move_leader(&cluster, &consoles, partition.group(number), 2).await;
        }
        written.extend(write(&links, "created", 2, 24).await);
        received.extend(work(&mut [&mut worker], 24).await);
        assert_eq!(read(&links, "created", 60).await, sorted(written.clone()));
        assert_eq!(sorted(received), sorted(written));
        worker.close().await.unwrap();
        for admin in consoles {
            admin.close().await;
        }
        for links in [own, links] {
            links.shutdown().await.unwrap();
        }
        cluster.shutdown().await;
    })
    .await
    .expect("a broker that was down made no bounded progress");
}

/// A broker loses power at different points while it creates its copies of the
/// added partitions, or tells the others that the topic has them. The topic
/// has what it had, and all of it on every broker in the end.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_that_loses_power_while_a_topic_grows_finishes_that_at_restart() {
    tokio::time::timeout(Duration::from_secs(120), async {
        for mode in [DeploymentMode::Single, DeploymentMode::Three] {
            let mut cluster = cluster(mode).await;
            let topic = TopicSpec {
                partitions: 1,
                ..spec(1, "created")
            };
            assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
            settled(&cluster.brokers, &[ready(&topic, 1)]).await;
            let client = links(&cluster).await;
            let mut written = write(&client, "created", 0, 6).await;
            client.shutdown().await.unwrap();
            let cut = cluster.brokers.len() - 1;
            // Device events on the broker from the request to the power loss.
            for (partitions, events) in (2..=GROWN).zip([1, 4, 9, 13, 18]) {
                let from = cluster.controls[cut].physical_events();
                let growing = cluster.brokers[0].add_partitions(topic.id, partitions);
                let crashing = async {
                    while cluster.controls[cut].physical_events() < from + events
                        && cluster.brokers[cut].topics() != [ready(&topic, partitions)]
                    {
                        tokio::time::sleep(Duration::from_micros(100)).await;
                    }
                    cluster.crash(cut, true).await;
                };
                let (grown, ()) = tokio::join!(growing, crashing);
                assert!(cut == 0 || grown == Ok(()), "{grown:?}");
                cluster.brokers[cut].ready().await.unwrap();
                // A single broker may not have recorded the request.
                let again = cluster.brokers[cut].add_partitions(topic.id, partitions);
                assert_eq!(again.await, Ok(()));
                settled(&cluster.brokers, &[ready(&topic, partitions)]).await;

                let client = links(&cluster).await;
                written.extend(write(&client, "created", partitions as u8, 12).await);
                let read = read(&client, "created", written.len()).await;
                assert_eq!(read, sorted(written.clone()));
                client.shutdown().await.unwrap();
            }
            cluster.shutdown().await;
        }
    })
    .await
    .expect("a growth cut by a power loss made no bounded progress");
}

/// A broker with `room` bytes left, too few for its copies of the added
/// partitions, goes on with those it has, and makes them once there is room.
/// While it is `stuck`, it cannot remove what it began either.
async fn grows_once_there_is_room(room: usize, stuck: bool) {
    let clock = SdkClock::manual();
    let test = Box::pin(progress(&clock, async {
        let mut cluster = cluster_on(DeploymentMode::Three, Some(clock.clone())).await;
        let created = create(&cluster).await;
        let device = cluster.controls[2].clone();
        device.limit_free_space(Some(room));
        device.fail_removals(stuck);
        grow(&cluster.brokers[0], &created).await;
        let answer = cluster.brokers[2].add_partitions(created.id, GROWN).await;
        assert!(matches!(answer, Err(ChangeError::Failed(_))), "{answer:?}");
        assert_eq!(cluster.brokers[2].topics(), [ready(&created, PARTITIONS)]);
        device.limit_free_space(None);
        device.fail_removals(false);
        settled(&cluster.brokers, &[ready(&created, GROWN)]).await;
        // Its copies carry the topic without one of the others.
        cluster.stop(0).await;
        let links = links(&cluster).await;
        let written = write(&links, "created", 1, 12).await;
        assert_eq!(read(&links, "created", 12).await, sorted(written));
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    }));
    tokio::time::timeout(Duration::from_secs(60), test)
        .await
        .expect("a topic without room to grow made no bounded progress");
}

#[tokio::test(flavor = "current_thread")]
async fn a_topic_grows_on_a_full_device_once_there_is_room() {
    grows_once_there_is_room(0, false).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_topic_grows_after_a_directory_was_all_there_was_room_for() {
    grows_once_there_is_room(6 << 10, true).await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_topic_grows_after_some_of_its_copies_were_all_there_was_room_for() {
    grows_once_there_is_room(5 << 20, true).await;
}

/// Partition writers take the threads of a client in turn, each of which has
/// its own watches. One that hears of the partitions tells the writer.
#[tokio::test(flavor = "current_thread")]
async fn a_writer_with_partitions_on_other_threads_alone_follows_its_topic() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let cluster = cluster(DeploymentMode::Three).await;
        let created = create(&cluster).await;
        let threads = 3.try_into().unwrap();
        let context = cluster.runtime.context().clone();
        let runtime = WriterRuntime::with_context_and_owners(context, threads).unwrap();
        let config = links_config(&cluster, 4 * PARTITIONS as usize);
        let links = BrokerLinks::connect(&runtime, config).await.unwrap();
        // This partition is the first thread's.
        write(&links, "orders", 0, 1).await;
        let mut writer = writer(&links).await;
        let send = async |writer: &mut SharedTopicWriter, wave, number| {
            let (input, body) = record(wave, number as u8);
            let sent = writer.send_to_partition(input, number).await.unwrap();
            sent.confirmed().await.unwrap();
            body
        };
        let mut written = Vec::new();
        for number in 0..2 {
            written.push(send(&mut writer, 0, number).await);
        }
        grow(&cluster.brokers[0], &created).await;
        let mut wave = 1;
        while writer.metadata().partition_count() < GROWN as usize {
            written.push(send(&mut writer, wave, 0).await);
            wave = wave.checked_add(1).expect("it never hears of the new ones");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        written.extend(write_each(&mut writer, 255).await);
        assert_eq!(
            read(&links, "created", written.len()).await,
            sorted(written)
        );
        writer.close().await.unwrap();
        links.shutdown().await.unwrap();
        cluster.shutdown().await;
    })
    .await
    .expect("a writer on other threads made no bounded progress");
}

/// A broker without room does not have the added partitions, and answers first.
/// A reader that names one of them asks the others.
#[tokio::test(flavor = "current_thread")]
async fn a_reader_finds_partitions_that_one_broker_lacks() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let cluster = cluster(DeploymentMode::Three).await;
        let created = create(&cluster).await;
        let device = cluster.controls[0].clone();
        device.limit_free_space(Some(0));
        grow(&cluster.brokers[1], &created).await;
        settled(&cluster.brokers[1..], &[ready(&created, GROWN)]).await;
        assert_eq!(cluster.brokers[0].topics(), [ready(&created, PARTITIONS)]);
        let numbers: Vec<u32> = (0..GROWN).collect();
        let positions = numbers.iter().map(|&n| (n, ozzy_proto::Offset::new(0)));
        let checkpoint = TopicCheckpoint {
            topic: created.id,
            positions: positions.collect(),
        };
        for (start, partitions) in [
            (ReaderStart::Checkpoint(checkpoint), None),
            (ReaderStart::Earliest, Some(numbers)),
        ] {
            let links = links(&cluster).await;
            let config = TopicReaderConfig {
                start,
                partitions,
                ..TopicReaderConfig::default()
            };
            let opened = TopicReader::open(links.clone(), "created", config);
            opened.await.unwrap().close().await.unwrap();
            links.shutdown().await.unwrap();
        }
        device.limit_free_space(None);
        settled(&cluster.brokers, &[ready(&created, GROWN)]).await;
        cluster.shutdown().await;
    })
    .await
    .expect("a reader made no bounded progress with a broker behind");
}

/// The same when the others are not even connected yet, as right after a start of
/// the client. They get until its request timeout.
#[tokio::test(flavor = "current_thread")]
async fn a_reader_finds_partitions_that_only_later_brokers_have() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut cluster = cluster(DeploymentMode::Three).await;
        let created = create(&cluster).await;
        cluster.controls[0].limit_free_space(Some(0));
        grow(&cluster.brokers[1], &created).await;
        settled(&cluster.brokers[1..], &[ready(&created, GROWN)]).await;
        let last = cluster.stop(2).await;
        let images = [(1, cluster.stop(1).await), (2, last)];
        let mut config = links_config(&cluster, 4 * PARTITIONS as usize);
        config.request_timeout = Duration::from_secs(40);
        let links = BrokerLinks::connect(&cluster.runtime, config);
        let links = links.await.unwrap();
        // The only broker there is answers, and has fewer partitions.
        let known = links.topic("created").await.unwrap();
        assert_eq!(known.partition_count(), PARTITIONS as usize);
        let config = TopicReaderConfig {
            start: ReaderStart::Earliest,
            partitions: Some(vec![GROWN - 1]),
            ..TopicReaderConfig::default()
        };
        let opening = TopicReader::open(links.clone(), "created", config);
        let starting = async {
            for (index, image) in images {
                cluster.restore(index, image).await;
            }
        };
        let (opened, ()) = tokio::join!(opening, starting);
        opened.unwrap().close().await.unwrap();
        links.shutdown().await.unwrap();
        cluster.controls[0].limit_free_space(None);
        settled(&cluster.brokers, &[ready(&created, GROWN)]).await;
        cluster.shutdown().await;
    })
    .await
    .expect("a reader made no bounded progress with brokers that start late");
}

/// The plan of a group names every partition, so it gets much larger than the
/// topic needed at first.
#[tokio::test(flavor = "current_thread")]
async fn a_group_reads_a_topic_that_gets_many_partitions() {
    // Too many for a plan sized by the topic's first partition.
    const MANY: u32 = 108;
    tokio::time::timeout(Duration::from_secs(120), async {
        let class = ozzy_config::TopicClass {
            max_partitions: MANY as usize,
            segment_bytes: 1024 * 1024,
            ..class()
        };
        let cluster = cluster_with(DeploymentMode::Single, None, class).await;
        let topic = TopicSpec {
            partitions: 1,
            ..spec(1, "created")
        };
        assert_eq!(cluster.brokers[0].create_topic(&topic).await, Ok(()));
        let mut config = links_config(&cluster, MANY as usize);
        let append = config.append.as_mut().unwrap();
        append.writers = MANY as usize;
        append.bytes *= 8;
        append.records *= 8;
        let links = BrokerLinks::connect(&cluster.runtime, config);
        let links = links.await.unwrap();
        let mut written = write(&links, "created", 0, 3).await;
        let mut config = member_config(&cluster, MANY as usize);
        let (limits, reader) = (config.parameters.receive, config.reader.as_mut().unwrap());
        reader.subscriptions = MANY as usize;
        reader.bytes = reader.reservation_bytes(limits, 1).unwrap();
        let own = BrokerLinks::connect(&cluster.runtime, config);
        let own = own.await.unwrap();
        let mut first = member(&own, GroupStart::Earliest).await;
        let mut read = work(&mut [&mut first], 3).await;

        let more = cluster.brokers[0].add_partitions(topic.id, MANY);
        assert_eq!(more.await, Ok(()));
        let mut writer = writer(&links).await;
        let mut added = Vec::new();
        for number in [MANY / 2, MANY - 1] {
            let (input, body) = record(1, number as u8);
            let sent = writer.send_to_partition(input, number).await;
            sent.unwrap().confirmed().await.unwrap();
            added.push(body);
        }
        read.extend(work(&mut [&mut first], added.len()).await);
        written.extend(added);
        assert_eq!(sorted(read), sorted(written));
        writer.close().await.unwrap();
        first.close().await.unwrap();
        for links in [own, links] {
            links.shutdown().await.unwrap();
        }
        cluster.shutdown().await;
    })
    .await
    .expect("a group made no bounded progress with many partitions");
}
