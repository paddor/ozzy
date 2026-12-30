//! A quiet partition resumes on actual replay input without a timer advance.

use super::*;
use futures::{StreamExt as _, stream::FuturesUnordered};

#[tokio::test(flavor = "current_thread")]
async fn publication_gap_starts_replay_without_waiting_for_refresh() {
    tokio::time::timeout(Duration::from_secs(10), Box::pin(publication_gap()))
        .await
        .unwrap();
}

async fn publication_gap() {
    let (mut harness, links, clock, authority) = setup_shared_profile(&[], 1, Some((1, 4))).await;
    harness.publish = false;
    harness.readers.hold_records = true;
    let mut writer = open_writer(&mut harness, &links).await;
    let mut reader = harness
        .drive(
            TopicReader::open(links.clone(), "orders", TopicReaderConfig::default()),
            true,
        )
        .await
        .unwrap();
    for n in 0..3 {
        let pending = writer
            .send(
                RecordInput::copy_from_slice(MessageId::from_bytes([50 + n; 16]), &[n; 8]),
                None,
            )
            .await
            .unwrap();
        harness.drive(pending.confirmed(), true).await.unwrap();
    }
    let source = reader::Source {
        authority: Authority {
            group_id: harness.groups[0],
            ..authority.authority
        },
        partition: multiple::incarnation(0),
        owner_epoch: 1,
    };
    // Establish and then retire the initial replay subscription using PUB.
    wait_for_request(&mut harness, &mut reader, Opcode::Subscribe).await;
    let first = publication(authority.primary, source, 0, &[(50, 0)], harness.wire);
    links
        .inject_reader_publication(authority.primary, &first)
        .await;
    let record = harness.drive(reader.next(), true).await.unwrap();
    assert_eq!(record.offset, Offset::ZERO);
    drop(record);
    repeat_publication(&links, &mut reader, authority.primary, &first).await;
    wait_for_request(&mut harness, &mut reader, Opcode::Unsubscribe).await;
    harness.readers.hold_records = false;
    links
        .inject_reader_publication(
            authority.primary,
            &publication(authority.primary, source, 2, &[(52, 2)], harness.wire),
        )
        .await;
    let mut repaired = None;
    {
        let mut next = pin!(reader.next());
        for () in rounds() {
            harness.pump(true);
            if let Poll::Ready(record) = futures::poll!(next.as_mut()) {
                repaired = Some(record.unwrap());
                break;
            }
            tokio::task::yield_now().await;
        }
    }
    let repaired =
        repaired.expect("observed PUB gap must start PEER repair before the refresh timer");
    assert_eq!(
        (repaired.offset, repaired.message_id),
        (Offset::new(1), MessageId::from_bytes([51; 16]))
    );
    drop(repaired);
    let last = harness.drive(reader.next(), true).await.unwrap();
    assert_eq!(
        (last.offset, last.message_id),
        (Offset::new(2), MessageId::from_bytes([52; 16]))
    );
    drop(last);
    assert_eq!(clock.now(), Duration::ZERO);
    assert_eq!(reader.checkpoint().positions, vec![(0, Offset::new(3))]);
    harness.drive(reader.close(), true).await.unwrap();
    harness.drive(writer.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn quiet_partition_replay_wakes_after_canceled_read_without_clock_advance() {
    tokio::time::timeout(Duration::from_secs(10), Box::pin(scenario()))
        .await
        .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn a_record_queued_behind_a_duplicate_needs_no_further_input() {
    let scenario = async {
        let (mut harness, links, clock, authority) =
            setup_shared_profile(&[], 1, Some((2, 4))).await;
        harness.publish = false;
        harness.readers.hold_records = true;
        let mut writer = open_writer(&mut harness, &links).await;
        let open = TopicReader::open(links.clone(), "orders", TopicReaderConfig::default());
        let mut reader = harness.drive(open, true).await.unwrap();
        for n in 0..2 {
            pressure::append(&mut harness, &mut writer, n).await;
        }
        let broker = authority.primary;
        let source = reader::Source {
            authority: Authority {
                group_id: harness.groups[0],
                ..authority.authority
            },
            partition: multiple::incarnation(0),
            owner_epoch: 1,
        };
        wait_for_request(&mut harness, &mut reader, Opcode::Subscribe).await;
        let first = publication(broker, source, 0, &[(50, 0)], harness.wire);
        links.inject_reader_publication(broker, &first).await;
        drop(harness.drive(reader.next(), true).await.unwrap());

        let second = publication(broker, source, 1, &[(51, 1)], harness.wire);
        for message in [&first, &second] {
            links.inject_reader_publication(broker, message).await;
        }
        let record = reader.try_next().unwrap().expect("both are received");
        assert_eq!(record.offset, Offset::new(1));
        assert_eq!(clock.now(), Duration::ZERO);
        drop(record);
        harness.drive(reader.close(), true).await.unwrap();
        harness.drive(writer.close(), true).await.unwrap();
        harness.drive(links.shutdown(), true).await.unwrap();
        harness.shutdown().await;
    };
    let scenario = Box::pin(scenario);
    (tokio::time::timeout(Duration::from_secs(10), scenario).await).unwrap();
}

pub(super) async fn open_writer(harness: &mut Harness, links: &BrokerLinks) -> SharedTopicWriter {
    harness
        .drive(
            SharedTopicWriter::open_with_producer(
                links,
                "orders",
                ProducerId::from_bytes([40; 16]),
                SharedTopicWriterConfig::new(harness.wire),
                appends::retry(),
            ),
            true,
        )
        .await
        .unwrap()
}

/// Bring the last publication as often as it takes to end replay. The link
/// queues one frame per subscription, so they come one at a time.
pub(super) async fn repeat_publication(
    links: &BrokerLinks,
    reader: &mut TopicReader,
    broker: NodeId,
    last: &Message,
) {
    for _ in 1..ozzy_core::live::LIVE_RUN {
        links.inject_reader_publication(broker, last).await;
        assert!(reader.try_next().unwrap().is_none(), "a duplicate");
    }
}

pub(super) async fn wait_for_request(
    harness: &mut Harness,
    reader: &mut TopicReader,
    opcode: Opcode,
) {
    let mut next = pin!(reader.next());
    for () in rounds() {
        harness.pump(true);
        // The broker may have answered already: do not poll the reader again.
        if harness.readers.requests.iter().any(|(op, _)| *op == opcode) {
            return;
        }
        assert!(futures::poll!(next.as_mut()).is_pending());
        tokio::task::yield_now().await;
    }
    panic!("reader did not request {opcode:?}");
}

fn subscribes(harness: &Harness) -> usize {
    let requests = harness.readers.requests.iter();
    requests
        .filter(|(opcode, _)| *opcode == Opcode::Subscribe)
        .count()
}

async fn scenario() {
    let (mut harness, links, clock, _) = setup_shared_profile(&[], 2, Some((1, 4))).await;
    harness.publish = false;
    let mut reader = harness
        .drive(
            TopicReader::open(links.clone(), "orders", TopicReaderConfig::default()),
            true,
        )
        .await
        .unwrap();
    {
        let mut next = pin!(reader.next());
        let deadline = std::time::Instant::now() + SETTLE;
        while subscribes(&harness) < 2 {
            harness.pump(true);
            assert!(futures::poll!(next.as_mut()).is_pending());
            assert!(std::time::Instant::now() < deadline, "no subscriptions");
            tokio::task::yield_now().await;
        }
        // The initial route watch may arrive after the first poll. Let that
        // initial refresh settle before testing a quiet established replay.
        clock.advance(Duration::from_millis(100)).unwrap();
        for _ in 0..1000 {
            harness.pump(true);
            assert!(futures::poll!(next.as_mut()).is_pending());
            tokio::task::yield_now().await;
        }
    }
    assert_eq!(subscribes(&harness), 2, "one replay subscription each");
    let quiet_at = clock.now();
    assert_eq!(
        reader.checkpoint().positions,
        vec![(0, Offset::ZERO), (1, Offset::ZERO)]
    );
    let mut writer = harness
        .drive(
            SharedTopicWriter::open_with_producer(
                &links,
                "orders",
                ProducerId::from_bytes([40; 16]),
                SharedTopicWriterConfig::new(harness.wire),
                appends::retry(),
            ),
            true,
        )
        .await
        .unwrap();
    for number in 0..2 {
        let key = (0_u32..100)
            .map(u32::to_be_bytes)
            .find(|key| writer.metadata().keyed_partition(key).number == number)
            .unwrap();
        let id = MessageId::from_bytes([50 + number as u8; 16]);
        let pending = writer
            .send(RecordInput::copy_from_slice(id, b"record"), Some(&key))
            .await
            .unwrap();
        harness.drive(pending.confirmed(), true).await.unwrap();
        let record = harness.drive(reader.next(), true).await.unwrap();
        assert_eq!(record.partition, number);
        assert_eq!(record.offset, Offset::ZERO);
        assert_eq!(record.message_id, id);
        assert_eq!(record.payload[0].as_ref(), b"record");
        assert_eq!(clock.now(), quiet_at);
    }
    assert_eq!(reader.stats().replayed_records, 2);
    assert_eq!(reader.stats().live_records, 0);
    assert_eq!(
        reader.checkpoint().positions,
        vec![(0, Offset::new(1)), (1, Offset::new(1))]
    );
    harness.drive(reader.close(), true).await.unwrap();
    harness.drive(writer.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn received_records_are_delivered_while_another_partition_is_quiet() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (mut harness, links, _, _) = setup_shared_profile(&[], 2, Some((1, 4))).await;
        harness.publish = false;
        let mut writer = harness
            .drive(
                SharedTopicWriter::open_with_producer(
                    &links,
                    "orders",
                    ProducerId::from_bytes([40; 16]),
                    SharedTopicWriterConfig::new(harness.wire),
                    appends::retry(),
                ),
                true,
            )
            .await
            .unwrap();
        let key = (0_u32..100)
            .map(u32::to_be_bytes)
            .find(|key| writer.metadata().keyed_partition(key).number == 0)
            .unwrap();
        let mut pending = Vec::new();
        for n in 0..4 {
            let id = MessageId::from_bytes([50 + n; 16]);
            pending.push(
                writer
                    .send(RecordInput::copy_from_slice(id, b"record"), Some(&key))
                    .await
                    .unwrap(),
            );
        }
        for pending in pending {
            harness.drive(pending.confirmed(), true).await.unwrap();
        }
        assert_eq!(harness.appends.last().unwrap().2.len(), 4);
        let mut reader = harness
            .drive(
                TopicReader::open(links.clone(), "orders", TopicReaderConfig::default()),
                true,
            )
            .await
            .unwrap();
        let first = harness.drive(reader.next(), true).await.unwrap();
        assert_eq!((first.partition, first.offset), (0, Offset::ZERO));
        // The first message carried more than one record. Partition 1 has
        // nothing. No input, timer, or broker turn happens until the reader
        // has delivered what it received.
        let mut next = 1;
        while let Poll::Ready(record) = futures::poll!(pin!(reader.next())) {
            let record = record.unwrap();
            assert_eq!((record.partition, record.offset), (0, Offset::new(next)));
            next += 1;
        }
        assert!(next > 1, "a received record waits for unrelated input");
        while next < 4 {
            let record = harness.drive(reader.next(), true).await.unwrap();
            assert_eq!((record.partition, record.offset), (0, Offset::new(next)));
            next += 1;
        }
        harness.drive(reader.close(), true).await.unwrap();
        harness.drive(writer.close(), true).await.unwrap();
        harness.drive(links.shutdown(), true).await.unwrap();
        harness.shutdown().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn unroutable_first_replay_frame_reopens_at_the_exact_offset() {
    tokio::time::timeout(Duration::from_secs(10), replay_gap())
        .await
        .unwrap();
}

async fn replay_gap() {
    let (mut harness, links, clock, _) = setup_shared_profile(&[], 1, Some((1, 4))).await;
    harness.publish = false;
    let mut writer = open_writer(&mut harness, &links).await;
    for n in 0..8 {
        let pending = writer
            .send(
                RecordInput::copy_from_slice(MessageId::from_bytes([50 + n; 16]), &[n; 8]),
                None,
            )
            .await
            .unwrap();
        harness.drive(pending.confirmed(), true).await.unwrap();
    }
    harness.readers.unroutable_records = 1;
    let mut reader = harness
        .drive(
            TopicReader::open(links.clone(), "orders", TopicReaderConfig::default()),
            true,
        )
        .await
        .unwrap();
    for n in 0..8 {
        let record = harness.drive(reader.next(), true).await.unwrap();
        assert_eq!(record.offset, Offset::new(u64::from(n)));
        assert_eq!(record.message_id, MessageId::from_bytes([50 + n; 16]));
        assert_eq!(record.payload[0].as_ref(), &[n; 8]);
    }
    let subscriptions = harness
        .readers
        .requests
        .iter()
        .filter(|(opcode, _)| *opcode == Opcode::Subscribe)
        .map(|(_, subscription)| *subscription)
        .collect::<Vec<_>>();
    assert_eq!(subscriptions.len(), 2);
    assert_eq!(subscriptions[0].id, subscriptions[1].id);
    assert_ne!(subscriptions[0].generation, subscriptions[1].generation);
    assert_eq!(clock.now(), Duration::ZERO);
    assert_eq!(reader.checkpoint().positions, vec![(0, Offset::new(8))]);
    harness.drive(reader.close(), true).await.unwrap();
    harness.drive(writer.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn unroutable_final_replay_frame_reopens_after_refresh() {
    tokio::time::timeout(Duration::from_secs(10), lost_final_frame())
        .await
        .unwrap();
}

/// The broker owes the replay through the confirmed end in SUBSCRIBED. Its
/// only frame is lost, so no later frame shows the gap: silence must.
async fn lost_final_frame() {
    let (mut harness, links, clock, _) = setup_shared_profile(&[], 1, Some((1, 4))).await;
    harness.publish = false;
    let mut writer = open_writer(&mut harness, &links).await;
    for n in 0..2 {
        let pending = writer
            .send(
                RecordInput::copy_from_slice(MessageId::from_bytes([50 + n; 16]), &[n; 8]),
                None,
            )
            .await
            .unwrap();
        harness.drive(pending.confirmed(), true).await.unwrap();
    }
    harness.readers.unroutable_records = 1;
    let start = crate::replicated::ReaderStart::record_id(0, MessageId::from_bytes([51; 16]));
    let mut reader = harness
        .drive(
            TopicReader::open(
                links.clone(),
                "orders",
                TopicReaderConfig {
                    start,
                    ..TopicReaderConfig::default()
                },
            ),
            true,
        )
        .await
        .unwrap();
    // Socket workers run independently of virtual time. Observe acceptance
    // at the resolved offset and the lost frame before advancing time.
    for () in rounds() {
        harness.pump(true);
        assert!(futures::poll!(pin!(reader.next())).is_pending());
        if harness.readers.unroutable_records == 0
            && reader.checkpoint().positions == [(0, Offset::new(1))]
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(harness.readers.unroutable_records, 0, "no replay frame");
    assert_eq!(reader.checkpoint().positions, vec![(0, Offset::new(1))]);
    let subscribes = |harness: &Harness| {
        harness
            .readers
            .requests
            .iter()
            .filter(|(opcode, _)| *opcode == Opcode::Subscribe)
            .map(|(_, subscription)| *subscription)
            .collect::<Vec<_>>()
    };
    assert_eq!(subscribes(&harness).len(), 1);
    clock.advance(TopicReaderConfig::default().refresh).unwrap();
    let record = harness.drive(reader.next(), true).await.unwrap();
    assert_eq!(record.offset, Offset::new(1));
    assert_eq!(record.message_id, MessageId::from_bytes([51; 16]));
    let subscriptions = subscribes(&harness);
    assert_eq!(subscriptions.len(), 2);
    assert_eq!(subscriptions[0].id, subscriptions[1].id);
    assert_ne!(subscriptions[0].generation, subscriptions[1].generation);
    harness.drive(reader.close(), true).await.unwrap();
    harness.drive(writer.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn try_next_takes_each_received_frame_without_waiting() {
    tokio::time::timeout(Duration::from_secs(10), received_frames())
        .await
        .unwrap();
}

async fn received_frames() {
    let (mut harness, links, _, authority) = setup_shared_profile(&[], 1, Some((1, 4))).await;
    harness.publish = false;
    harness.readers.hold_records = true;
    let mut writer = open_writer(&mut harness, &links).await;
    let mut reader = harness
        .drive(
            TopicReader::open(links.clone(), "orders", TopicReaderConfig::default()),
            true,
        )
        .await
        .unwrap();
    for n in 0..4 {
        let pending = writer
            .send(
                RecordInput::copy_from_slice(MessageId::from_bytes([50 + n; 16]), &[n; 8]),
                None,
            )
            .await
            .unwrap();
        harness.drive(pending.confirmed(), true).await.unwrap();
    }
    let source = reader::Source {
        authority: Authority {
            group_id: harness.groups[0],
            ..authority.authority
        },
        partition: multiple::incarnation(0),
        owner_epoch: 1,
    };
    // A run of live frames retires the replay subscription.
    wait_for_request(&mut harness, &mut reader, Opcode::Subscribe).await;
    let first = publication(authority.primary, source, 0, &[(50, 0)], harness.wire);
    links
        .inject_reader_publication(authority.primary, &first)
        .await;
    let record = harness.drive(reader.next(), true).await.unwrap();
    assert_eq!(record.offset, Offset::ZERO);
    drop(record);
    repeat_publication(&links, &mut reader, authority.primary, &first).await;
    wait_for_request(&mut harness, &mut reader, Opcode::Unsubscribe).await;
    // Each further frame is received while nobody polls the reader, and
    // is ready without a broker turn or a wait. The link queues one frame
    // per subscription, so they come one at a time.
    for n in 1..4_u8 {
        let frame = publication(
            authority.primary,
            source,
            u64::from(n),
            &[(50 + n, n)],
            harness.wire,
        );
        links
            .inject_reader_publication(authority.primary, &frame)
            .await;
        let record = reader
            .try_next()
            .unwrap()
            .expect("a received frame is ready");
        assert_eq!(record.offset, Offset::new(u64::from(n)));
        assert_eq!(record.payload[0].as_ref(), &[n; 8]);
    }
    assert!(reader.try_next().unwrap().is_none());
    harness.drive(reader.close(), true).await.unwrap();
    harness.drive(writer.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

/// Thousands of quiet partitions would otherwise keep a broker busy with
/// lookups that tell nothing new.
#[tokio::test(flavor = "current_thread")]
async fn quiet_partitions_rarely_ask_for_the_routes_they_use() {
    tokio::time::timeout(Duration::from_secs(10), quiet_routes())
        .await
        .unwrap();
}

async fn quiet_routes() {
    let (mut harness, links, clock, _) = setup_shared_profile(&[], 2, Some((1, 4))).await;
    let opening = TopicReader::open(links.clone(), "orders", TopicReaderConfig::default());
    let mut reader = harness.drive(opening, true).await.unwrap();
    harness.drive(reader.subscribed(), true).await.unwrap();
    let asked = harness.snapshots;
    let refresh = TopicReaderConfig::default().refresh;
    for _ in 1..64 {
        clock.advance(clock.now() + refresh).unwrap();
        for _ in 0..20 {
            harness.pump(true);
            assert!(futures::poll!(pin!(reader.next())).is_pending());
            tokio::task::yield_now().await;
        }
    }
    assert_eq!(harness.snapshots, asked);
    clock.advance(clock.now() + refresh).unwrap();
    for () in rounds() {
        harness.pump(true);
        assert!(futures::poll!(pin!(reader.next())).is_pending());
        if harness.snapshots == asked + 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(harness.snapshots, asked + 2, "one lookup for each");
    assert_eq!(subscribes(&harness), 2);
    harness.drive(reader.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_record_of_any_of_many_partitions_needs_no_further_input() {
    const PARTITIONS: usize = 40;
    let scenario = async {
        let (mut harness, links, clock, _) =
            setup_shared_profile(&[], PARTITIONS, Some((1, PARTITIONS))).await;
        harness.publish = false;
        let mut writer = open_writer(&mut harness, &links).await;
        let open = TopicReader::open(links.clone(), "orders", TopicReaderConfig::default());
        let mut reader = harness.drive(open, true).await.unwrap();
        harness.drive(reader.subscribed(), true).await.unwrap();
        for number in 0..PARTITIONS as u32 {
            // The reader waits when the record comes. No other record follows
            // and no time passes. As in a runtime, only a wake has the read
            // polled again.
            let mut reads = FuturesUnordered::from_iter([reader.next()]);
            assert!(futures::poll!(reads.next()).is_pending());
            let id = MessageId::from_bytes([50 + number as u8; 16]);
            let record = RecordInput::copy_from_slice(id, b"record");
            let pending = writer.send_to_partition(record, number).await.unwrap();
            harness.drive(pending.confirmed(), true).await.unwrap();
            let record = harness.drive(reads.next(), true).await.unwrap().unwrap();
            drop(reads);
            assert_eq!((record.partition, record.message_id), (number, id));
            harness.publications.clear();
        }
        assert_eq!(clock.now(), Duration::ZERO);
        harness.drive(reader.close(), true).await.unwrap();
        harness.drive(writer.close(), true).await.unwrap();
        harness.drive(links.shutdown(), true).await.unwrap();
        harness.shutdown().await;
    };
    let scenario = Box::pin(scenario);
    (tokio::time::timeout(Duration::from_secs(20), scenario).await).unwrap();
}
