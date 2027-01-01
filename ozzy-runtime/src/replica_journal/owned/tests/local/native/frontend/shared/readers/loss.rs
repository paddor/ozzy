//! A publication without room in the reader's own inbox is repaired at once.

use super::wake::{open_writer, repeat_publication, wait_for_request};
use super::*;
use omq_tokio::{MonitorEvent, MonitorStream};

#[tokio::test(flavor = "current_thread")]
async fn the_last_publication_lost_to_a_full_inbox_is_replayed_without_waiting() {
    tokio::time::timeout(Duration::from_secs(10), Box::pin(full_inbox()))
        .await
        .unwrap();
}

async fn full_inbox() {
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
        pressure::append(&mut harness, &mut writer, n).await;
    }
    let source = reader::Source {
        authority: Authority {
            group_id: harness.groups[0],
            ..authority.authority
        },
        partition: multiple::incarnation(0),
        owner_epoch: 1,
    };
    let broker = authority.primary;
    let record = |n: u8, wire| publication(broker, source, n.into(), &[(50 + n, n)], wire);
    wait_for_request(&mut harness, &mut reader, Opcode::Subscribe).await;
    let first = record(0, harness.wire);
    links.inject_reader_publication(broker, &first).await;
    let delivered = harness.drive(reader.next(), true).await.unwrap();
    assert_eq!(delivered.offset, Offset::ZERO);
    drop(delivered);
    repeat_publication(&links, &mut reader, broker, &first).await;
    wait_for_request(&mut harness, &mut reader, Opcode::Unsubscribe).await;
    harness.readers.hold_records = false;

    // The inbox has room for one publication. No later one shows the gap.
    for n in 1..3 {
        let message = record(n, harness.wire);
        links.inject_reader_publication(broker, &message).await;
    }
    for n in 1..3_u8 {
        let mut next = pin!(reader.next());
        let mut delivered = None;
        for () in rounds() {
            harness.pump(true);
            if let Poll::Ready(record) = futures::poll!(next.as_mut()) {
                delivered = Some(record.unwrap());
                break;
            }
            tokio::task::yield_now().await;
        }
        let delivered = delivered.expect("a known loss must not wait for silence");
        assert_eq!(
            (delivered.offset, delivered.message_id),
            (Offset::new(n.into()), MessageId::from_bytes([50 + n; 16]))
        );
    }
    assert_eq!(clock.now(), Duration::ZERO);
    let stats = reader.stats();
    assert_eq!((stats.live_records, stats.replayed_records), (2, 1));
    harness.drive(reader.close(), true).await.unwrap();
    harness.drive(writer.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

/// The reader learns of a loss while it still cancels its last replay. The
/// next one is due once that is done, also if a publication comes just then.
#[tokio::test(flavor = "current_thread")]
async fn a_publication_after_a_loss_does_not_put_off_the_replay() {
    tokio::time::timeout(Duration::from_secs(10), Box::pin(loss_while_canceling()))
        .await
        .unwrap();
}

async fn loss_while_canceling() {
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
    for n in 0..4 {
        pressure::append(&mut harness, &mut writer, n).await;
    }
    let source = reader::Source {
        authority: Authority {
            group_id: harness.groups[0],
            ..authority.authority
        },
        partition: multiple::incarnation(0),
        owner_epoch: 1,
    };
    let broker = authority.primary;
    let record = |n: u8, wire| publication(broker, source, n.into(), &[(50 + n, n)], wire);
    wait_for_request(&mut harness, &mut reader, Opcode::Subscribe).await;
    let first = record(0, harness.wire);
    links.inject_reader_publication(broker, &first).await;
    assert_eq!(
        harness.drive(reader.next(), true).await.unwrap().offset,
        Offset::ZERO
    );
    repeat_publication(&links, &mut reader, broker, &first).await;
    harness.readers.hold_records = false;

    // The broker has not seen the UNSUBSCRIBE. There is room for one of these.
    for _ in 0..2 {
        let message = record(1, harness.wire);
        links.inject_reader_publication(broker, &message).await;
    }
    assert_eq!(reader.try_next().unwrap().unwrap().offset, Offset::new(1));
    assert!(reader.try_next().unwrap().is_none());
    for () in rounds() {
        harness.pump(true);
        let mut requests = harness.readers.requests.iter();
        if requests.any(|(opcode, _)| *opcode == Opcode::Unsubscribe) {
            break;
        }
        tokio::task::yield_now().await;
    }
    let message = record(2, harness.wire);
    for _ in 0..100 {
        harness.pump(true);
        tokio::task::yield_now().await;
    }
    links.inject_reader_publication(broker, &message).await;
    for n in 2..4_u8 {
        let mut next = pin!(reader.next());
        let mut delivered = None;
        for () in rounds() {
            if let Poll::Ready(record) = futures::poll!(next.as_mut()) {
                delivered = Some(record.unwrap());
                break;
            }
            harness.pump(true);
            tokio::task::yield_now().await;
        }
        let delivered = delivered.expect("the replay must not wait for its turn again");
        assert_eq!(delivered.offset, Offset::new(n.into()));
    }
    assert_eq!(clock.now(), Duration::ZERO);
    harness.drive(reader.close(), true).await.unwrap();
    harness.drive(writer.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

/// The data connection takes the last record with it. The broker knows nothing
/// of it, and no later record shows the gap.
#[tokio::test(flavor = "current_thread")]
async fn the_last_record_lost_with_its_connection_is_replayed_without_another_one() {
    tokio::time::timeout(Duration::from_secs(10), Box::pin(lost_connection()))
        .await
        .unwrap();
}

async fn lost_connection() {
    let (mut harness, links, clock, _) = setup_shared_profile(&[], 1, Some((1, 4))).await;
    harness.publish = false;
    let mut writer = open_writer(&mut harness, &links).await;
    let mut reader = harness
        .drive(
            TopicReader::open(links.clone(), "orders", TopicReaderConfig::default()),
            true,
        )
        .await
        .unwrap();
    pressure::append(&mut harness, &mut writer, 0).await;
    let first = harness.drive(reader.next(), true).await.unwrap();
    assert_eq!(first.offset, Offset::ZERO);
    drop(first);

    harness.readers.hold_records = true;
    pressure::append(&mut harness, &mut writer, 1).await;
    for () in rounds() {
        harness.pump(true);
        assert!(reader.try_next().unwrap().is_none());
        if harness.readers.records.pop_front().is_some() {
            break;
        }
        tokio::task::yield_now().await;
    }
    harness.readers.hold_records = false;
    for connection in harness.data_server.connections().await.unwrap() {
        let id = connection.connection_id;
        harness.data_server.disconnect_peer(id).await.unwrap();
    }

    let second = harness.drive(reader.next(), true).await.unwrap();
    assert_eq!(second.offset, Offset::new(1));
    drop(second);
    assert_eq!(clock.now(), Duration::ZERO, "no timer was needed");
    harness.drive(reader.close(), true).await.unwrap();
    harness.drive(writer.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

/// Readers of one client share a SUB socket for each broker. While another one
/// opens and closes, the first must not lose their live topic even for a
/// moment: it would miss a record published then until it asks again.
#[tokio::test(flavor = "current_thread")]
async fn a_reader_keeps_its_live_topic_while_another_opens_and_closes() {
    tokio::time::timeout(Duration::from_secs(10), Box::pin(shared_topic()))
        .await
        .unwrap();
}

async fn shared_topic() {
    let (mut harness, links, clock, _) = setup_shared_profile(&[], 1, Some((2, 4))).await;
    let mut monitor = harness.publisher.monitor();
    let mut writer = open_writer(&mut harness, &links).await;
    let open = || TopicReader::open(links.clone(), "orders", TopicReaderConfig::default());
    let mut first = harness.drive(open(), true).await.unwrap();
    subscribed(&mut harness, &mut first, &mut monitor).await;
    let mut second = harness.drive(open(), true).await.unwrap();
    subscribed(&mut harness, &mut second, &mut monitor).await;
    harness.drive(second.close(), true).await.unwrap();

    pressure::append(&mut harness, &mut writer, 0).await;
    let record = harness.drive(first.next(), true).await.unwrap();
    assert_eq!(record.offset, Offset::ZERO);
    drop(record);
    assert_eq!(clock.now(), Duration::ZERO, "no timer was needed");
    let quiet = monitor.try_recv();
    assert!(quiet.is_err(), "the topic was held all along: {quiet:?}");
    harness.drive(first.close(), true).await.unwrap();
    harness.drive(writer.close(), true).await.unwrap();
    harness.drive(links.shutdown(), true).await.unwrap();
    harness.shutdown().await;
}

/// Wait on `reader` until its client subscribes to a live topic.
async fn subscribed(harness: &mut Harness, reader: &mut TopicReader, monitor: &mut MonitorStream) {
    let subscribed = async {
        let mut next = pin!(reader.next());
        loop {
            tokio::select! {
                record = &mut next => panic!("no record was written: {record:?}"),
                event = monitor.recv() => match event.unwrap() {
                    MonitorEvent::SubscribeReceived { .. } => return,
                    MonitorEvent::UnsubscribeReceived { .. } => panic!("a gap before it"),
                    _ => {}
                }
            }
        }
    };
    harness.drive(subscribed, true).await;
}
