//! Writes in order per key, applied once confirmed, and live records kept
//! ahead of retention.

use super::*;
use crate::api::sentinel;
use crate::groups::record::{Mark, Pending, PendingKey, Said};

fn key(partition: i32) -> OffsetKey {
    OffsetKey {
        group: "g".to_owned(),
        topic: "t".to_owned(),
        partition,
    }
}

fn at(offset: i64) -> Committed {
    Committed {
        offset,
        epoch: sentinel::NO_EPOCH,
        metadata: String::new(),
        time: 0,
    }
}

/// The stored offset of partition `partition`.
fn stored(store: &Store, partition: i32) -> Option<i64> {
    store
        .offset(&Key::Offset(key(partition)))
        .map(|committed| committed.offset)
}

/// What a record to write says.
fn says(outgoing: &Outgoing) -> (Key, Option<Value>) {
    let said = record::read(&outgoing.parts).unwrap().unwrap();
    (said.key, said.value)
}

/// Load the record at `offset`, `bytes` long.
fn load(store: &mut Store, offset: u64, key: Key, value: Option<Value>, bytes: u64) -> bool {
    let said = Said {
        key,
        value,
        repeats: None,
    };
    store.load(said, offset, bytes)
}

/// Commit `offset` for each of `partitions`.
fn commit(store: &mut Store, partitions: &[i32], offset: i64) -> Committing {
    let offsets = (partitions.iter().enumerate())
        .map(|(slot, partition)| {
            let key = Key::Offset(key(*partition));
            (slot, key, Value::Offset(at(offset)))
        })
        .collect();
    store.commit(offsets, vec![error::NONE; partitions.len()], u64::MAX)
}

fn held(committing: Committing) -> oneshot::Receiver<Vec<i16>> {
    match committing {
        Committing::Held(held) => held,
        Committing::Now(codes) => panic!("answered at once: {codes:?}"),
    }
}

const RETENTION: u64 = 1 << 20;

#[test]
fn a_commit_is_applied_and_answered_once_every_offset_is_confirmed() {
    let mut store = Store::default();
    let mut answer = held(commit(&mut store, &[0, 1], 5));
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(sent.len(), 2);
    assert_eq!(says(&sent[0]).0, Key::Offset(key(0)));
    assert_eq!(stored(&store, 0), None, "applied once confirmed");
    assert_eq!(store.written(sent[0].id, Some(1)), None);
    assert_eq!(stored(&store, 0), Some(5));
    assert!(answer.try_recv().is_err(), "answered once all are");
    store.written(sent[1].id, None);
    assert_eq!(stored(&store, 1), None);
    assert_eq!(
        answer.try_recv().unwrap(),
        [error::NONE, error::COORDINATOR_NOT_AVAILABLE]
    );
    assert_eq!(store.written(sent[1].id, Some(1)), None, "answered once");
}

#[test]
fn a_key_s_next_write_waits_for_the_previous_answer() {
    let mut store = Store::default();
    let mut first = held(commit(&mut store, &[0], 1));
    let mut second = held(commit(&mut store, &[0, 1], 2));
    let sent = store.take(RETENTION, usize::MAX);
    let keys: Vec<_> = sent.iter().map(|outgoing| says(outgoing).0).collect();
    assert_eq!(keys, [Key::Offset(key(0)), Key::Offset(key(1))]);
    assert!(
        store.take(RETENTION, usize::MAX).is_empty(),
        "partition 0 waits"
    );
    store.written(sent[0].id, None);
    assert_eq!(
        first.try_recv().unwrap(),
        [error::COORDINATOR_NOT_AVAILABLE]
    );
    let next = store.take(RETENTION, usize::MAX);
    assert_eq!(next.len(), 1);
    assert_eq!(
        says(&next[0]),
        (Key::Offset(key(0)), Some(Value::Offset(at(2))))
    );
    store.written(next[0].id, Some(1));
    store.written(sent[1].id, Some(1));
    assert_eq!(second.try_recv().unwrap(), [error::NONE, error::NONE]);
    assert_eq!((stored(&store, 0), stored(&store, 1)), (Some(2), Some(2)));
}

#[test]
fn a_key_s_writes_go_out_one_at_a_time_in_the_order_made() {
    let mut store = Store::default();
    let answers: Vec<_> = (1..=3)
        .map(|offset| held(commit(&mut store, &[0], offset)))
        .collect();
    for offset in 1..=3 {
        let sent = store.take(RETENTION, usize::MAX);
        assert_eq!(sent.len(), 1, "offset {offset}");
        let expected = (Key::Offset(key(0)), Some(Value::Offset(at(offset))));
        assert_eq!(says(&sent[0]), expected);
        assert_eq!(store.take(RETENTION, usize::MAX), []);
        store.written(sent[0].id, Some(1));
        assert_eq!(stored(&store, 0), Some(offset));
    }
    for mut answer in answers {
        assert_eq!(answer.try_recv().unwrap(), [error::NONE]);
    }
}

#[test]
fn a_live_record_is_written_again_before_retention_reaches_it() {
    let mut store = Store::default();
    let kept = Value::Offset(at(9));
    let parts = record::encode(&Key::Offset(key(0)), Some(&kept), usize::MAX);
    let length = parts.iter().map(Bytes::len).sum::<usize>() as u64;
    load(
        &mut store,
        0,
        Key::Offset(key(0)),
        Some(kept.clone()),
        length,
    );
    // Retention of 16 records: rewritten once 4 came after it.
    let retention = 16 * (length + OVERHEAD);
    let mut rewritten = None;
    for round in 1..=6 {
        let _answer = commit(&mut store, &[1], round);
        let sent = store.take(retention, usize::MAX);
        for outgoing in &sent {
            if says(outgoing) == (Key::Offset(key(0)), Some(kept.clone())) {
                rewritten.get_or_insert(round);
            }
            store.written(outgoing.id, Some(1));
        }
    }
    assert_eq!(rewritten, Some(5), "after 4 records of its size");
    assert_eq!(stored(&store, 0), Some(9));
    // Written again, it is not due for another 4.
    let _answer = commit(&mut store, &[1], 7);
    assert_eq!(store.take(retention, usize::MAX).len(), 1);
}

#[test]
fn a_rewrite_waits_behind_a_pending_commit_of_its_key() {
    let mut store = Store::default();
    let first = Some(Value::Offset(at(1)));
    load(&mut store, 0, Key::Offset(key(0)), first, 0);
    let _answer = commit(&mut store, &[0], 2);
    // Far past the threshold: the commit's record is the newer one anyway.
    store.skip(RETENTION);
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(sent.len(), 1);
    assert_eq!(says(&sent[0]).1, Some(Value::Offset(at(2))));
    store.written(sent[0].id, Some(1));
    assert_eq!(store.take(RETENTION, usize::MAX), []);
}

#[test]
fn live_records_are_bounded_for_new_keys_only() {
    let mut store = Store::default();
    let first = Some(Value::Offset(at(1)));
    load(&mut store, 0, Key::Offset(key(0)), first, 100);
    let offsets = [(0, 0), (1, 1)].map(|(slot, partition)| {
        let key = Key::Offset(key(partition));
        (slot, key, Value::Offset(at(2)))
    });
    let committing = store.commit(offsets.into(), vec![error::NONE; 2], 10);
    let mut answer = held(committing);
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(sent.len(), 1, "only the live key is written");
    store.written(sent[0].id, Some(1));
    assert_eq!(
        answer.try_recv().unwrap(),
        [error::NONE, error::UNKNOWN_SERVER_ERROR]
    );
}

#[test]
fn a_deletion_is_applied_once_confirmed_and_skipped_behind_a_write() {
    let mut store = Store::default();
    let first = || Some(Value::Offset(at(1)));
    load(&mut store, 0, Key::Offset(key(0)), first(), 10);
    load(&mut store, 1, Key::Group("g".to_owned()), None, 10);
    assert!(store.holds("g"));
    store.delete(&Key::Offset(key(0)));
    store.delete(&Key::Offset(key(0)));
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(sent.len(), 1, "one deletion");
    assert_eq!(says(&sent[0]), (Key::Offset(key(0)), None));
    assert_eq!(stored(&store, 0), Some(1));
    store.written(sent[0].id, Some(1));
    assert_eq!(stored(&store, 0), None);
    assert!(!store.holds("g"));
    // A key with a write pending is not deleted under it.
    load(&mut store, 2, Key::Offset(key(0)), first(), 10);
    let _answer = commit(&mut store, &[0], 3);
    store.delete(&Key::Offset(key(0)));
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(sent.len(), 1);
    assert_eq!(says(&sent[0]).1, Some(Value::Offset(at(3))));
}

#[test]
fn an_image_is_live_once_stored_and_reported() {
    let mut store = Store::default();
    let image = super::super::Image {
        group: "g".to_owned(),
        generation: 4,
        protocol_type: None,
        protocol: None,
        leader: None,
        members: Vec::new(),
    };
    store.image(image.clone());
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(
        store.written(sent[0].id, Some(1)),
        Some(Done::Image("g".to_owned(), 4, true))
    );
    assert!(store.holds("g"));
    store.image(image);
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(
        store.written(sent[0].id, None),
        Some(Done::Image("g".to_owned(), 4, false))
    );
    store.delete(&Key::Group("g".to_owned()));
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(
        store.written(sent[0].id, Some(1)),
        Some(Done::Deleted("g".to_owned()))
    );
    assert!(!store.holds("g"));
}

#[test]
fn every_offset_of_a_group_is_listed_in_order() {
    let mut store = Store::default();
    for (group, topic, partition) in [("g", "b", 1), ("g", "a", 2), ("h", "a", 0), ("g", "a", 0)] {
        let key = Key::Offset(OffsetKey {
            group: group.to_owned(),
            topic: topic.to_owned(),
            partition,
        });
        load(&mut store, 0, key, Some(Value::Offset(at(1))), 10);
    }
    load(&mut store, 1, Key::Group("g".to_owned()), None, 10);
    let listed: Vec<_> = (store.offsets("g"))
        .map(|(key, _)| (key.topic.as_str(), key.partition))
        .collect();
    assert_eq!(listed, [("a", 0), ("a", 2), ("b", 1)]);
    assert!(store.holds("h"));
    assert!(!store.holds("f"));
}

/// The pending offset of partition `partition` in a transaction of `producer`.
fn pending_key(producer: i64, partition: i32) -> Key {
    Key::Pending(PendingKey {
        group: "g".to_owned(),
        producer,
        topic: "t".to_owned(),
        partition,
    })
}

fn pending(offset: i64) -> Value {
    pending_of(0, offset)
}

/// An offset of a transaction of this `epoch`.
fn pending_of(epoch: i16, offset: i64) -> Value {
    let offset = at(offset);
    Value::Pending(Pending { epoch, offset })
}

fn mark_key(producer: i64) -> Key {
    let group = "g".to_owned();
    Key::Mark(MarkKey { group, producer })
}

fn mark(number: u64, committed: bool) -> Value {
    mark_of(0, number, committed)
}

fn mark_of(epoch: i16, number: u64, committed: bool) -> Value {
    Value::Mark(Mark {
        number,
        epoch,
        committed,
        time: 0,
    })
}

/// How many offsets wait for the mark of `producer`.
fn waiting(store: &Store, producer: i64) -> usize {
    let facts = store.facts("g");
    facts
        .filter(|(key, _)| matches!(key, Key::Pending(key) if key.producer == producer))
        .count()
}

#[test]
fn a_mark_settles_the_offsets_before_it() {
    let mut store = Store::default();
    load(
        &mut store,
        0,
        Key::Offset(key(0)),
        Some(Value::Offset(at(1))),
        10,
    );
    load(&mut store, 1, pending_key(7, 0), Some(pending(5)), 10);
    load(&mut store, 2, pending_key(7, 1), Some(pending(6)), 10);
    load(&mut store, 3, pending_key(8, 0), Some(pending(9)), 10);
    assert_eq!((stored(&store, 0), stored(&store, 1)), (Some(1), None));
    // Another producer's offsets keep waiting.
    assert!(load(&mut store, 4, mark_key(7), Some(mark(3, true)), 10));
    assert_eq!((stored(&store, 0), stored(&store, 1)), (Some(5), Some(6)));
    assert_eq!((waiting(&store, 7), waiting(&store, 8)), (0, 1));
    // Aborted, they are gone.
    assert!(load(&mut store, 5, mark_key(8), Some(mark(2, false)), 10));
    assert_eq!((stored(&store, 0), waiting(&store, 8)), (Some(5), 0));
    // Those of the next transaction wait for its own mark.
    load(&mut store, 6, pending_key(7, 0), Some(pending(7)), 10);
    assert_eq!((stored(&store, 0), waiting(&store, 7)), (Some(5), 1));
}

#[test]
fn only_the_first_mark_with_a_number_counts() {
    let mut store = Store::default();
    load(&mut store, 0, pending_key(7, 0), Some(pending(5)), 10);
    assert!(load(&mut store, 1, mark_key(7), Some(mark(3, true)), 10));
    load(&mut store, 2, pending_key(7, 0), Some(pending(6)), 10);
    // The gateway that coordinated the transaction before says the same, or
    // something about an even older one.
    assert!(!load(&mut store, 3, mark_key(7), Some(mark(3, true)), 10));
    assert!(!load(&mut store, 4, mark_key(7), Some(mark(2, false)), 10));
    assert_eq!((stored(&store, 0), waiting(&store, 7)), (Some(5), 1));
    assert!(load(&mut store, 5, mark_key(7), Some(mark(6, true)), 10));
    assert_eq!((stored(&store, 0), waiting(&store, 7)), (Some(6), 0));
}

/// A coordinator reads the marks of other gateways while its own writes are on
/// their way, so it can learn of the two in the other order.
#[test]
fn offsets_and_marks_count_in_the_partition_s_order() {
    let mut store = Store::default();
    let slots = |offset| vec![(0, pending_key(7, 0), pending(offset))];
    let first = store.commit(slots(5), vec![error::NONE], u64::MAX);
    let sent = store.take(RETENTION, usize::MAX);
    // The mark is read before the write that it follows is confirmed.
    assert!(load(&mut store, 1, mark_key(7), Some(mark(3, true)), 10));
    assert_eq!(stored(&store, 0), None);
    store.written(sent[0].id, Some(0));
    assert_eq!(held(first).try_recv().unwrap(), [error::NONE]);
    assert_eq!((stored(&store, 0), waiting(&store, 7)), (Some(5), 0));
    // A commit of the group itself between the two came first.
    let own = commit(&mut store, &[0], 8);
    let _late = store.commit(slots(9), vec![error::NONE], u64::MAX);
    let sent = store.take(RETENTION, usize::MAX);
    assert!(load(&mut store, 4, mark_key(7), Some(mark(6, true)), 10));
    store.written(sent[1].id, Some(3));
    assert_eq!(stored(&store, 0), Some(9), "as of the mark");
    store.written(sent[0].id, Some(2));
    assert_eq!(held(own).try_recv().unwrap(), [error::NONE]);
    assert_eq!(stored(&store, 0), Some(9), "the older one stays behind it");
}

#[test]
fn a_repeated_record_counts_as_from_where_it_was() {
    let mut store = Store::default();
    load(
        &mut store,
        5,
        Key::Offset(key(0)),
        Some(Value::Offset(at(1))),
        0,
    );
    store.skip(RETENTION);
    let sent = store.take(RETENTION, usize::MAX);
    let said = record::read(&sent[0].parts).unwrap().unwrap();
    assert_eq!(said.repeats, Some(5));
    store.written(sent[0].id, Some(90));
    // A mark that came before the repeated record, and after the first.
    load(&mut store, 6, pending_key(7, 0), Some(pending(2)), 0);
    load(&mut store, 7, mark_key(7), Some(mark(1, true)), 0);
    assert_eq!(stored(&store, 0), Some(2));
    // Read back, in any order, they come to the same.
    let mut again = Store::default();
    load(&mut again, 6, pending_key(7, 0), Some(pending(2)), 0);
    load(&mut again, 7, mark_key(7), Some(mark(1, true)), 0);
    assert!(!again.load(said, 90, 0));
    assert_eq!(stored(&again, 0), Some(2));
}

/// It may have been stored all the same, and then would wait for the mark of a
/// later transaction.
#[test]
fn an_offset_whose_write_fails_is_deleted() {
    let mut store = Store::default();
    let slots = vec![(0, pending_key(7, 0), pending(5))];
    let mut answer = held(store.commit(slots, vec![error::NONE], u64::MAX));
    let sent = store.take(RETENTION, usize::MAX);
    store.written(sent[0].id, None);
    let refused = [error::COORDINATOR_NOT_AVAILABLE];
    assert_eq!(answer.try_recv().unwrap(), refused);
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(says(&sent[0]), (pending_key(7, 0), None));
    store.written(sent[0].id, Some(2));
    assert!(!store.holds("g"));
}

/// The client asked again meanwhile, and that was stored.
#[test]
fn an_offset_that_was_stored_after_one_whose_write_failed_stays() {
    let mut store = Store::default();
    let slots = || vec![(0, pending_key(7, 0), pending(5))];
    let _first = store.commit(slots(), vec![error::NONE], u64::MAX);
    let mut second = held(store.commit(slots(), vec![error::NONE], u64::MAX));
    let sent = store.take(RETENTION, usize::MAX);
    store.written(sent[0].id, None);
    let sent = store.take(RETENTION, usize::MAX);
    store.written(sent[0].id, Some(1));
    assert_eq!(second.try_recv().unwrap(), [error::NONE]);
    assert_eq!(store.take(RETENTION, usize::MAX), []);
    assert!(load(&mut store, 2, mark_key(7), Some(mark(3, true)), 10));
    assert_eq!(stored(&store, 0), Some(5));
}

/// The write of an offset can take until its transaction was aborted, and must
/// not count for a later one of the same producer.
#[test]
fn an_offset_of_a_fenced_producer_is_gone_however_late_it_comes() {
    let mut store = Store::default();
    load(&mut store, 0, pending_key(7, 0), Some(pending(5)), 10);
    let aborted = Some(mark_of(1, 3, false));
    assert!(load(&mut store, 1, mark_key(7), aborted, 10));
    load(&mut store, 2, pending_key(7, 1), Some(pending(6)), 10);
    assert_eq!(waiting(&store, 7), 0);
    load(&mut store, 3, pending_key(7, 0), Some(pending_of(1, 8)), 10);
    let committed = Some(mark_of(1, 6, true));
    assert!(load(&mut store, 4, mark_key(7), committed, 10));
    assert_eq!((stored(&store, 0), stored(&store, 1)), (Some(8), None));
}
