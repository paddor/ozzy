//! Writes in order per key, applied once confirmed, and live records kept
//! ahead of retention.

use super::*;
use crate::api::sentinel;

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
    record::read(&outgoing.parts).unwrap().unwrap()
}

/// Commit `offset` for each of `partitions`.
fn commit(store: &mut Store, partitions: &[i32], offset: i64) -> Committing {
    let offsets = (partitions.iter().enumerate())
        .map(|(slot, partition)| (slot, key(*partition), at(offset)))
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
    assert_eq!(store.written(sent[0].id, true), None);
    assert_eq!(stored(&store, 0), Some(5));
    assert!(answer.try_recv().is_err(), "answered once all are");
    store.written(sent[1].id, false);
    assert_eq!(stored(&store, 1), None);
    assert_eq!(
        answer.try_recv().unwrap(),
        [error::NONE, error::COORDINATOR_NOT_AVAILABLE]
    );
    assert_eq!(store.written(sent[1].id, true), None, "answered once");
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
    store.written(sent[0].id, false);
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
    store.written(next[0].id, true);
    store.written(sent[1].id, true);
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
        store.written(sent[0].id, true);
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
    store.load(&Key::Offset(key(0)), Some(kept.clone()), length);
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
            store.written(outgoing.id, true);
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
    store.load(&Key::Offset(key(0)), Some(Value::Offset(at(1))), 0);
    let _answer = commit(&mut store, &[0], 2);
    // Far past the threshold: the commit's record is the newer one anyway.
    store.skip(RETENTION);
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(sent.len(), 1);
    assert_eq!(says(&sent[0]).1, Some(Value::Offset(at(2))));
    store.written(sent[0].id, true);
    assert_eq!(store.take(RETENTION, usize::MAX), []);
}

#[test]
fn live_records_are_bounded_for_new_keys_only() {
    let mut store = Store::default();
    store.load(&Key::Offset(key(0)), Some(Value::Offset(at(1))), 100);
    let offsets = vec![(0, key(0), at(2)), (1, key(1), at(2))];
    let committing = store.commit(offsets, vec![error::NONE; 2], 10);
    let mut answer = held(committing);
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(sent.len(), 1, "only the live key is written");
    store.written(sent[0].id, true);
    assert_eq!(
        answer.try_recv().unwrap(),
        [error::NONE, error::UNKNOWN_SERVER_ERROR]
    );
}

#[test]
fn a_deletion_is_applied_once_confirmed_and_skipped_behind_a_write() {
    let mut store = Store::default();
    store.load(&Key::Offset(key(0)), Some(Value::Offset(at(1))), 10);
    store.load(&Key::Group("g".to_owned()), None, 10);
    assert!(store.holds("g"));
    store.delete(&Key::Offset(key(0)));
    store.delete(&Key::Offset(key(0)));
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(sent.len(), 1, "one deletion");
    assert_eq!(says(&sent[0]), (Key::Offset(key(0)), None));
    assert_eq!(stored(&store, 0), Some(1));
    store.written(sent[0].id, true);
    assert_eq!(stored(&store, 0), None);
    assert!(!store.holds("g"));
    // A key with a write pending is not deleted under it.
    store.load(&Key::Offset(key(0)), Some(Value::Offset(at(1))), 10);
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
        store.written(sent[0].id, true),
        Some(Done::Image("g".to_owned(), 4, true))
    );
    assert!(store.holds("g"));
    store.image(image);
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(
        store.written(sent[0].id, false),
        Some(Done::Image("g".to_owned(), 4, false))
    );
    store.delete(&Key::Group("g".to_owned()));
    let sent = store.take(RETENTION, usize::MAX);
    assert_eq!(
        store.written(sent[0].id, true),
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
        store.load(&key, Some(Value::Offset(at(1))), 10);
    }
    store.load(&Key::Group("g".to_owned()), None, 10);
    let listed: Vec<_> = (store.offsets("g"))
        .map(|(key, _)| (key.topic.as_str(), key.partition))
        .collect();
    assert_eq!(listed, [("a", 0), ("a", 2), ("b", 1)]);
    assert!(store.holds("h"));
    assert!(!store.holds("f"));
}
