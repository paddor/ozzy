//! Offsets that a transaction commits: whom the group takes them from, and
//! when they count.

use super::offsets::{commit_of, committed, flush, offsets};
use super::*;
use crate::groups::record::{self, Mark, MarkKey};

const OK: [i16; 2] = [error::NONE; 2];

/// A commit of `offset` for "g" in a transaction of producer 7 in `epoch`.
fn commit_in(epoch: i16, generation: i32, member: &str, offset: i64) -> Commit<'_> {
    let mut commit = commit_of("g", generation, member, offset);
    commit.transaction = Some((7, epoch));
    commit
}

/// Commit `offset` for "g" outside of members, in a transaction of `epoch`.
/// Gives the offset of the last record that says so.
fn stored(coordinator: &mut Coordinator, epoch: i16, offset: i64) -> u64 {
    let at = Instant::now();
    let commit = commit_in(epoch, sentinel::NO_GENERATION, "", offset);
    let Committing::Held(mut held) = coordinator.commit(at, 1_000, &commit) else {
        panic!("answered once stored");
    };
    let sent = flush(coordinator, at, true);
    assert_eq!(held.try_recv().unwrap(), OK);
    sent[1].id
}

/// Read the mark of producer 7's transaction `number` behind the record at
/// `after`.
fn mark(coordinator: &mut Coordinator, after: u64, (number, epoch, committed): (u64, i16, bool)) {
    let (group, producer) = ("g".to_owned(), 7);
    let mark = Value::Mark(Mark {
        number,
        epoch,
        committed,
        time: 1_000,
    });
    let parts = record::encode(&Key::Mark(MarkKey { group, producer }), Some(&mark), 1024);
    let said = record::read(&parts).unwrap().unwrap();
    coordinator.load(Instant::now(), said, after, 100);
}

/// The codes and offsets that a consumer gets that waits for transactions.
fn stable(coordinator: &Coordinator) -> Vec<(i16, i64)> {
    let asked = FetchGroup {
        group: "g",
        topics: Some(vec![("t", vec![0, 1])]),
        stable: true,
    };
    let fetched = coordinator.fetch(&asked);
    let partitions = fetched[0].1.iter();
    partitions
        .map(|given| (given.error, given.offset))
        .collect()
}

#[test]
fn offsets_wait_for_the_mark_of_their_transaction() {
    let at = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let plain = commit_of("g", sentinel::NO_GENERATION, "", 3);
    assert_eq!(committed(&mut coordinator, at, &plain), OK);
    for (number, commit, kept) in [(1, false, 3), (2, true, 6)] {
        stored(&mut coordinator, 0, 5);
        // The last one of a transaction counts.
        let last = stored(&mut coordinator, 0, 6);
        assert_eq!(offsets(&coordinator, "g"), [3, 3], "an open one");
        let waits = (error::UNSTABLE_OFFSET_COMMIT, sentinel::NO_OFFSET);
        assert_eq!(stable(&coordinator), [waits; 2]);
        mark(&mut coordinator, last, (number, 0, commit));
        assert_eq!(offsets(&coordinator, "g"), [kept; 2]);
        assert_eq!(stable(&coordinator), [(error::NONE, kept); 2]);
    }
}

#[test]
fn a_transaction_commits_for_members_or_for_nobody_in_particular() {
    let at = Instant::now();
    let (mut coordinator, member) = one_member(at);
    let mut code = |commit: &Commit<'_>| {
        let codes = committed(&mut coordinator, at, commit);
        assert_eq!(codes[0], codes[1]);
        codes[0]
    };
    // As older clients do, that name no member.
    assert_eq!(code(&commit_in(0, sentinel::NO_GENERATION, "", 5)), 0);
    assert_eq!(code(&commit_in(0, 1, &member, 5)), 0);
    let stale = code(&commit_in(0, 2, &member, 5));
    assert_eq!(stale, error::ILLEGAL_GENERATION);
    let stranger = code(&commit_in(0, 1, "who", 5));
    assert_eq!(stranger, error::UNKNOWN_MEMBER_ID);
}

#[test]
fn an_older_epoch_commits_nothing_after_a_mark() {
    let at = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    // The group hears of the producer from the mark alone.
    mark(&mut coordinator, 0, (4, 3, false));
    let late = commit_in(2, sentinel::NO_GENERATION, "", 5);
    let refused = committed(&mut coordinator, at, &late);
    assert_eq!(refused, [error::INVALID_PRODUCER_EPOCH; 2]);
    stored(&mut coordinator, 3, 5);
}

#[test]
fn what_no_mark_settles_expires_and_so_do_marks() {
    const HOUR: i64 = 3_600_000;
    let at = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let last = stored(&mut coordinator, 0, 5);
    mark(&mut coordinator, last, (1, 0, true));
    stored(&mut coordinator, 0, 9);
    coordinator.sweep(23 * HOUR);
    assert_eq!(flush(&mut coordinator, at, true).len(), 0);
    coordinator.sweep(24 * HOUR + 1_000);
    assert_eq!(flush(&mut coordinator, at, true).len(), 2, "both waiting");
    assert_eq!(stable(&coordinator), [(error::NONE, 5); 2]);
    coordinator.sweep(24 * 7 * HOUR + 1_000);
    assert_eq!(flush(&mut coordinator, at, true).len(), 1, "the mark");
    // The group was first seen empty after its last commit.
    coordinator.sweep(24 * 8 * HOUR);
    assert_eq!(flush(&mut coordinator, at, true).len(), 2, "its offsets");
    coordinator.sweep(24 * 8 * HOUR);
    assert_eq!(coordinator.list().count(), 0);
}
