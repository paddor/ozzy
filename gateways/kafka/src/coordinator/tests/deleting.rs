//! Deleting groups and offsets: Kafka's rules, answers once deleted, and
//! loads after a deletion.

use super::offsets::{commit_of, committed, flush, offsets};
use super::*;
use crate::groups::record;
use crate::offsets::CommitPartition;

/// Kafka's consumer subscription to topic `t`, version 0.
const SUBSCRIBED: &[u8] = &[0, 0, 0, 0, 0, 1, 0, 1, b't', 0xff, 0xff, 0xff, 0xff];

/// The codes of `deleting`, its records answered with `ok`. Gives the
/// records too.
fn settle(
    coordinator: &mut Coordinator,
    at: Instant,
    deleting: Committing,
    ok: bool,
) -> (Vec<i16>, Vec<Outgoing>) {
    match deleting {
        Committing::Now(codes) => (codes, Vec::new()),
        Committing::Held(mut held) => {
            assert!(held.try_recv().is_err(), "answered once deleted");
            let sent = flush(coordinator, at, ok);
            assert!(sent.iter().all(|sent| sent.parts.len() == 1), "keys alone");
            (held.try_recv().unwrap(), sent)
        }
    }
}

/// A commit to `g` in generation 1 of offset 4 for partition 0 of `t`
/// and of `u`.
fn two_topics(member: &str) -> Commit<'_> {
    let partition = vec![CommitPartition {
        partition: 0,
        offset: 4,
        epoch: sentinel::NO_EPOCH,
        metadata: None,
    }];
    Commit {
        group: "g",
        generation: 1,
        member,
        instance: None,
        transaction: None,
        topics: vec![("t", partition.clone()), ("u", partition)],
    }
}

/// The stored offset of partition 0 of `topic` in group `g`.
fn offset_of(coordinator: &Coordinator, topic: &str) -> i64 {
    let asked = FetchGroup {
        group: "g",
        topics: Some(vec![(topic, vec![0])]),
        stable: false,
    };
    coordinator.fetch(&asked)[0].1[0].offset
}

#[test]
fn an_empty_group_goes_with_its_offsets_once_they_are_deleted() {
    let at = Instant::now();
    let (mut coordinator, member) = one_member(at);
    committed(&mut coordinator, at, &commit_of("g", 1, &member, 3));
    committed(
        &mut coordinator,
        at,
        &commit_of("simple", sentinel::NO_GENERATION, "", 5),
    );
    let deleting = coordinator.delete_group("g");
    let (codes, _) = settle(&mut coordinator, at, deleting, true);
    assert_eq!(codes, [error::NON_EMPTY_GROUP], "a member reads");
    let deleting = coordinator.delete_group("simple");
    let (codes, sent) = settle(&mut coordinator, at, deleting, true);
    assert_eq!((codes, sent.len()), (vec![error::NONE], 2));
    assert_eq!(offsets(&coordinator, "simple"), [sentinel::NO_OFFSET; 2]);
    assert_eq!(coordinator.describe("simple"), None);
    let deleting = coordinator.delete_group("simple");
    let (codes, _) = settle(&mut coordinator, at, deleting, true);
    assert_eq!(codes, [error::GROUP_ID_NOT_FOUND]);
    // Once its member left, the group goes with its image too.
    let leaving = vec![Leaving {
        member: &member,
        instance: None,
    }];
    let leave = Leave {
        group: "g",
        members: leaving,
    };
    coordinator.leave(at, &leave);
    flush(&mut coordinator, at, true);
    let deleting = coordinator.delete_group("g");
    let (codes, sent) = settle(&mut coordinator, at, deleting, true);
    assert_eq!((codes, sent.len()), (vec![error::NONE], 3));
    assert_eq!(coordinator.list().count(), 0);
    // A load of what was written knows no group.
    let mut loaded = Coordinator::new(Limits::default());
    for (offset, sent) in (0..).zip(sent) {
        let said = record::read(&sent.parts).unwrap().unwrap();
        loaded.load(at, said, offset, 100);
    }
    assert_eq!(loaded.list().count(), 0);
}

#[test]
fn a_failed_deletion_answers_a_retriable_code_and_keeps_the_group() {
    let at = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    committed(
        &mut coordinator,
        at,
        &commit_of("simple", sentinel::NO_GENERATION, "", 5),
    );
    let deleting = coordinator.delete_group("simple");
    let (codes, _) = settle(&mut coordinator, at, deleting, false);
    assert_eq!(codes, [error::COORDINATOR_NOT_AVAILABLE]);
    assert_eq!(offsets(&coordinator, "simple"), [5, 5]);
    assert_eq!(coordinator.list().count(), 1);
    let deleting = coordinator.delete_group("simple");
    let (codes, _) = settle(&mut coordinator, at, deleting, true);
    assert_eq!(codes, [error::NONE]);
    assert_eq!(coordinator.list().count(), 0);
}

#[test]
fn offsets_of_topics_that_members_read_stay() {
    let at = Instant::now();
    let (mut coordinator, member) = one_member_speaking(at, &[("range", SUBSCRIBED)]);
    committed(&mut coordinator, at, &two_topics(&member));
    let asked = OffsetDelete {
        group: "g",
        topics: vec![("t", vec![0]), ("u", vec![0, 7])],
    };
    let (code, deleting) = coordinator.delete_offsets(&asked);
    let (codes, sent) = settle(&mut coordinator, at, deleting, true);
    assert_eq!(code, error::NONE);
    assert_eq!(
        codes,
        [error::GROUP_SUBSCRIBED_TO_TOPIC, error::NONE, error::NONE]
    );
    assert_eq!(sent.len(), 1, "u-7 has no offset to delete");
    assert_eq!(
        (offset_of(&coordinator, "t"), offset_of(&coordinator, "u")),
        (4, sentinel::NO_OFFSET)
    );
    // While the group rebalances, every topic counts as read.
    let given = now(coordinator.join(at, &join_of("", RANGE), client(4)));
    let _second = held(coordinator.join(at, &join_of(&given.member, RANGE), client(4)));
    let asked = OffsetDelete {
        group: "g",
        topics: vec![("u", vec![0])],
    };
    let (_, deleting) = coordinator.delete_offsets(&asked);
    let (codes, _) = settle(&mut coordinator, at, deleting, true);
    assert_eq!(codes, [error::GROUP_SUBSCRIBED_TO_TOPIC]);
    let unknown = OffsetDelete {
        group: "none",
        topics: vec![("t", vec![0])],
    };
    let (code, deleting) = coordinator.delete_offsets(&unknown);
    let (codes, _) = settle(&mut coordinator, at, deleting, true);
    assert_eq!((code, codes), (error::GROUP_ID_NOT_FOUND, Vec::new()));
}

#[test]
fn a_group_of_another_kind_keeps_its_offsets_while_it_has_members() {
    let at = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    committed(
        &mut coordinator,
        at,
        &commit_of("g", sentinel::NO_GENERATION, "", 5),
    );
    let join = Join {
        protocol_type: "connect",
        ..join_of("", RANGE)
    };
    let given = now(coordinator.join(at, &join, client(4)));
    assert_eq!(given.error, error::MEMBER_ID_REQUIRED);
    let asked = OffsetDelete {
        group: "g",
        topics: vec![("t", vec![0])],
    };
    let (code, deleting) = coordinator.delete_offsets(&asked);
    let (codes, _) = settle(&mut coordinator, at, deleting, true);
    assert_eq!((code, codes), (error::NON_EMPTY_GROUP, Vec::new()));
    assert_eq!(offsets(&coordinator, "g"), [5, 5]);
}

#[test]
fn an_empty_group_without_offsets_left_goes() {
    let at = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    committed(
        &mut coordinator,
        at,
        &commit_of("simple", sentinel::NO_GENERATION, "", 5),
    );
    for (partition, left) in [(0, 1), (1, 0)] {
        let asked = OffsetDelete {
            group: "simple",
            topics: vec![("t", vec![partition])],
        };
        let (code, deleting) = coordinator.delete_offsets(&asked);
        let (codes, _) = settle(&mut coordinator, at, deleting, true);
        assert_eq!((code, codes), (error::NONE, vec![error::NONE]));
        assert_eq!(coordinator.list().count(), left);
    }
}
