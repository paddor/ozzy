//! Offsets: Kafka's commit rules, fetches, admin views, expiry, and loads.

use super::*;
use crate::groups::record;
use crate::offsets::CommitPartition;

/// A commit to group `group` of `offset` for partitions 0 and 1 of topic
/// `t`.
pub(super) fn commit_of<'a>(
    group: &'a str,
    generation: i32,
    member: &'a str,
    offset: i64,
) -> Commit<'a> {
    let partition = |partition| CommitPartition {
        partition,
        offset,
        epoch: sentinel::NO_EPOCH,
        metadata: None,
    };
    Commit {
        group,
        generation,
        member,
        instance: None,
        transaction: None,
        topics: vec![("t", vec![partition(0), partition(1)])],
    }
}

/// Answer every record to write with `ok`, at the offset of its ID, and give
/// them.
pub(super) fn flush(coordinator: &mut Coordinator, at: Instant, ok: bool) -> Vec<Outgoing> {
    let sent = coordinator.take_writes();
    for outgoing in &sent {
        coordinator.written(at, outgoing.id, ok.then_some(outgoing.id));
    }
    sent
}

/// The codes of `commit`, its records confirmed.
pub(super) fn committed(
    coordinator: &mut Coordinator,
    at: Instant,
    commit: &Commit<'_>,
) -> Vec<i16> {
    match coordinator.commit(at, 1_000, commit) {
        Committing::Now(codes) => codes,
        Committing::Held(mut held) => {
            assert!(held.try_recv().is_err(), "answered once stored");
            flush(coordinator, at, true);
            held.try_recv().unwrap()
        }
    }
}

/// The stored offsets of group `group`, topic `t`, partitions 0 and 1.
pub(super) fn offsets(coordinator: &Coordinator, group: &str) -> Vec<i64> {
    let asked = FetchGroup {
        group,
        topics: Some(vec![("t", vec![0, 1])]),
        stable: false,
    };
    let fetched = coordinator.fetch(&asked);
    fetched[0]
        .1
        .iter()
        .map(|partition| partition.offset)
        .collect()
}

const OK: [i16; 2] = [error::NONE; 2];

#[test]
fn commits_outside_group_management_go_to_empty_groups_only() {
    let at = Instant::now();
    let (mut coordinator, member) = one_member(at);
    assert_eq!(
        committed(
            &mut coordinator,
            at,
            &commit_of("simple", sentinel::NO_GENERATION, "", 5)
        ),
        OK
    );
    assert_eq!(offsets(&coordinator, "simple"), [5, 5]);
    let listed: Vec<_> = coordinator
        .list()
        .map(|listed| (listed.group, listed.state))
        .collect();
    assert_eq!(
        listed,
        [("g".to_owned(), "Stable"), ("simple".to_owned(), "Empty")]
    );
    // A group with members takes no commit outside them.
    let outside = committed(
        &mut coordinator,
        at,
        &commit_of("g", sentinel::NO_GENERATION, "", 5),
    );
    assert_eq!(outside, [error::UNKNOWN_MEMBER_ID; 2]);
    let unknown = committed(&mut coordinator, at, &commit_of("new", 3, &member, 5));
    assert_eq!(unknown, [error::ILLEGAL_GENERATION; 2]);
    let unnamed = committed(
        &mut coordinator,
        at,
        &commit_of("", sentinel::NO_GENERATION, "", 5),
    );
    assert_eq!(unnamed, [error::INVALID_GROUP_ID; 2]);
}

#[test]
fn members_commit_in_their_generation_and_not_while_it_completes() {
    let at = Instant::now();
    let (mut coordinator, first) = one_member(at);
    assert_eq!(
        committed(&mut coordinator, at, &commit_of("g", 1, &first, 7)),
        OK
    );
    assert_eq!(offsets(&coordinator, "g"), [7, 7]);
    let stale = committed(&mut coordinator, at, &commit_of("g", 2, &first, 8));
    assert_eq!(stale, [error::ILLEGAL_GENERATION; 2]);
    let stranger = committed(&mut coordinator, at, &commit_of("g", 1, "who", 8));
    assert_eq!(stranger, [error::UNKNOWN_MEMBER_ID; 2]);
    // A second member starts a rebalance: generation 1 may still commit.
    let given = now(coordinator.join(at, &join_of("", RANGE), client(4)));
    let _second = held(coordinator.join(at, &join_of(&given.member, RANGE), client(4)));
    assert_eq!(
        committed(&mut coordinator, at, &commit_of("g", 1, &first, 9)),
        OK
    );
    // Generation 2 forms; until it is stored, nobody commits.
    let again = now(coordinator.join(at, &join_of(&first, RANGE), client(4)));
    assert_eq!(again.generation, 2);
    let completing = committed(&mut coordinator, at, &commit_of("g", 2, &first, 10));
    assert_eq!(completing, [error::REBALANCE_IN_PROGRESS; 2]);
    assert_eq!(offsets(&coordinator, "g"), [9, 9]);
}

#[test]
fn a_commit_counts_as_a_heartbeat_and_long_metadata_is_refused() {
    let at = Instant::now();
    let (mut coordinator, member) = one_member(at);
    // Ten seconds of session: commits every 6 s keep the member.
    for step in 1..=3 {
        let later = at + 6 * step * SECOND;
        coordinator.tick(later);
        assert_eq!(
            committed(&mut coordinator, later, &commit_of("g", 1, &member, 1)),
            OK
        );
    }
    let mut commit = commit_of("g", 1, &member, 2);
    let long = "m".repeat(4097);
    commit.topics[0].1[1].metadata = Some(&long);
    let later = at + 18 * SECOND;
    let codes = committed(&mut coordinator, later, &commit);
    assert_eq!(codes, [error::NONE, error::OFFSET_METADATA_TOO_LARGE]);
    assert_eq!(offsets(&coordinator, "g"), [2, 1]);
}

#[test]
fn a_failed_store_answers_the_commit_with_a_retriable_code() {
    let at = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let Committing::Held(mut held) =
        coordinator.commit(at, 0, &commit_of("g", sentinel::NO_GENERATION, "", 3))
    else {
        panic!("answered once stored");
    };
    flush(&mut coordinator, at, false);
    assert_eq!(
        held.try_recv().unwrap(),
        [error::COORDINATOR_NOT_AVAILABLE; 2]
    );
    assert_eq!(offsets(&coordinator, "g"), [sentinel::NO_OFFSET; 2]);
}

#[test]
fn a_fetch_of_every_offset_groups_them_by_topic() {
    let at = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let mut commit = commit_of("g", sentinel::NO_GENERATION, "", 4);
    commit.topics.insert(0, ("s", vec![commit.topics[0].1[0]]));
    committed(&mut coordinator, at, &commit);
    let all = coordinator.fetch(&FetchGroup {
        group: "g",
        topics: None,
        stable: false,
    });
    let listed: Vec<_> = (all.iter())
        .map(|(topic, partitions)| (topic.as_str(), partitions.len()))
        .collect();
    assert_eq!(listed, [("s", 1), ("t", 2)]);
    assert_eq!(all[1].1[1].offset, 4);
    let none = FetchGroup {
        group: "unknown",
        topics: None,
        stable: false,
    };
    assert_eq!(coordinator.fetch(&none), []);
    assert_eq!(offsets(&coordinator, "unknown"), [sentinel::NO_OFFSET; 2]);
}

#[test]
fn describe_gives_members_with_their_assignment_once_stable() {
    let at = Instant::now();
    let (mut coordinator, first) = one_member(at);
    let described = coordinator.describe("g").unwrap();
    assert_eq!(
        (
            described.state,
            &*described.protocol_type,
            &*described.protocol
        ),
        ("Stable", "consumer", "range")
    );
    let member = &described.members[0];
    assert_eq!(
        (&*member.member, &*member.client, &*member.host),
        (&*first, "app", "/127.0.0.1")
    );
    assert_eq!(
        (&member.subscription[..], &member.assignment[..]),
        (&b"r"[..], &b"p0"[..])
    );
    let given = now(coordinator.join(at, &join_of("", RANGE), client(4)));
    let _second = held(coordinator.join(at, &join_of(&given.member, RANGE), client(4)));
    let preparing = coordinator.describe("g").unwrap();
    assert_eq!(
        (preparing.state, &*preparing.protocol),
        ("PreparingRebalance", "")
    );
    assert!(
        preparing
            .members
            .iter()
            .all(|member| member.assignment.is_empty())
    );
    assert_eq!(coordinator.describe("none"), None);
}

#[test]
fn offsets_of_an_empty_group_expire_after_the_retention() {
    let at = Instant::now();
    let limits = Limits {
        offsets_retention: Duration::from_secs(100),
        ..Limits::default()
    };
    let mut coordinator = Coordinator::new(limits);
    committed(
        &mut coordinator,
        at,
        &commit_of("simple", sentinel::NO_GENERATION, "", 1),
    );
    // Committed at 1 s, seen empty first at 50 s: due at 150 s.
    coordinator.sweep(50_000);
    coordinator.sweep(149_999);
    assert_eq!(flush(&mut coordinator, at, true), []);
    coordinator.sweep(150_000);
    let deleted = flush(&mut coordinator, at, true);
    assert_eq!(deleted.len(), 2);
    assert!(
        deleted.iter().all(|outgoing| outgoing.parts.len() == 1),
        "keys alone"
    );
    assert_eq!(offsets(&coordinator, "simple"), [sentinel::NO_OFFSET; 2]);
    coordinator.sweep(150_000);
    assert_eq!(coordinator.list().count(), 0, "the group goes with them");
}

#[test]
fn a_group_with_members_keeps_its_offsets_and_an_empty_one_goes_without() {
    let at = Instant::now();
    let limits = Limits {
        offsets_retention: Duration::from_secs(100),
        ..Limits::default()
    };
    let (mut coordinator, member) = one_member(at);
    coordinator.limits = limits;
    committed(&mut coordinator, at, &commit_of("g", 1, &member, 1));
    // Far past the retention, however long since it was first seen.
    coordinator.sweep(10_000_000);
    coordinator.sweep(20_000_000);
    assert_eq!(flush(&mut coordinator, at, true), []);
    assert_eq!(offsets(&coordinator, "g"), [1, 1]);
    // Without offsets, an emptied group is deleted at the next sweep.
    let (mut coordinator, member) = one_member(at);
    let leave = Leave {
        group: "g",
        members: vec![Leaving {
            member: &member,
            instance: None,
        }],
    };
    coordinator.leave(at, &leave);
    flush(&mut coordinator, at, true);
    coordinator.sweep(0);
    let deleted = flush(&mut coordinator, at, true);
    assert_eq!(deleted.len(), 1);
    assert_eq!(coordinator.describe("g"), None);
}

#[test]
fn a_load_restores_groups_and_offsets_in_record_order() {
    let at = Instant::now();
    let (mut source, member) = one_member(at);
    committed(&mut source, at, &commit_of("g", 1, &member, 6));
    committed(
        &mut source,
        at,
        &commit_of("simple", sentinel::NO_GENERATION, "", 2),
    );
    let mut records = Vec::new();
    // The records of the first coordinator, as the partition holds them.
    for outgoing in [
        record::encode(
            &Key::Group("g".to_owned()),
            Some(&Value::Group(coordinator_image(&source))),
            usize::MAX,
        ),
        record::encode(&Key::Group("gone".to_owned()), None, usize::MAX),
    ] {
        records.push(outgoing);
    }
    for (group, offset) in [("g", 6), ("simple", 2), ("simple", 3)] {
        for partition in [0, 1] {
            let key = Key::Offset(OffsetKey {
                group: group.to_owned(),
                topic: "t".to_owned(),
                partition,
            });
            let committed = Committed {
                offset,
                epoch: sentinel::NO_EPOCH,
                metadata: String::new(),
                time: 0,
            };
            records.push(record::encode(
                &key,
                Some(&Value::Offset(committed)),
                usize::MAX,
            ));
        }
    }
    let mut loaded = Coordinator::new(Limits::default());
    for (offset, parts) in (0..).zip(records) {
        let said = record::read(&parts).unwrap().unwrap();
        loaded.load(at, said, offset, 100);
    }
    assert_eq!(loaded.heartbeat(at, &beat(&member, 1)), error::NONE);
    assert_eq!(offsets(&loaded, "g"), [6, 6]);
    assert_eq!(offsets(&loaded, "simple"), [3, 3], "the last record wins");
    let listed: Vec<_> = loaded.list().map(|listed| listed.group).collect();
    assert_eq!(listed, ["g", "simple"]);
}

/// The stored image of group `g`.
fn coordinator_image(coordinator: &Coordinator) -> Image {
    let described = coordinator.describe("g").unwrap();
    Image {
        group: "g".to_owned(),
        generation: 1,
        protocol_type: Some(described.protocol_type),
        protocol: Some(described.protocol),
        leader: described
            .members
            .first()
            .map(|member| member.member.clone()),
        members: described.members,
    }
}
