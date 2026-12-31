use super::*;
use crate::api::sentinel;
use crate::groups::record::Said;
use crate::membership::Leaving;
use bytes::Bytes;
use std::time::Duration;

const SECOND: Duration = Duration::from_secs(1);

/// A group image to store, with the ID of its record.
struct Taken(u64, Image);

impl std::ops::Deref for Taken {
    type Target = Image;

    fn deref(&self) -> &Image {
        &self.1
    }
}

impl Coordinator {
    /// The group images to store, read back from the records to write.
    fn take_images(&mut self) -> Vec<Taken> {
        let read = |outgoing: Outgoing| match crate::groups::record::read(&outgoing.parts) {
            Ok(Some(Said {
                value: Some(Value::Group(image)),
                ..
            })) => Taken(outgoing.id, image),
            other => panic!("not an image: {other:?}"),
        };
        self.take_writes().into_iter().map(read).collect()
    }

    /// Whether `taken` was stored.
    fn stored(&mut self, now: Instant, taken: &Taken, ok: bool) {
        self.written(now, taken.0, ok.then_some(taken.0));
    }
}

/// A join of `member` (empty for a new one) speaking `protocols`.
fn join_of<'a>(member: &'a str, protocols: &'a [(&'a str, &'a [u8])]) -> Join<'a> {
    Join {
        group: "g",
        session_ms: 10_000,
        rebalance_ms: 20_000,
        member,
        instance: None,
        protocol_type: "consumer",
        protocols: protocols.to_vec(),
    }
}

const RANGE: &[(&str, &[u8])] = &[("range", b"r")];

fn client(version: i16) -> Client<'static> {
    Client {
        id: "app",
        host: "/127.0.0.1",
        version,
    }
}

/// The answer of a join that has one now.
fn now(joined: Joined) -> JoinAnswer {
    match joined {
        Joined::Now(answer) => answer,
        Joined::Held(mut held) => held.try_recv().expect("answered"),
    }
}

/// A held join, not answered yet.
fn held(joined: Joined) -> oneshot::Receiver<JoinAnswer> {
    match joined {
        Joined::Held(mut held) => {
            assert!(held.try_recv().is_err(), "not answered yet");
            held
        }
        Joined::Now(answer) => panic!("answered at once: {answer:?}"),
    }
}

fn sync_of<'a>(
    member: &'a str,
    generation: i32,
    assignments: Vec<(&'a str, &'a [u8])>,
) -> Sync<'a> {
    Sync {
        group: "g",
        generation,
        member,
        instance: None,
        protocol_type: None,
        protocol: None,
        assignments,
    }
}

fn beat(member: &str, generation: i32) -> Heartbeat<'_> {
    Heartbeat {
        group: "g",
        generation,
        member,
        instance: None,
    }
}

/// A coordinator with one member in a stable generation 1. Gives the
/// member's ID.
fn one_member(at: Instant) -> (Coordinator, String) {
    one_member_speaking(at, RANGE)
}

/// [`one_member`] with the member speaking `protocols`.
fn one_member_speaking(at: Instant, protocols: &[(&str, &[u8])]) -> (Coordinator, String) {
    let mut coordinator = Coordinator::new(Limits::default());
    let given = now(coordinator.join(at, &join_of("", protocols), client(4)));
    assert_eq!(given.error, error::MEMBER_ID_REQUIRED);
    let joined = join_of(&given.member, protocols);
    let mut joined = held(coordinator.join(at, &joined, client(4)));
    coordinator.tick(at + 3 * SECOND);
    let answer = joined.try_recv().unwrap();
    assert_eq!((answer.error, answer.generation), (error::NONE, 1));
    let synced = coordinator.sync(
        at + 3 * SECOND,
        &sync_of(&given.member, 1, vec![(&given.member, b"p0")]),
    );
    let Synced::Held(mut synced) = synced else {
        panic!("the leader's sync waits for its store");
    };
    let images = coordinator.take_images();
    coordinator.stored(at + 3 * SECOND, &images[0], true);
    assert_eq!(synced.try_recv().unwrap().assignment, &b"p0"[..]);
    (coordinator, given.member)
}

#[test]
fn a_new_member_gets_an_id_then_a_generation_after_the_initial_delay() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let given = now(coordinator.join(t0, &join_of("", RANGE), client(4)));
    assert_eq!(given.error, error::MEMBER_ID_REQUIRED);
    assert!(given.member.starts_with("app-"));
    let mut joined = held(coordinator.join(t0, &join_of(&given.member, RANGE), client(4)));
    // An empty group waits three seconds for more members.
    assert_eq!(coordinator.deadline(), Some(t0 + 3 * SECOND));
    coordinator.tick(t0 + 3 * SECOND - Duration::from_millis(1));
    assert!(joined.try_recv().is_err());
    coordinator.tick(t0 + 3 * SECOND);
    let answer = joined.try_recv().unwrap();
    assert_eq!(answer.error, error::NONE);
    assert_eq!(answer.generation, 1);
    assert_eq!(answer.leader, given.member);
    assert_eq!(answer.protocol.as_deref(), Some("range"));
    assert_eq!(answer.members.len(), 1, "the leader learns every member");
    assert_eq!(answer.members[0].metadata, &b"r"[..]);
}

#[test]
fn followers_wait_for_the_leader_and_get_their_own_assignment() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let mut held_joins = Vec::new();
    let mut ids = Vec::new();
    for at in [t0, t0 + 2 * SECOND] {
        let given = now(coordinator.join(at, &join_of("", RANGE), client(4)));
        held_joins.push(held(coordinator.join(
            at,
            &join_of(&given.member, RANGE),
            client(4),
        )));
        ids.push(given.member);
    }
    // The second member came during the wait, which then runs again.
    coordinator.tick(t0 + 3 * SECOND);
    assert!(held_joins[0].try_recv().is_err());
    assert_eq!(coordinator.deadline(), Some(t0 + 6 * SECOND));
    coordinator.tick(t0 + 6 * SECOND);
    let answers: Vec<JoinAnswer> = held_joins
        .iter_mut()
        .map(|join| join.try_recv().unwrap())
        .collect();
    assert_eq!(answers[0].members.len(), 2, "the first member leads");
    assert_eq!(answers[1].members, []);
    assert_eq!(answers[1].leader, ids[0]);
    let at = t0 + 7 * SECOND;
    let Synced::Held(mut follower) = coordinator.sync(at, &sync_of(&ids[1], 1, vec![])) else {
        panic!("a follower waits for the leader");
    };
    let leader = sync_of(&ids[0], 1, vec![(&ids[0], b"a0"), (&ids[1], b"a1")]);
    let Synced::Held(mut leader) = coordinator.sync(at, &leader) else {
        panic!("the leader waits for the store");
    };
    assert!(follower.try_recv().is_err());
    let images = coordinator.take_images();
    assert_eq!(images.len(), 1);
    let image = &images[0];
    assert_eq!((image.generation, image.members.len()), (1, 2));
    assert_eq!(image.members[1].assignment, &b"a1"[..]);
    assert!(
        follower.try_recv().is_err(),
        "nobody is answered before the store"
    );
    coordinator.stored(at, image, true);
    assert_eq!(leader.try_recv().unwrap().assignment, &b"a0"[..]);
    assert_eq!(follower.try_recv().unwrap().assignment, &b"a1"[..]);
    // Stable: a heartbeat is fine, a late sync is answered at once.
    assert_eq!(coordinator.heartbeat(at, &beat(&ids[1], 1)), error::NONE);
    let Synced::Now(again) = coordinator.sync(at, &sync_of(&ids[1], 1, vec![])) else {
        panic!("a stable group answers at once");
    };
    assert_eq!(again.assignment, &b"a1"[..]);
}

#[test]
fn a_new_member_rebalances_a_stable_group_once_all_join_again() {
    let t0 = Instant::now();
    let (mut coordinator, first) = one_member(t0);
    let at = t0 + 4 * SECOND;
    let given = now(coordinator.join(at, &join_of("", RANGE), client(4)));
    let mut second = held(coordinator.join(at, &join_of(&given.member, RANGE), client(4)));
    assert_eq!(
        coordinator.heartbeat(at, &beat(&first, 1)),
        error::REBALANCE_IN_PROGRESS
    );
    // No initial delay: the group was not empty. It completes once the
    // first member joins again.
    let answer = now(coordinator.join(at, &join_of(&first, RANGE), client(4)));
    assert_eq!((answer.generation, answer.members.len()), (2, 2));
    assert_eq!(second.try_recv().unwrap().generation, 2);
    // The old generation is fenced.
    assert_eq!(
        coordinator.heartbeat(at, &beat(&first, 1)),
        error::ILLEGAL_GENERATION
    );
}

#[test]
fn members_that_do_not_join_again_are_dropped_at_the_rebalance_timeout() {
    let t0 = Instant::now();
    let (mut coordinator, first) = one_member(t0);
    let at = t0 + 4 * SECOND;
    let given = now(coordinator.join(at, &join_of("", RANGE), client(4)));
    let mut second = held(coordinator.join(at, &join_of(&given.member, RANGE), client(4)));
    // The first member keeps its session with heartbeats but never joins.
    for second_offset in 1..20 {
        let beat_at = at + second_offset * SECOND;
        coordinator.tick(beat_at);
        assert_eq!(
            coordinator.heartbeat(beat_at, &beat(&first, 1)),
            error::REBALANCE_IN_PROGRESS
        );
    }
    assert!(second.try_recv().is_err());
    coordinator.tick(at + 20 * SECOND);
    let answer = second.try_recv().unwrap();
    assert_eq!((answer.generation, answer.members.len()), (2, 1));
    assert_eq!(
        answer.leader, given.member,
        "the leader left, the newcomer leads"
    );
    assert_eq!(
        coordinator.heartbeat(at + 20 * SECOND, &beat(&first, 2)),
        error::UNKNOWN_MEMBER_ID
    );
}

#[test]
fn a_silent_member_leaves_when_its_session_ends() {
    let t0 = Instant::now();
    let (mut coordinator, first) = one_member(t0);
    let synced_at = t0 + 3 * SECOND;
    assert_eq!(coordinator.deadline(), Some(synced_at + 10 * SECOND));
    coordinator.tick(synced_at + 10 * SECOND - Duration::from_millis(1));
    assert_eq!(
        coordinator.heartbeat(synced_at + 9 * SECOND, &beat(&first, 1)),
        error::NONE
    );
    // The heartbeat started its session again.
    coordinator.tick(synced_at + 18 * SECOND);
    assert_eq!(
        coordinator.heartbeat(synced_at + 18 * SECOND, &beat(&first, 1)),
        error::NONE
    );
    coordinator.tick(synced_at + 29 * SECOND);
    assert_eq!(
        coordinator.heartbeat(synced_at + 29 * SECOND, &beat(&first, 1)),
        error::UNKNOWN_MEMBER_ID
    );
    // The group emptied, which is stored as a new generation.
    let images = coordinator.take_images();
    assert_eq!(images.len(), 1);
    assert_eq!((images[0].generation, images[0].members.len()), (2, 0));
    assert_eq!(
        coordinator.deadline(),
        None,
        "an empty group has nothing due"
    );
}

#[test]
fn leaving_rebalances_and_unknown_members_are_refused() {
    let t0 = Instant::now();
    let (mut coordinator, first) = one_member(t0);
    let at = t0 + 4 * SECOND;
    let unknown = Leave {
        group: "g",
        members: vec![Leaving {
            member: "nobody",
            instance: None,
        }],
    };
    assert_eq!(
        coordinator.leave(at, &unknown)[0].error,
        error::UNKNOWN_MEMBER_ID
    );
    let other = Leave {
        group: "other",
        ..unknown.clone()
    };
    assert_eq!(
        coordinator.leave(at, &other)[0].error,
        error::UNKNOWN_MEMBER_ID
    );
    let leave = Leave {
        group: "g",
        members: vec![Leaving {
            member: &first,
            instance: None,
        }],
    };
    assert_eq!(coordinator.leave(at, &leave)[0].error, error::NONE);
    assert_eq!(
        coordinator.heartbeat(at, &beat(&first, 1)),
        error::UNKNOWN_MEMBER_ID
    );
    assert_eq!(coordinator.take_images()[0].members.len(), 0);
}

#[test]
fn bad_joins_get_kafkas_codes() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits {
        members: 2,
        ..Limits::default()
    });
    let code = |coordinator: &mut Coordinator, join: &Join<'_>, version| {
        now(coordinator.join(t0, join, client(version))).error
    };
    let nameless = Join {
        group: "",
        ..join_of("", RANGE)
    };
    assert_eq!(
        code(&mut coordinator, &nameless, 4),
        error::INVALID_GROUP_ID
    );
    let short = Join {
        session_ms: 5_999,
        ..join_of("", RANGE)
    };
    assert_eq!(
        code(&mut coordinator, &short, 4),
        error::INVALID_SESSION_TIMEOUT
    );
    assert_eq!(
        code(&mut coordinator, &join_of("stranger", RANGE), 4),
        error::UNKNOWN_MEMBER_ID
    );
    let silent = join_of("", &[]);
    assert_eq!(
        code(&mut coordinator, &silent, 4),
        error::INCONSISTENT_GROUP_PROTOCOL
    );
    // Before version 4 a new member joins at once.
    let first = held(coordinator.join(t0, &join_of("", RANGE), client(3)));
    drop(first);
    let sticky: &[(&str, &[u8])] = &[("sticky", b"s")];
    assert_eq!(
        code(&mut coordinator, &join_of("", sticky), 4),
        error::INCONSISTENT_GROUP_PROTOCOL
    );
    let connect = Join {
        protocol_type: "connect",
        ..join_of("", RANGE)
    };
    assert_eq!(
        code(&mut coordinator, &connect, 4),
        error::INCONSISTENT_GROUP_PROTOCOL
    );
    // One member and one handed-out ID fill a group of two.
    assert_eq!(
        code(&mut coordinator, &join_of("", RANGE), 4),
        error::MEMBER_ID_REQUIRED
    );
    assert_eq!(
        code(&mut coordinator, &join_of("", RANGE), 4),
        error::GROUP_MAX_SIZE_REACHED
    );
}

#[test]
fn a_static_member_back_under_a_new_id_fences_the_old_one() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let static_join = |member| Join {
        instance: Some("host-1"),
        ..join_of(member, RANGE)
    };
    // A static member needs no handed-out ID.
    let mut first = held(coordinator.join(t0, &static_join(""), client(5)));
    coordinator.tick(t0 + 3 * SECOND);
    let first = first.try_recv().unwrap();
    assert!(first.member.starts_with("host-1-"));
    let at = t0 + 4 * SECOND;
    // The newcomer is the only member left, so its generation forms at once.
    let second = now(coordinator.join(at, &static_join(""), client(5)));
    let fenced = Heartbeat {
        instance: Some("host-1"),
        ..beat(&first.member, 1)
    };
    assert_eq!(
        coordinator.heartbeat(at, &fenced),
        error::FENCED_INSTANCE_ID
    );
    assert_eq!((second.generation, second.members.len()), (2, 1));
    assert_ne!(second.member, first.member);
}

#[test]
fn a_failed_store_fails_the_syncs_and_rebalances() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let given = now(coordinator.join(t0, &join_of("", RANGE), client(4)));
    let mut joined = held(coordinator.join(t0, &join_of(&given.member, RANGE), client(4)));
    coordinator.tick(t0 + 3 * SECOND);
    joined.try_recv().unwrap();
    let at = t0 + 3 * SECOND;
    let Synced::Held(mut synced) = coordinator.sync(at, &sync_of(&given.member, 1, vec![])) else {
        panic!("waits for the store");
    };
    let images = coordinator.take_images();
    coordinator.stored(at, &images[0], false);
    assert_eq!(
        synced.try_recv().unwrap().error,
        error::COORDINATOR_NOT_AVAILABLE
    );
    assert_eq!(
        coordinator.heartbeat(at, &beat(&given.member, 1)),
        error::REBALANCE_IN_PROGRESS
    );
    // A store of an older generation that ends late changes nothing.
    coordinator.stored(at, &images[0], true);
    assert_eq!(
        coordinator.heartbeat(at, &beat(&given.member, 1)),
        error::REBALANCE_IN_PROGRESS
    );
}

#[test]
fn members_that_never_ask_for_their_assignment_are_dropped() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let mut held_joins = Vec::new();
    let mut ids = Vec::new();
    for _ in 0..2 {
        let given = now(coordinator.join(t0, &join_of("", RANGE), client(4)));
        held_joins.push(held(coordinator.join(
            t0,
            &join_of(&given.member, RANGE),
            client(4),
        )));
        ids.push(given.member);
    }
    coordinator.tick(t0 + 6 * SECOND);
    for join in &mut held_joins {
        join.try_recv().unwrap();
    }
    // Only the follower asks; the leader is never heard from again.
    let at = t0 + 6 * SECOND;
    let Synced::Held(mut follower) = coordinator.sync(at, &sync_of(&ids[1], 1, vec![])) else {
        panic!("waits for the leader");
    };
    // The leader stays alive by heartbeats but never asks.
    for seconds in [4, 8, 12, 16] {
        coordinator.tick(at + seconds * SECOND);
        assert_eq!(
            coordinator.heartbeat(at + seconds * SECOND, &beat(&ids[0], 1)),
            error::NONE
        );
    }
    assert!(follower.try_recv().is_err());
    coordinator.tick(at + 20 * SECOND);
    assert_eq!(
        follower.try_recv().unwrap().error,
        error::REBALANCE_IN_PROGRESS
    );
    assert_eq!(
        coordinator.heartbeat(at + 20 * SECOND, &beat(&ids[0], 1)),
        error::UNKNOWN_MEMBER_ID
    );
    let again = coordinator.join(at + 20 * SECOND, &join_of(&ids[1], RANGE), client(4));
    let answer = now(again);
    assert_eq!(
        (answer.generation, answer.leader.as_str()),
        (2, ids[1].as_str())
    );
}

#[test]
fn rejoining_with_nothing_new_keeps_the_generation_unless_the_leader_does() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let mut ids = Vec::new();
    let mut joins = Vec::new();
    for _ in 0..2 {
        let given = now(coordinator.join(t0, &join_of("", RANGE), client(4)));
        joins.push(held(coordinator.join(
            t0,
            &join_of(&given.member, RANGE),
            client(4),
        )));
        ids.push(given.member);
    }
    coordinator.tick(t0 + 6 * SECOND);
    let at = t0 + 6 * SECOND;
    let leader = sync_of(&ids[0], 1, vec![(&ids[0], b"a0"), (&ids[1], b"a1")]);
    let _leader = coordinator.sync(at, &leader);
    let images = coordinator.take_images();
    coordinator.stored(at, &images[0], true);
    let follower = now(coordinator.join(at, &join_of(&ids[1], RANGE), client(4)));
    assert_eq!((follower.generation, follower.members.len()), (1, 0));
    let changed: &[(&str, &[u8])] = &[("range", b"new")];
    held(coordinator.join(at, &join_of(&ids[1], changed), client(4)));
    assert_eq!(
        coordinator.heartbeat(at, &beat(&ids[0], 1)),
        error::REBALANCE_IN_PROGRESS
    );
}

#[test]
fn the_protocol_most_members_prefer_wins() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let both_range: &[(&str, &[u8])] = &[("range", b"r"), ("sticky", b"s")];
    let both_sticky: &[(&str, &[u8])] = &[("sticky", b"s"), ("range", b"r")];
    let mut joins = Vec::new();
    for protocols in [both_range, both_sticky, both_sticky] {
        let given = now(coordinator.join(t0, &join_of("", protocols), client(4)));
        joins.push(held(coordinator.join(
            t0,
            &join_of(&given.member, protocols),
            client(4),
        )));
    }
    coordinator.tick(t0 + 9 * SECOND);
    let answer = joins[0].try_recv().unwrap();
    assert_eq!(answer.protocol.as_deref(), Some("sticky"));
    assert!(
        answer
            .members
            .iter()
            .all(|member| member.metadata == b"s"[..])
    );
}

#[test]
fn a_restored_group_carries_on_without_a_rebalance() {
    let t0 = Instant::now();
    let (mut source, first) = one_member(t0);
    let _ = source.take_images();
    let image = Image {
        group: "g".to_owned(),
        generation: 7,
        protocol_type: Some("consumer".to_owned()),
        protocol: Some("range".to_owned()),
        leader: Some(first.clone()),
        members: vec![ImageMember {
            member: first.clone(),
            instance: None,
            client: "app".to_owned(),
            host: "/127.0.0.1".to_owned(),
            session: 10 * SECOND,
            rebalance: 20 * SECOND,
            subscription: Bytes::from_static(b"r"),
            assignment: Bytes::from_static(b"p0"),
        }],
    };
    let at = t0 + 60 * SECOND;
    let mut coordinator = Coordinator::new(Limits::default());
    coordinator.restore(at, &image);
    let listed: Vec<_> = coordinator.list().map(|listed| listed.group).collect();
    assert_eq!(listed, ["g"]);
    assert_eq!(coordinator.heartbeat(at, &beat(&first, 7)), error::NONE);
    let Synced::Now(synced) = coordinator.sync(at, &sync_of(&first, 7, vec![])) else {
        panic!("stable");
    };
    assert_eq!(synced.assignment, &b"p0"[..]);
    // Its session runs from the restore.
    coordinator.tick(at + 10 * SECOND);
    assert_eq!(
        coordinator.heartbeat(at + 10 * SECOND, &beat(&first, 7)),
        error::UNKNOWN_MEMBER_ID
    );
}

#[test]
fn a_coordinator_holds_a_bounded_number_of_groups() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits {
        groups: 1,
        ..Limits::default()
    });
    assert_eq!(
        now(coordinator.join(t0, &join_of("", RANGE), client(4))).error,
        error::MEMBER_ID_REQUIRED
    );
    let other = Join {
        group: "h",
        ..join_of("", RANGE)
    };
    assert_eq!(
        now(coordinator.join(t0, &other, client(4))).error,
        error::COORDINATOR_NOT_AVAILABLE
    );
}

#[test]
fn dropping_the_coordinator_ends_every_held_request() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits::default());
    let given = now(coordinator.join(t0, &join_of("", RANGE), client(4)));
    let mut joined = held(coordinator.join(t0, &join_of(&given.member, RANGE), client(4)));
    drop(coordinator);
    assert!(matches!(
        joined.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
}

#[test]
fn a_held_join_keeps_its_member_only_while_its_client_waits() {
    let t0 = Instant::now();
    let (mut coordinator, first) = one_member(t0);
    let at = t0 + 4 * SECOND;
    let mut join = |rebalance_ms| {
        let given = now(coordinator.join(at, &join_of("", RANGE), client(4)));
        let joining = Join {
            rebalance_ms,
            ..join_of(&given.member, RANGE)
        };
        held(coordinator.join(at, &joining, client(4)))
    };
    let (mut waits, gone) = (join(600_000), join(600_000));
    drop(gone);
    let members = |coordinator: &Coordinator| coordinator.describe("g").unwrap().members.len();
    assert_eq!(members(&coordinator), 3);
    // The first member stays alive and does not join again.
    for second in 1..=30 {
        let now = at + second * SECOND;
        coordinator.heartbeat(now, &beat(&first, 1));
        coordinator.tick(now);
        assert!(coordinator.deadline().unwrap() > now);
    }
    assert_eq!(members(&coordinator), 2);
    assert!(waits.try_recv().is_err());
    let again = now(coordinator.join(at + 30 * SECOND, &join_of(&first, RANGE), client(4)));
    assert_eq!((again.error, again.members.len()), (error::NONE, 2));
    assert_eq!(waits.try_recv().unwrap().generation, 2);
}

#[test]
fn members_take_a_bounded_number_of_bytes() {
    let t0 = Instant::now();
    let mut coordinator = Coordinator::new(Limits {
        record_bytes: 100,
        members_bytes: 150,
        ..Limits::default()
    });
    let speaking = |bytes| vec![("range", vec![0; bytes])];
    let mut join = |group, bytes| {
        let protocols = speaking(bytes);
        let protocols: Vec<_> = protocols.iter().map(|(name, m)| (*name, &m[..])).collect();
        let join = Join {
            group,
            ..join_of("", &protocols)
        };
        coordinator.join(t0, &join, client(3))
    };
    assert_eq!(now(join("g", 101)).error, error::INVALID_REQUEST);
    let _first = held(join("g", 100));
    assert_eq!(now(join("h", 51)).error, error::COORDINATOR_NOT_AVAILABLE);
    let _second = held(join("h", 50));
    // Its bytes are free again once a member is gone.
    coordinator.drop_group("g");
    let protocols: &[(&str, &[u8])] = &[("range", &[0; 100])];
    let _third = held(coordinator.join(t0, &join_of("", protocols), client(3)));
}

mod deleting;
mod offsets;
mod transactions;
