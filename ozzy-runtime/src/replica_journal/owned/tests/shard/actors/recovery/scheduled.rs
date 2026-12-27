use super::*;
use crate::replica_actor::{ActorError, ScheduleError, ScheduledRecovery};
use ozzy_proto::Opcode;

const ZERO_SESSION: LinkSessionId = LinkSessionId::from_bytes([0; 16]);

fn turn(actor: &mut ScheduledRecovery, now: Duration) -> Vec<Message> {
    let mut messages = Vec::new();
    actor
        .poll_progress(
            &mut Context::from_waker(Waker::noop()),
            now,
            |_, message| {
                messages.push(message);
                Ok(())
            },
        )
        .unwrap();
    messages
}

fn settle(controller: &mut Controller) {
    for (id, _) in controller.jobs() {
        controller.execute(id, Effect::Normal).unwrap();
        controller.deliver(id).unwrap();
    }
}

fn drain(controller: &mut Controller, future: impl Future<Output = Result<(), ActorError>>) {
    let mut closing = std::pin::pin!(future);
    for _ in 0..10000 {
        if let Poll::Ready(result) = poll(closing.as_mut()) {
            result.unwrap();
            return;
        }
        // Shared journal execution may yield a bounded CPU turn without
        // submitting another file operation. The yield wakes its observer.
        settle(controller);
    }
    panic!("scheduled recovery shutdown did not drain");
}

fn envelope(message: &Message) -> ozzy_proto::Envelope {
    let frames = std::array::from_fn::<_, 3, _>(|index| message.part_slice(index + 1).unwrap());
    ozzy_proto::decode_packet(&frames, ozzy_proto::EnvelopeLimits::default())
        .unwrap()
        .envelope
}

#[test]
fn recovery_retry_retains_latest_sessions_and_starts_new_relative_deadlines() {
    retry();
}

fn retry() {
    let (mut controller, io) = setup();
    let (actor, memory) = recovery_actor(&mut controller, io, [ZERO_SESSION; 3]);
    let mut actor = ScheduledRecovery::new(actor);
    actor.bind_receive_owner(&memory).unwrap();
    let origin = Duration::from_secs(3600);
    assert_eq!(turn(&mut actor, origin).len(), 0);
    let peer = NodeId::from_bytes([1; 16]);
    let first = LinkSessionId::from_bytes([61; 16]);
    actor
        .replace_session(peer, ZERO_SESSION, first, origin)
        .unwrap();
    let initial = turn(&mut actor, origin)
        .pop()
        .expect("bound recovery request");
    assert_eq!(envelope(&initial).session, Some(first));

    // Abandonment owns a close/reopen future. Its observer can disappear while
    // the backend job and the independently established link keep changing.
    let abandoned = origin + Duration::from_secs(11);
    turn(&mut actor, abandoned);
    turn(&mut actor, abandoned);
    let held = controller.jobs();
    assert!(
        !held.is_empty(),
        "retry must own asynchronous filesystem work"
    );
    let next = LinkSessionId::from_bytes([62; 16]);
    actor.replace_session(peer, first, next, abandoned).unwrap();
    let reopened = origin + Duration::from_secs(600);
    for _ in 0..16 {
        assert_eq!(turn(&mut actor, reopened).len(), 0);
    }
    assert_eq!(
        controller.jobs(),
        held,
        "canceling observation duplicated I/O"
    );
    let latest = LinkSessionId::from_bytes([63; 16]);
    actor.replace_session(peer, next, latest, reopened).unwrap();
    assert!(matches!(
        actor.disconnect_session(peer, first, reopened),
        Err(ScheduleError::Binding)
    ));
    let mut request = None;
    for _ in 0..10000 {
        request = turn(&mut actor, reopened).pop();
        if request.is_some() {
            break;
        }
        settle(&mut controller);
    }
    let request =
        request.expect("reopened attempt must send without an immediate second abandonment");
    assert_eq!(envelope(&request).session, Some(latest));
    assert_ne!(
        request.part_slice(2),
        initial.part_slice(2),
        "retry nonce/correlation must change"
    );
    assert_eq!(actor.status().scope.view, 0);
    assert!(!actor.status().application_ready);
    assert!(actor.status().normal.is_none());
    let before_stall = reopened + Duration::from_secs(9);
    assert_ne!(turn(&mut actor, before_stall).len(), 0);
    assert!(
        controller.jobs().is_empty(),
        "fresh attempt abandoned before its deadline"
    );
    assert!(matches!(
        actor.receive(&initial, origin),
        Err(ScheduleError::TimeReversed)
    ));
    drain(&mut controller, actor.shutdown());
}

#[test]
fn scheduled_recovery_handoff_preserves_general_memory_and_requires_election() {
    rebuild();
}

#[test]
fn recovery_shutdown_settles_a_transition_with_canceled_observations() {
    let (mut controller, io) = setup();
    let (actor, _) = recovery_actor(&mut controller, io, [ZERO_SESSION; 3]);
    let mut actor = ScheduledRecovery::new(actor);
    turn(&mut actor, Duration::ZERO);
    let abandoned = Duration::from_secs(11);
    turn(&mut actor, abandoned);
    assert!(actor.transition_pending());
    turn(&mut actor, abandoned);
    let held = controller.jobs();
    assert_ne!(held.len(), 0);
    let mut closing = Box::pin(actor.shutdown());
    for _ in 0..16 {
        assert!(poll(closing.as_mut()).is_pending());
    }
    assert_eq!(controller.jobs(), held);
    drain(&mut controller, closing);
    assert!(
        controller.jobs().is_empty(),
        "transition leaked admitted I/O"
    );
}

/// Three copies that confirmed one operation in view 0.
fn confirmed(controller: &mut Controller, io: &Local) -> Vec<Actor> {
    let (mut actors, pending) = cluster(controller, io, 0);
    let mut pending = std::pin::pin!(pending);
    for _ in 0..10000 {
        round(&mut actors, Duration::ZERO);
        settle(controller);
        if let Poll::Ready(reply) = poll(pending.as_mut()) {
            assert!(
                matches!(reply.unwrap().outcome, ProposalOutcome::Committed { through, .. } if through.op.0 == 1)
            );
            return actors;
        }
    }
    panic!("the copies did not confirm");
}

/// The published copy, reopened.
fn ready(
    controller: &mut Controller,
    recovering: &mut ScheduledRecovery,
    now: Duration,
) -> crate::replica_actor::ScheduledReplica {
    for _ in 0..10000 {
        turn(recovering, now);
        if let Some(replacement) = recovering.take_ready() {
            return replacement;
        }
        settle(controller);
    }
    panic!("shared recovery must publish and reopen");
}

/// The other two can move on while a copy publishes the history it took. The
/// copy then opens in the view of that history, and must not vote in it.
#[test]
fn a_copy_that_hears_of_a_newer_view_while_it_publishes_requires_election() {
    let (mut controller, io) = setup();
    let mut actors = confirmed(&mut controller, &io);
    let (actor, memory) = recovery_actor(&mut controller, io, actor_config().sessions);
    let mut recovering = ScheduledRecovery::new(actor);
    recovering.bind_receive_owner(&memory).unwrap();
    for _ in 0..10000 {
        if recovering.publishing() {
            break;
        }
        transfer(&mut controller, &mut actors, &mut recovering);
    }
    assert!(recovering.publishing(), "the copy took no history");
    let scope = actors[0].status().scope;
    recovering
        .receive(&leaves_for(0, Scope { view: 1, ..scope }), Duration::ZERO)
        .unwrap();
    finish_transfer(&mut controller, &mut actors, &mut recovering);
    let mut replacement = ready(&mut controller, &mut recovering, Duration::ZERO);
    activate(&mut controller, &mut actors, &mut replacement);
    drain(&mut controller, recovering.shutdown());
    drain(&mut controller, replacement.shutdown());
    for actor in actors {
        close(&mut controller, actor);
    }
}

/// A copy waits for its donors, not for its own storage: a recovery goes on
/// although every file operation of the copy takes longer than that wait.
#[test]
fn a_slow_disk_of_the_copy_does_not_end_its_recovery() {
    let (mut controller, io) = setup();
    let mut actors = confirmed(&mut controller, &io);
    let (mut disk, io) = setup();
    let (actor, memory) = recovery_actor(&mut disk, io, actor_config().sessions);
    let mut recovering = ScheduledRecovery::new(actor);
    recovering.bind_receive_owner(&memory).unwrap();
    let mut now = Duration::ZERO;
    let mut publishing = false;
    for step in 1..100_000 {
        now += Duration::from_millis(100);
        exchange(&mut actors, &mut recovering, now);
        settle(&mut controller);
        if recovering.transition_pending() {
            break;
        }
        publishing = recovering.publishing();
        if step % 110 == 0 {
            settle(&mut disk);
        }
    }
    assert!(recovering.transition_pending(), "the attempt did not end");
    assert!(publishing, "the copy gave up its attempt");
    let replacement = ready(&mut disk, &mut recovering, now);
    drain(&mut disk, recovering.shutdown());
    drain(&mut disk, replacement.shutdown());
    for actor in actors {
        close(&mut controller, actor);
    }
}

/// A copy that stops after it published its history, but before it asks for
/// the next view, starts like any other: it rejoins the view of that history.
/// It holds all it confirmed before it was lost, also what no third copy has.
#[test]
fn a_recovered_copy_that_restarts_at_once_rejoins_with_what_it_confirmed() {
    let (mut controller, io) = setup();
    let (mut actors, pending) = cluster(&mut controller, &io, 0);
    let mut pending = std::pin::pin!(pending);
    until(10000, || {
        round_without(&mut actors, Duration::ZERO, Some(FOLLOWER));
        settle(&mut controller);
        poll(pending.as_mut()).is_ready()
    });
    close(&mut controller, actors.pop().unwrap());
    let (actor, memory) = recovery_actor(&mut controller, io.clone(), actor_config().sessions);
    let mut recovering = ScheduledRecovery::new(actor);
    recovering.bind_receive_owner(&memory).unwrap();
    until(10000, || {
        exchange_over(
            &mut actors,
            &mut recovering,
            Duration::ZERO,
            |from, to, message| (from, to) != (LEADER, FOLLOWER) || !carries_records(message),
        );
        settle(&mut controller);
        recovering.transition_pending()
    });
    let replacement = ready(&mut controller, &mut recovering, Duration::ZERO);
    drain(&mut controller, recovering.shutdown());
    drain(&mut controller, replacement.shutdown());
    assert_eq!(actors[FOLLOWER].status().normal.unwrap().accepted.op.0, 0);

    let opened = drive(
        &mut controller,
        OwnedJournal::open(replacement_config(), io, JournalGeneration(1100)),
    )
    .unwrap();
    let restarted = started_actor(opened, 1100, ActorSettings::default());
    actors.push(ControlledReplica::new(restarted));
    until(1000, || {
        round_without(&mut actors, Duration::ZERO, Some(FOLLOWER));
        settle(&mut controller);
        actors[COPY].status().application_ready
    });
    assert_eq!(actors[COPY].status().scope.view, 0, "it rejoined");

    // The leader is lost. The other two keep what only it and the copy had.
    let mut now = Duration::ZERO;
    until(20000, || {
        now += TURN;
        round_without(&mut actors, now, Some(LEADER));
        settle(&mut controller);
        actors[FOLLOWER..].iter().all(|actor| {
            let status = actor.status();
            status.application_ready
                && status.scope.view > 0
                && status.normal.is_some_and(|normal| normal.applied.op.0 == 1)
        })
    });
    for actor in actors {
        close(&mut controller, actor);
    }
}

/// Whether a leader's message brings operations to a follower.
fn carries_records(message: &Message) -> bool {
    matches!(
        envelope(message).opcode,
        Opcode::Prepare | Opcode::PrepareFlow | Opcode::PreparePub | Opcode::Ops
    )
}

const LEADER: usize = 0;
const FOLLOWER: usize = 1;
const COPY: usize = 2;

/// The leader answers a copy that recovers, stops cleanly, and leads its view
/// again as a new writer. When the copy then hears of a later view, it asks
/// the leader once more. That answer differs from the first.
#[test]
fn a_leader_that_resumed_its_view_answers_a_recovering_copy_again() {
    let (mut controller, io) = setup();
    let mut actors = confirmed(&mut controller, &io);
    close(&mut controller, actors.pop().unwrap());
    let (actor, memory) = recovery_actor(&mut controller, io.clone(), actor_config().sessions);
    let mut recovering = ScheduledRecovery::new(actor);
    recovering.bind_receive_owner(&memory).unwrap();
    let mut now = Duration::ZERO;
    let unasked = |from, to, _| (from, to) != (COPY, FOLLOWER);
    until(1000, || {
        now += TURN;
        let answered = answered(&mut actors, &mut recovering, now, unasked);
        settle(&mut controller);
        answered
    });

    let stop = drive(&mut controller, actors.remove(LEADER).stop()).unwrap();
    let mut resumed = restarted_actor(
        &mut controller,
        &io,
        LEADER as u8,
        Some(stop.expect("a leader whose log is durable stops cleanly")),
        ActorSettings::default(),
    );
    let mut lane = resumed.take_submitter().unwrap();
    let mut proposal = resumed.lease_proposal_buffer().unwrap();
    proposal
        .push(ozzy_journal::operation::OperationKind::Barrier, &[77; 16])
        .unwrap();
    actors.insert(LEADER, ControlledReplica::new(resumed));
    until(1000, || {
        now += TURN;
        answered(&mut actors, &mut recovering, now, unasked);
        settle(&mut controller);
        actors[LEADER].status().application_ready
    });
    assert_eq!(actors[LEADER].status().scope.view, 0);
    // The other two lose each other, and both suspect the view. The follower
    // learns that of the leader and leaves. The copy hears of it first.
    let pending = lane.try_submit(proposal).unwrap();
    until(1000, || {
        now += TURN;
        let answered = answered(
            &mut actors,
            &mut recovering,
            now,
            |from, to, opcode| match (from, to) {
                (LEADER, FOLLOWER) => opcode == Opcode::ExitView,
                (FOLLOWER, LEADER) | (COPY, FOLLOWER) => false,
                _ => true,
            },
        );
        settle(&mut controller);
        answered
    });

    let mut publishing = false;
    until(10000, || {
        now += TURN;
        publishing = recovering.publishing();
        exchange(&mut actors, &mut recovering, now);
        settle(&mut controller);
        recovering.transition_pending()
    });
    assert!(publishing, "the copy did not recover in the later view");
    drop(pending);
    let replacement = ready(&mut controller, &mut recovering, now);
    drain(&mut controller, recovering.shutdown());
    drain(&mut controller, replacement.shutdown());
    for actor in actors {
        close(&mut controller, actor);
    }
}

const TURN: Duration = Duration::from_millis(5);

fn until(turns: usize, mut done: impl FnMut() -> bool) {
    assert!((0..turns).any(|_| done()), "not done after {turns} turns");
}

/// One [`exchange_over`] links that pass by opcode. Whether the copy got an
/// answer of the leader.
fn answered(
    actors: &mut [Actor],
    recovering: &mut ScheduledRecovery,
    now: Duration,
    passes: impl Fn(usize, usize, Opcode) -> bool,
) -> bool {
    let mut answered = false;
    exchange_over(actors, recovering, now, |from, to, message| {
        let opcode = envelope(message).opcode;
        let passes = passes(from, to, opcode);
        answered |= passes && to == COPY && opcode == Opcode::RecoveryState;
        passes
    });
    answered
}

fn rebuild() {
    let (mut controller, io) = setup();
    let mut actors = confirmed(&mut controller, &io);
    let (actor, memory) = recovery_actor(&mut controller, io, actor_config().sessions);
    let mut recovering = ScheduledRecovery::new(actor);
    recovering.bind_receive_owner(&memory).unwrap();
    finish_transfer(&mut controller, &mut actors, &mut recovering);
    assert!(!recovering.status().application_ready);
    turn(&mut recovering, Duration::ZERO);
    let held = controller.jobs();
    assert!(
        !held.is_empty(),
        "handoff must close and reopen its journal"
    );
    let peer = NodeId::from_bytes([1; 16]);
    let first = actor_config().sessions[0];
    let next = LinkSessionId::from_bytes([62; 16]);
    let latest = LinkSessionId::from_bytes([63; 16]);
    recovering
        .replace_session(peer, first, next, Duration::ZERO)
        .unwrap();
    for _ in 0..16 {
        assert_eq!(turn(&mut recovering, Duration::ZERO).len(), 0);
    }
    assert_eq!(controller.jobs(), held, "handoff duplicated I/O");
    recovering
        .replace_session(peer, next, latest, Duration::ZERO)
        .unwrap();
    let mut replacement = ready(&mut controller, &mut recovering, Duration::ZERO);
    assert!(!replacement.status().application_ready);
    assert!(replacement.receive_receipt().is_none());
    assert!(
        replacement
            .disconnect_session(peer, latest, Duration::ZERO)
            .unwrap()
    );
    replacement
        .replace_session(peer, ZERO_SESSION, first, Duration::ZERO)
        .unwrap();
    // Follower staging and normal proposal work share the bounded shard owner.
    let mut proposal = replacement
        .lease_proposal_buffer_with_limits(pipeline())
        .unwrap();
    proposal
        .push(ozzy_journal::operation::OperationKind::Barrier, &[77; 16])
        .unwrap();
    drop(proposal);
    activate(&mut controller, &mut actors, &mut replacement);
    drain(&mut controller, recovering.shutdown());
    drain(&mut controller, replacement.shutdown());
    for actor in actors {
        close(&mut controller, actor);
    }
    assert!(controller.jobs().is_empty(), "shutdown leaked admitted I/O");
}

fn finish_transfer(
    controller: &mut Controller,
    actors: &mut [Actor],
    recovering: &mut ScheduledRecovery,
) {
    for _ in 0..10000 {
        transfer(controller, actors, recovering);
        if recovering.transition_pending() {
            return;
        }
    }
    panic!("recovery did not complete history publication");
}

/// One turn of the donors and the copy, and of their disks unless the copy
/// ended its attempt.
fn transfer(controller: &mut Controller, actors: &mut [Actor], recovering: &mut ScheduledRecovery) {
    exchange(actors, recovering, Duration::ZERO);
    if !recovering.transition_pending() {
        settle(controller);
    }
}

/// One turn of the donors and the copy, with what they sent each other.
fn exchange(actors: &mut [Actor], recovering: &mut ScheduledRecovery, now: Duration) {
    exchange_over(actors, recovering, now, |_, _, _| true);
}

/// As [`exchange`], over links that lose what `passes` refuses, given the
/// sender and the receiver.
fn exchange_over(
    actors: &mut [Actor],
    recovering: &mut ScheduledRecovery,
    now: Duration,
    mut passes: impl FnMut(usize, usize, &Message) -> bool,
) {
    let mut messages = donor_turns(actors, now);
    messages.extend(
        turn(recovering, now)
            .into_iter()
            .map(|message| replace_sender(message, 2)),
    );
    for (to, message) in messages {
        let from = usize::from(message.part_slice(0).unwrap()[0] - 1);
        if !passes(from, to, &message) {
            continue;
        }
        if to == 2 {
            recovering.receive(&message, now).unwrap();
        } else {
            actors[to].receive(&message, now).unwrap();
        }
    }
    assert!(
        !recovering.status().application_ready,
        "recovery cannot vote or serve clients"
    );
}

fn activate(
    controller: &mut Controller,
    actors: &mut [Actor],
    replacement: &mut crate::replica_actor::ScheduledReplica,
) {
    let mut activated = false;
    for step in 0..10000 {
        let now = Duration::from_millis(step / 100);
        let mut messages = donor_turns(actors, now);
        replacement.advance(now).unwrap();
        if let Poll::Ready(result) = poll(std::pin::pin!(replacement.changed(now))) {
            result.unwrap();
        }
        replacement
            .flush(|message| {
                messages.push(replace_sender(message, 2));
                Ok(())
            })
            .unwrap();
        for (to, message) in messages {
            if to == 2 {
                replacement.receive(&message, now).unwrap();
            } else {
                actors[to].receive(&message, now).unwrap();
            }
        }
        settle(controller);
        if replacement.status().application_ready {
            assert!(replacement.status().scope.view > 0);
            assert_eq!(replacement.status().normal.unwrap().applied.op.0, 1);
            replacement.advance(now).unwrap();
            let (_, report) = replacement
                .receive_receipt()
                .expect("replacement is a follower");
            assert_eq!(
                report.received,
                replacement.status().normal.unwrap().accepted
            );
            activated = true;
            break;
        }
    }
    assert!(activated, "recovered actor requires and completes election");
}

#[test]
fn a_copy_that_waits_for_both_others_takes_no_more_space() {
    let (mut controller, io) = setup();
    let (actor, memory) = recovery_actor(&mut controller, io, [ZERO_SESSION; 3]);
    let mut actor = ScheduledRecovery::new(actor);
    actor.bind_receive_owner(&memory).unwrap();
    let peer = NodeId::from_bytes([1; 16]);
    let link = LinkSessionId::from_bytes([61; 16]);
    actor
        .replace_session(peer, ZERO_SESSION, link, Duration::ZERO)
        .unwrap();
    let space = controller.image().used_space();
    let mut nonces = std::collections::HashSet::new();
    for attempt in 1..=8 {
        let mut request = None;
        for _ in 0..10000 {
            if let Some(message) = turn(&mut actor, Duration::from_secs(attempt * 11)).pop() {
                request = Some(message);
            }
            settle(&mut controller);
            if request.is_some() && !actor.transition_pending() && controller.jobs().is_empty() {
                break;
            }
        }
        let request = request.expect("an attempt asks the broker it reaches");
        nonces.insert(request.part_slice(2).unwrap().to_vec());
        let status = actor.status();
        assert!(status.normal.is_none() && !status.application_ready);
        assert_eq!(controller.image().used_space(), space);
    }
    assert!(nonces.len() >= 7, "the copy began no new attempts");
    drain(&mut controller, actor.shutdown());
}
