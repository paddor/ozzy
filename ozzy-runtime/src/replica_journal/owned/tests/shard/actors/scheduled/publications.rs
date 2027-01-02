use super::*;
use bytes::Bytes;
use ozzy_proto::Opcode;
use ozzy_replication::wire::{self, FlowMessage, PeerBinding, ReplicaMessage, WireLimits};

/// The simulator supplies the same lossy PUB and reliable bounded PEER boundary
/// as the broker frontend. It keeps partition authority inside each actor.
pub(super) fn step(
    actors: &mut [Actor],
    now: Duration,
    drop_publication: bool,
    slow: &[usize],
    publication_count: &mut usize,
    repair_count: &mut usize,
) {
    network_step(
        actors,
        now,
        drop_publication,
        slow,
        publication_count,
        repair_count,
        None,
    );
}

enum PublicationDelay<'a> {
    Transport(&'a mut Vec<(usize, Message)>),
    Handoff(&'a mut Vec<(usize, Message)>),
}

fn network_step(
    actors: &mut [Actor],
    now: Duration,
    drop_publication: bool,
    slow: &[usize],
    publication_count: &mut usize,
    repair_count: &mut usize,
    mut delayed: Option<PublicationDelay<'_>>,
) {
    let mut deliveries = Vec::new();
    for (from, actor) in actors.iter_mut().enumerate() {
        actor.advance(now).unwrap();
        observe(actor, now);
        actor
            .flush(|message| {
                if opcode(&message) == Opcode::PreparePub {
                    if let Some(PublicationDelay::Handoff(held)) = &mut delayed {
                        held.push((from, message.clone()));
                        return Err(omq_tokio::TrySendError::Full(message));
                    }
                    *publication_count += 1;
                    if !drop_publication {
                        let heard =
                            (route(from, message).into_iter()).filter(|(to, _)| !slow.contains(to));
                        match &mut delayed {
                            Some(PublicationDelay::Transport(delayed)) => delayed.extend(heard),
                            _ => deliveries.extend(heard),
                        }
                    }
                    return Ok(());
                }
                if opcode(&message) == Opcode::PrepareFlow {
                    let to = usize::from(message.part_slice(0).unwrap()[0] - 1);
                    if slow.contains(&to) {
                        return Err(omq_tokio::TrySendError::Full(message));
                    }
                    *repair_count += 1;
                }
                deliveries.extend(route(from, message));
                Ok(())
            })
            .unwrap();
    }
    for (to, message) in deliveries {
        deliver(&mut actors[to], &message, now);
    }
}

#[test]
fn control_overtaking_publication_does_not_start_duplicate_repair() {
    delayed_publication(false);
}

#[test]
fn local_publication_pressure_retries_the_same_frame_before_lossy_transport() {
    delayed_publication(true);
}

fn delayed_publication(handoff: bool) {
    let (mut controller, io) = setup();
    let (mut actors, pending) = cluster(&mut controller, &io, 0);
    let mut pending = std::pin::pin!(pending);
    let (mut publications, mut repairs) = (0, 0);
    let mut delayed = Vec::new();
    for turn in 0..20 {
        let now = Duration::from_micros(turn * 100);
        network_step(
            &mut actors,
            now,
            false,
            &[],
            &mut publications,
            &mut repairs,
            Some(if handoff {
                PublicationDelay::Handoff(&mut delayed)
            } else {
                PublicationDelay::Transport(&mut delayed)
            }),
        );
        settle(&mut controller, &[]);
        assert!(poll(pending.as_mut()).is_pending());
    }
    if handoff {
        assert_eq!(publications, 0);
        assert_ne!(delayed.len(), 0);
        let first = &delayed[0].1;
        for (from, message) in &delayed {
            assert_eq!(*from, 0);
            for part in 0..4 {
                assert_eq!(message.part_slice(part), first.part_slice(part));
            }
        }
        delayed.clear();
    } else {
        assert_eq!(publications, 1);
        assert_eq!(delayed.len(), 2);
    }
    assert_eq!(repairs, 0, "moving PUB must not trigger speculative repair");
    for (to, message) in delayed {
        assert!(
            actors[to]
                .receive_data(&message, Duration::from_millis(2))
                .unwrap()
        );
    }
    let mut confirmed = false;
    for turn in 20..10000 {
        let now = Duration::from_micros(turn * 100);
        step(
            &mut actors,
            now,
            false,
            &[],
            &mut publications,
            &mut repairs,
        );
        settle(&mut controller, &[]);
        if let Poll::Ready(result) = poll(pending.as_mut()) {
            assert!(matches!(
                result.unwrap().outcome,
                ProposalOutcome::Committed { .. }
            ));
            confirmed = true;
            break;
        }
    }
    assert!(confirmed, "delayed PUB must confirm");
    assert_eq!(publications, 1);
    assert_eq!(repairs, 0);
    for actor in actors {
        close(&mut controller, actor);
    }
}

#[test]
fn lost_final_publication_repairs_and_confirms_without_another_append() {
    let (mut controller, io) = setup();
    let (mut actors, pending) = cluster(&mut controller, &io, 0);
    let mut pending = std::pin::pin!(pending);
    let (mut publications, mut repairs) = (0, 0);
    let mut confirmed = false;
    let mut first_repair = None;
    for turn in 0..10000 {
        let now = Duration::from_micros(turn * 100);
        step(&mut actors, now, true, &[], &mut publications, &mut repairs);
        if repairs > 0 && first_repair.is_none() {
            first_repair = Some(now);
        }
        settle(&mut controller, &[]);
        if let Poll::Ready(result) = poll(pending.as_mut()) {
            assert!(matches!(
                result.unwrap().outcome,
                ProposalOutcome::Committed { .. }
            ));
            confirmed = true;
            break;
        }
    }
    assert!(confirmed, "lost idle tail must repair");
    assert_eq!(publications, 1, "publish canonical group once");
    assert!(repairs > 0, "lost PUB requires correlated PEER repair");
    assert!(first_repair.unwrap() < Duration::from_millis(100));
    for actor in actors {
        close(&mut controller, actor);
    }
}

/// The three copies of one partition, and a proposal of its leader.
fn configured_cluster(
    controller: &mut Controller,
    io: &Local,
    settings: ActorSettings,
) -> (Vec<Actor>, PendingProposal) {
    let mut leader = configured_actor(controller, io, 0, 0, settings);
    let mut buffer = leader.lease_proposal_buffer().unwrap();
    buffer
        .push(ozzy_journal::operation::OperationKind::Barrier, &[1; 16])
        .unwrap();
    let pending = leader.take_submitter().unwrap().try_submit(buffer).unwrap();
    let mut actors = vec![Actor::new(leader)];
    for broker in 1..3 {
        let actor = configured_actor(controller, io, 0, broker, settings);
        actors.push(Actor::new(actor));
    }
    (actors, pending)
}

/// The repair reads the journal, so the evidence does not wait for its quiet
/// moment.
#[test]
fn one_slow_follower_does_not_gate_the_healthy_pair() {
    let (mut controller, io) = setup();
    let settings = ActorSettings {
        evidence_quiet: Duration::from_secs(10),
        ..Default::default()
    };
    let (mut actors, pending) = configured_cluster(&mut controller, &io, settings);
    let mut pending = std::pin::pin!(pending);
    let (mut publications, mut repairs) = (0, 0);
    let mut confirmed = false;
    for turn in 0..10000 {
        let now = Duration::from_micros(turn * 100);
        step(
            &mut actors,
            now,
            false,
            &[1],
            &mut publications,
            &mut repairs,
        );
        settle(&mut controller, &[]);
        if let Poll::Ready(result) = poll(pending.as_mut()) {
            assert!(matches!(
                result.unwrap().outcome,
                ProposalOutcome::Committed { .. }
            ));
            confirmed = true;
            break;
        }
    }
    assert!(confirmed, "slow follower blocked healthy pair");
    assert_eq!(publications, 1);
    assert_eq!(actors[1].status().normal.unwrap().accepted, Prefix::GENESIS);
    assert_eq!(actors[2].status().normal.unwrap().accepted.op.0, 1);
    // With no more writes, removing pressure must repair the slow copy.
    for turn in 10000..20000 {
        let now = Duration::from_micros(turn * 100);
        step(
            &mut actors,
            now,
            false,
            &[],
            &mut publications,
            &mut repairs,
        );
        settle(&mut controller, &[]);
        if actors[1].status().normal.unwrap().applied.op.0 == 1 {
            break;
        }
    }
    assert_eq!(actors[1].status().normal.unwrap().applied.op.0, 1);
    assert!(repairs > 0);
    for actor in actors {
        close(&mut controller, actor);
    }
}

#[test]
fn both_slow_followers_cannot_confirm_from_transport_or_receipts() {
    let (mut controller, io) = setup();
    let (mut actors, pending) = cluster(&mut controller, &io, 0);
    let mut pending = std::pin::pin!(pending);
    let (mut publications, mut repairs) = (0, 0);
    for turn in 0..1000 {
        let now = Duration::from_micros(turn * 100);
        step(
            &mut actors,
            now,
            false,
            &[1, 2],
            &mut publications,
            &mut repairs,
        );
        settle(&mut controller, &[]);
        assert!(poll(pending.as_mut()).is_pending());
    }
    assert_eq!(publications, 1);
    assert_eq!(repairs, 0);
    let leader = actors[0].status().normal.unwrap();
    assert_eq!(leader.accepted.op.0, 1);
    assert_eq!(leader.committed, Prefix::GENESIS);
    assert_eq!(actors[1].status().normal.unwrap().accepted, Prefix::GENESIS);
    assert_eq!(actors[2].status().normal.unwrap().accepted, Prefix::GENESIS);
    let mut confirmed = false;
    for turn in 1000..10000 {
        let now = Duration::from_micros(turn * 100);
        step(
            &mut actors,
            now,
            false,
            &[1],
            &mut publications,
            &mut repairs,
        );
        settle(&mut controller, &[]);
        if let Poll::Ready(result) = poll(pending.as_mut()) {
            assert!(matches!(
                result.unwrap().outcome,
                ProposalOutcome::Committed { .. }
            ));
            confirmed = true;
            break;
        }
    }
    assert!(confirmed, "one resumed follower must restore progress");
    assert!(repairs > 0);
    for actor in actors {
        close(&mut controller, actor);
    }
}

#[test]
fn blocked_repair_waits_for_progress_without_waking_itself() {
    blocked_data(false);
}

#[test]
fn contiguous_publication_waits_for_local_capacity_without_becoming_loss() {
    blocked_data(true);
}

fn blocked_data(publication: bool) {
    let (mut controller, io) = setup();
    let (mut actors, pending) = cluster(&mut controller, &io, 0);
    let domain = crate::memory::Domain::new(None, 4096).unwrap();
    let owner = domain
        .owner(crate::memory::Limits {
            bytes: 4096,
            buffers: 1,
            cache_bytes: 4096,
        })
        .unwrap();
    let blocked = futures::executor::block_on(owner.lease(4096)).unwrap();
    actors[1].bind_receive_owner(&owner).unwrap();
    let wanted = if publication {
        Opcode::PreparePub
    } else {
        Opcode::PrepareFlow
    };
    let mut now = Duration::ZERO;
    let mut held = None;
    for _ in 0..1000 {
        for (to, message) in collect(&mut actors, now) {
            if to == 1 && is_data(&message) {
                held = held.or(Some(message).filter(|message| opcode(message) == wanted));
            } else {
                deliver(&mut actors[to], &message, now);
            }
        }
        settle(&mut controller, &[]);
        if held.is_some() {
            break;
        }
        now += Duration::from_millis(1);
    }
    let held = held.expect("follower data reached transport");
    actors[1].advance(now).unwrap();
    assert!(!actors[1].receive_data(&held, now).unwrap());
    {
        let changed = std::pin::pin!(actors[1].changed(now));
        assert!(
            poll(changed).is_pending(),
            "full follower data must not spin"
        );
    }
    if publication {
        now += Duration::from_millis(200);
        let tail = actors[0].status().normal.unwrap().accepted;
        let response = probe_follower(
            &mut actors[1],
            tail,
            LinkSessionId::from_bytes([61; 16]),
            now,
        );
        assert_eq!(response.repair_limit, Some(response.report.received.op));
        assert_eq!(response.report.received, Prefix::GENESIS);
        let new_session = LinkSessionId::from_bytes([62; 16]);
        actors[1]
            .replace_session(
                NodeId::from_bytes([1; 16]),
                LinkSessionId::from_bytes([61; 16]),
                new_session,
                now,
            )
            .unwrap();
        let fenced = probe_follower(&mut actors[1], tail, new_session, now);
        assert_eq!(
            fenced.repair_limit, None,
            "fenced held frame cannot suppress repair"
        );
    }
    drop(blocked);
    assert!(actors[1].receive_data(&held, now).unwrap());
    drop(pending);
    for actor in actors {
        close(&mut controller, actor);
    }
}

fn probe_follower(
    actor: &mut Actor,
    tail: Prefix,
    session: LinkSessionId,
    now: Duration,
) -> ozzy_replication::wire::FlowState {
    actor.advance(now).unwrap();
    let request_id = ozzy_proto::RequestId::from_bytes([71; 16]);
    let mut metadata = vec![0; 4096];
    let encoded = ozzy_replication::wire::encode_flow_probe(
        NodeId::from_bytes([1; 16]),
        session,
        ozzy_replication::wire::FlowProbe {
            scope: actor.status().scope,
            request_id,
            tail,
        },
        &mut metadata,
        WireLimits::default(),
    )
    .unwrap();
    let probe = Message::multipart([
        Bytes::from(vec![1; 16]),
        Bytes::copy_from_slice(&encoded.header),
        Bytes::copy_from_slice(&metadata[..encoded.metadata_bytes]),
        Bytes::new(),
    ]);
    actor.receive(&probe, now).unwrap();
    let configuration = config("/unused", 4).configuration.configuration();
    let sender = PeerBinding::new(configuration, NodeId::from_bytes([2; 16]), session).unwrap();
    let mut response = None;
    actor
        .flush(|message| {
            if opcode(&message) == Opcode::ReplicaState {
                let frames = std::array::from_fn::<_, 3, _>(|i| message.part_slice(i + 1).unwrap());
                let ReplicaMessage::Flow(FlowMessage::State(state)) =
                    wire::decode(&frames, sender, WireLimits::default()).unwrap()
                else {
                    panic!("not a receipt state")
                };
                if state.request_id == Some(request_id) {
                    response = Some(state);
                }
            }
            Ok(())
        })
        .unwrap();
    response.expect("follower must answer control probes")
}

/// In one instant each timer fires at most once, so a COMMIT or vote that
/// repeats the previous one on its stream came from an event, not a timer.
fn assert_no_repeats(sent: &[(usize, usize, Opcode, Bytes)], opcodes: &[Opcode]) {
    let mut last = std::collections::BTreeMap::new();
    for (from, to, command, metadata) in sent {
        if opcodes.contains(command) {
            let previous = last.insert((from, to, *command as u8), metadata);
            assert_ne!(previous, Some(metadata), "{command:?} from {from} to {to}");
        }
    }
    for command in opcodes {
        assert!(
            last.keys().any(|key| key.2 == *command as u8),
            "no {command:?} seen"
        );
    }
}

/// Controls each actor sent at `now`, as (from, to, opcode, metadata), after
/// one turn that delivers every message, publications to both backups.
type Sent = Vec<(usize, usize, Opcode, Bytes)>;

fn publication_turn(actors: &mut [Actor], now: Duration, sent: &mut Sent) {
    let messages = collect(actors, now);
    for (to, message) in &messages {
        if message.len() == 4 && opcode(message) != Opcode::PreparePub {
            let from = usize::from(message.part_slice(0).unwrap()[0] - 1);
            sent.push((from, *to, opcode(message), message.part_bytes(2).unwrap()));
        }
    }
    for (to, message) in messages {
        deliver(&mut actors[to], &message, now);
    }
}

/// Turns at `now` until the proposal confirms, then 30 more.
fn confirm_publication(
    controller: &mut Controller,
    actors: &mut [Actor],
    mut pending: std::pin::Pin<&mut PendingProposal>,
    now: Duration,
    sent: &mut Sent,
) {
    let mut confirmed = None;
    for turn in 0..1000 {
        publication_turn(actors, now, sent);
        settle(controller, &[]);
        if confirmed.is_none()
            && let Poll::Ready(result) = poll(pending.as_mut())
        {
            assert!(matches!(
                result.unwrap().outcome,
                ProposalOutcome::Committed { .. }
            ));
            confirmed = Some(turn);
        }
        if confirmed.is_some_and(|at| turn > at + 30) {
            return;
        }
    }
    panic!("publication must confirm");
}

#[test]
fn settled_publication_repeats_no_commit_or_vote_within_an_instant() {
    let (mut controller, io) = setup();
    let (mut actors, pending) = cluster(&mut controller, &io, 0);
    let pending = std::pin::pin!(pending);
    let mut sent = Vec::new();
    let now = Duration::from_millis(1);
    confirm_publication(&mut controller, &mut actors, pending, now, &mut sent);
    assert_no_repeats(&sent, &[Opcode::Commit, Opcode::PrepareOk]);
    for actor in actors {
        close(&mut controller, actor);
    }
}

#[test]
fn a_commit_no_prepare_carried_goes_alone_after_the_wait() {
    let wait = Duration::from_millis(10);
    let (mut controller, io) = setup();
    let settings = ActorSettings {
        backup_waits: BackupWaits {
            commit: wait,
            ..actor_config().backup_waits
        },
        ..Default::default()
    };
    let (mut actors, pending) = configured_cluster(&mut controller, &io, settings);
    let pending = std::pin::pin!(pending);
    let mut sent = Vec::new();
    let now = Duration::from_millis(1);
    confirm_publication(&mut controller, &mut actors, pending, now, &mut sent);
    let commits = |sent: &Sent| sent.iter().filter(|s| s.2 == Opcode::Commit).count();
    assert_eq!(commits(&sent), 0, "the leader replies before announcing");
    let committed = actors[0].status().normal.unwrap().committed;
    assert!(committed.op.0 > 0);
    for actor in &actors[1..] {
        assert!(actor.status().normal.unwrap().applied.op < committed.op);
    }
    for _ in 0..30 {
        publication_turn(&mut actors, now + wait, &mut sent);
        settle(&mut controller, &[]);
    }
    assert_eq!(commits(&sent), 2, "one COMMIT per backup after the wait");
    for actor in &actors[1..] {
        assert_eq!(actor.status().normal.unwrap().applied, committed);
    }
    for actor in actors {
        close(&mut controller, actor);
    }
}

#[test]
fn backups_that_do_not_vote_get_a_probe_after_the_wait() {
    let (mut controller, io) = setup();
    let wait = Duration::from_millis(50);
    let settings = ActorSettings {
        backup_waits: BackupWaits {
            probe: wait,
            ..actor_config().backup_waits
        },
        ..Default::default()
    };
    let (mut actors, pending) = configured_cluster(&mut controller, &io, settings);
    let mut pending = std::pin::pin!(pending);
    // Votes get lost, all else arrives.
    let mut probes = |now: Duration| {
        let mut probes = 0;
        for _ in 0..30 {
            for (to, message) in collect(&mut actors, now) {
                let vote = message.len() == 4 && opcode(&message) == Opcode::PrepareOk;
                if !vote {
                    deliver(&mut actors[to], &message, now);
                }
                probes +=
                    usize::from(message.len() == 4 && opcode(&message) == Opcode::ReplicaOpen);
            }
            settle(&mut controller, &[]);
        }
        probes
    };
    let start = Duration::from_millis(1);
    assert_eq!(probes(start), 2, "one opens the channel of each backup");
    assert_eq!(probes(wait), 0, "1 ms is left");
    assert_eq!(probes(start + wait), 2);
    assert!(poll(pending.as_mut()).is_pending());
    for actor in actors {
        close(&mut controller, actor);
    }
}

#[test]
fn a_shutdown_publishes_the_evidence_that_waits_for_a_quiet_moment() {
    let (mut controller, io) = setup();
    let settings = ActorSettings {
        evidence_quiet: Duration::from_secs(10),
        ..Default::default()
    };
    let (mut actors, pending) = configured_cluster(&mut controller, &io, settings);
    let pending = std::pin::pin!(pending);
    let now = Duration::from_millis(1);
    confirm_publication(&mut controller, &mut actors, pending, now, &mut Vec::new());
    let written = actors[0].status().normal.unwrap().journal.written.0;
    assert!(written > 0);
    let proven = |controller: &Controller| {
        [0, 1, 2].map(|broker| {
            let path = actor_journal(0, broker, settings).root.join("DURABLE");
            let evidence = controller.image().bytes(&path, true).unwrap();
            u64::from_be_bytes(evidence[72..80].try_into().unwrap())
        })
    };
    assert_eq!(proven(&controller), [0; 3]);
    close_all(&mut controller, actors);
    assert_eq!(proven(&controller), [written; 3]);
}
