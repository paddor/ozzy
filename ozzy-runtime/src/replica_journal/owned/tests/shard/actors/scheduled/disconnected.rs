use super::*;
use ozzy_proto::Opcode;

const UNBOUND: LinkSessionId = LinkSessionId::from_bytes([0; 16]);

fn connect(actors: &mut [Actor], other: usize, session: LinkSessionId, now: Duration) {
    for (local, remote) in [(0, other), (other, 0)] {
        assert!(
            actors[local]
                .replace_session(
                    NodeId::from_bytes([remote as u8 + 1; 16]),
                    UNBOUND,
                    session,
                    now,
                )
                .unwrap()
        );
    }
}

fn unbound_cluster(
    controller: &mut Controller,
    io: &Local,
) -> (
    Vec<Actor>,
    PendingProposal,
    crate::replica_actor::ProposalSubmitter,
) {
    let mut actors = Vec::new();
    let mut pending = None;
    let mut proposal = None;
    for broker in 0..3 {
        let mut actor = configured_actor(
            controller,
            io,
            0,
            broker,
            ActorSettings {
                sessions: [UNBOUND; 3],
                ..Default::default()
            },
        );
        if broker == 0 {
            let mut buffer = actor.lease_proposal_buffer().unwrap();
            buffer
                .push(ozzy_journal::operation::OperationKind::Barrier, &[1; 16])
                .unwrap();
            let mut lane = actor.take_submitter().unwrap();
            pending = Some(lane.try_submit(buffer).unwrap());
            proposal = Some(lane);
        }
        actors.push(Actor::new(actor));
    }
    (actors, pending.unwrap(), proposal.unwrap())
}

#[test]
fn unbound_startup_and_disconnected_intake_never_fabricate_sessions_or_confirmations() {
    let (mut controller, io) = setup();
    let (mut actors, pending, proposal) = unbound_cluster(&mut controller, &io);
    let mut pending = std::pin::pin!(pending);
    // Publications need no session. Every one is lost here.
    let bound = |(_, message): &(usize, Message)| opcode(message) != Opcode::PreparePub;
    for _ in 0..1000 {
        assert!(!collect(&mut actors, Duration::ZERO).iter().any(bound));
        settle(&mut controller, &[]);
    }
    assert_eq!(actors[0].status().normal.unwrap().accepted.op.0, 1);
    assert!(poll(pending.as_mut()).is_pending());
    assert!(
        actors
            .iter()
            .all(|actor| actor.status().normal.unwrap().committed == Prefix::GENESIS)
    );

    let first = LinkSessionId::from_bytes([71; 16]);
    connect(&mut actors, 1, first, Duration::ZERO);
    let mut now = Duration::ZERO;
    let mut stale = None;
    for _ in 0..1000 {
        now += Duration::from_millis(1);
        for (to, message) in collect(&mut actors, now).into_iter().filter(bound) {
            assert_ne!(to, 2, "unbound broker received traffic");
            if message.len() == 4 {
                assert_eq!(envelope(&message).session, Some(first));
            }
            if opcode(&message) == Opcode::PrepareFlow {
                stale = Some(message);
            } else {
                deliver(&mut actors[to], &message, now);
            }
        }
        settle(&mut controller, &[]);
        if stale.is_some() {
            break;
        }
    }
    let stale = stale.expect("previously unbound template did not acquire a live header");
    for (local, remote) in [(0, 1), (1, 0)] {
        let remote = NodeId::from_bytes([remote + 1; 16]);
        assert!(
            actors[local]
                .disconnect_session(remote, first, now)
                .unwrap()
        );
        assert!(
            !actors[local]
                .disconnect_session(remote, first, now)
                .unwrap()
        );
    }
    for follower in [1, 2] {
        deliver(&mut actors[follower], &stale, now);
        drain_stale(&mut controller, &mut actors[follower], now);
        assert_eq!(
            actors[follower].status().normal.unwrap().accepted,
            Prefix::GENESIS
        );
    }
    for _ in 0..32 {
        assert!(!collect(&mut actors, now).iter().any(bound));
        settle(&mut controller, &[]);
    }
    assert!(poll(pending.as_mut()).is_pending());

    let replacement = LinkSessionId::from_bytes([72; 16]);
    connect(&mut actors, 1, replacement, now);
    assert!(matches!(
        actors[0].disconnect_session(NodeId::from_bytes([2; 16]), first, now,),
        Err(ScheduleError::Binding)
    ));
    let mut confirmed = false;
    for _ in 0..10000 {
        now += Duration::from_millis(1);
        for (to, message) in collect(&mut actors, now).into_iter().filter(bound) {
            assert_ne!(to, 2);
            if message.len() == 4 {
                assert_eq!(envelope(&message).session, Some(replacement));
            }
            deliver(&mut actors[to], &message, now);
        }
        settle(&mut controller, &[]);
        if !confirmed && let Poll::Ready(result) = poll(pending.as_mut()) {
            assert!(matches!(
                result.unwrap().outcome,
                ProposalOutcome::Committed { .. }
            ));
            confirmed = true;
        }
        if confirmed && actors[1].status().normal.unwrap().applied.op.0 == 1 {
            break;
        }
    }
    assert!(confirmed);
    assert_eq!(actors[1].status().normal.unwrap().applied.op.0, 1);
    assert_eq!(actors[2].status().normal.unwrap().accepted, Prefix::GENESIS);

    catch_up_last(&mut controller, &mut actors, now);
    for actor in actors {
        close(&mut controller, actor);
    }
    drop(proposal);
}

fn catch_up_last(controller: &mut Controller, actors: &mut [Actor], mut now: Duration) {
    // The absent broker can catch up from the same cached canonical bytes.
    connect(actors, 2, LinkSessionId::from_bytes([73; 16]), now);
    for _ in 0..10000 {
        now += Duration::from_millis(1);
        round(actors, now);
        settle(controller, &[]);
        if actors[2].status().normal.unwrap().applied.op.0 == 1 {
            break;
        }
    }
    assert_eq!(actors[2].status().normal.unwrap().applied.op.0, 1);
}
