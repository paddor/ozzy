//! What a broker announces of a partition whose copy recovers.

use super::super::super::{
    Actor, cluster,
    recovery::{donor_turns, recovery_actor, replace_sender},
    round,
};
use super::*;
use crate::replica_actor::ScheduledRecovery;
use ozzy_replication::{
    Scope, StartViewChange,
    wire::{Control, encode_control},
};

/// A view later than any the copies reach on their own here.
const NEWER: u64 = 5;

/// What a copy did in the turns after it heard of the newer view.
enum After {
    Recovers,
    /// It votes, from this view on.
    Votes(u64),
}

/// The other two can move to a newer view at any step of a recovery, also
/// while the copy publishes the history it took in the old one. It then
/// starts in an older view than it heard of. Its broker must not announce
/// that view: the dispatcher refuses it, which stops the broker.
#[test]
fn a_recovered_copy_never_announces_an_older_view_than_it_heard_of() {
    let (mut heard_at, mut behind) = (0, 0);
    while let Some(after) = recover(heard_at) {
        behind += usize::from(matches!(after, After::Votes(view) if view < NEWER));
        heard_at += 1;
    }
    assert!(behind > 0, "no copy started behind the view it heard of");
}

/// Recover a copy that hears of the newer view before turn `heard_at`.
/// `None` when it voted before that.
fn recover(heard_at: usize) -> Option<After> {
    let (mut controller, io) = setup();
    let (mut donors, pending) = cluster(&mut controller, &io, 0);
    drop(pending);
    for _ in 0..1000 {
        round(&mut donors, Duration::ZERO);
        settle(&mut controller, &[]);
        let mut others = donors[..2].iter().map(Actor::status);
        if others.all(|status| status.normal.is_some_and(|normal| normal.applied.op.0 == 1)) {
            break;
        }
    }
    let scope = donors[0].status().scope;
    let identity = (
        scope.group_id,
        ozzy_proto::PartitionIncarnation::from_bytes([91; 16]),
    );
    let (actor, memory) = recovery_actor(&mut controller, io, actor_config().sessions);
    let mut recovery = ScheduledRecovery::new(actor);
    recovery.bind_receive_owner(&memory).unwrap();
    let copy = PartitionActor::Recovering(Box::new(recovery));
    let mut shard = PartitionActors::new(vec![copy], 1, 1).unwrap();
    let mut service = service(vec![shard.route_state(identity.0, identity.1).unwrap()]);
    let mut port = service
        .port(&omq_tokio::Context::new(), 7, budgets())
        .unwrap();
    let mut publisher = RoutePublisher::new(&shard, &[identity], 1).unwrap();
    let mut after = After::Recovers;
    for turn in 0..heard_at + 200 {
        if turn == heard_at {
            if !shard.recovering() {
                return None;
            }
            let heard = newer_view(scope);
            shard.receive(identity.0, &heard, Duration::ZERO).unwrap();
        }
        let mut messages = donor_turns(&mut donors, Duration::ZERO);
        let mut cx = Context::from_waker(Waker::noop());
        let polled = shard.poll_progress(&mut cx, Duration::ZERO, |_, message| {
            messages.push(replace_sender(message, 2));
            Ok(())
        });
        assert!(polled.is_pending(), "the copy stopped: {polled:?}");
        for (to, message) in messages {
            if to == 2 {
                shard.receive(identity.0, &message, Duration::ZERO).unwrap();
            } else {
                donors[to].receive(&message, Duration::ZERO).unwrap();
            }
        }
        if matches!(after, After::Recovers) && !shard.recovering() {
            let route = shard.route_state(identity.0, identity.1).unwrap();
            after = After::Votes(route.view);
        }
        port.poll_progress(&mut cx, true).unwrap();
        let result = publisher.poll_progress(&mut cx, &shard, &mut port);
        assert!(result.is_pending(), "heard at {heard_at}: {result:?}");
        service.poll_command().unwrap();
        settle(&mut controller, &[]);
    }
    Some(after)
}

/// Another voter's word that it leaves for the newer view.
fn newer_view(scope: Scope) -> Message {
    let mut metadata = [0; 256];
    let scope = Scope {
        view: NEWER,
        ..scope
    };
    let heard = Control::StartViewChange(StartViewChange { scope });
    let (from, session) = (NodeId::from_bytes([1; 16]), actor_config().sessions[0]);
    let encoded = encode_control(from, session, heard, &mut metadata).unwrap();
    Message::multipart([
        bytes::Bytes::copy_from_slice(from.as_bytes()),
        bytes::Bytes::copy_from_slice(&encoded.header),
        bytes::Bytes::copy_from_slice(&metadata[..encoded.metadata_bytes]),
        bytes::Bytes::new(),
    ])
}
