//! What a broker announces of a partition whose copy recovers.

use super::super::super::{
    Actor, cluster,
    recovery::{donor_turns, recovery_actor, replace_sender},
    round,
};
use super::*;
use crate::{
    frontend::Port,
    replica_actor::{RoutePublicationError, ScheduledRecovery},
};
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

/// A dispatcher that holds one state of the partition, and what the shard
/// announces to it.
struct Watch {
    service: Service,
    port: Port,
    publisher: RoutePublisher,
    held: directory::RouteState,
}

impl Watch {
    /// Nothing is announced to it yet.
    fn new(shard: &PartitionActors, held: directory::RouteState) -> Self {
        let mut service = service(vec![held.clone()]);
        let port = service
            .port(&omq_tokio::Context::new(), 7, budgets())
            .unwrap();
        Self {
            service,
            port,
            publisher: RoutePublisher::new(shard, &[], 1).unwrap(),
            held,
        }
    }

    /// Announce the partition from now on.
    fn begin(&mut self, shard: &PartitionActors) {
        self.publisher.insert(shard, self.held.clone()).unwrap();
    }

    /// Announce the state that `shard` is in.
    fn turn(&mut self, shard: &PartitionActors) -> Poll<Result<(), RoutePublicationError>> {
        let mut cx = Context::from_waker(Waker::noop());
        self.port.poll_progress(&mut cx, true).unwrap();
        let result = self.publisher.poll_progress(&mut cx, shard, &mut self.port);
        self.service.poll_command().unwrap();
        result
    }
}

/// The other two can move to a newer view at any step of a recovery, also
/// while the copy publishes the history it took in the old one. It then
/// starts in an older view than it heard of. Its broker must not announce
/// that view: the dispatcher refuses it, which stops the broker. The
/// dispatcher can hold the newer view from an announcement, or from the
/// install of a runtime topic partition that it answers after the recovery.
#[test]
fn a_recovered_copy_never_announces_an_older_view_than_it_heard_of() {
    let (mut heard_at, mut behind) = (0, 0);
    while let Some(after) = recover(heard_at) {
        behind += usize::from(matches!(after, After::Votes(view) if view < NEWER));
        heard_at += 1;
    }
    assert!(behind > 0, "no copy started behind the view it heard of");
}

/// A copy that voted can fall back to recovery before it follows the newer
/// view. It is then in the older one, and the dispatcher holds the newer.
#[test]
fn a_copy_that_recovers_again_never_announces_an_older_view() {
    let (mut controller, io) = setup();
    let identity = config("/replacement", 4).identity;
    let shard = recovering(&mut controller, io);
    let partition = ozzy_proto::PartitionIncarnation::from_bytes([91; 16]);
    let mut held = shard.route_state(identity.group_id, partition).unwrap();
    assert!(held.view < NEWER);
    held.view = NEWER;
    let mut watch = Watch::new(&shard, held);
    watch.begin(&shard);
    for _ in 0..3 {
        let result = watch.turn(&shard);
        assert!(result.is_pending(), "{result:?}");
    }
}

/// A shard with one copy, which recovers.
fn recovering(controller: &mut Controller, io: Local) -> PartitionActors {
    let (actor, memory) = recovery_actor(controller, io, actor_config().sessions);
    let mut recovery = ScheduledRecovery::new(actor);
    recovery.bind_receive_owner(&memory).unwrap();
    let copy = PartitionActor::Recovering(Box::new(recovery));
    PartitionActors::new(vec![copy], 1, 1).unwrap()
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
    let mut shard = recovering(&mut controller, io);
    let route = |shard: &PartitionActors| shard.route_state(identity.0, identity.1).unwrap();
    let mut announced = Watch::new(&shard, route(&shard));
    announced.begin(&shard);
    let mut installed = None;
    let mut after = After::Recovers;
    for turn in 0..heard_at + 200 {
        if turn == heard_at {
            if !shard.recovers(identity.0) {
                return None;
            }
            let heard = newer_view(scope);
            shard.receive(identity.0, &heard, Duration::ZERO).unwrap();
            installed = Some(Watch::new(&shard, route(&shard)));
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
        if matches!(after, After::Recovers) && !shard.recovers(identity.0) {
            after = After::Votes(route(&shard).view);
            if let Some(installed) = &mut installed {
                installed.begin(&shard);
            }
        }
        for watch in std::iter::once(&mut announced).chain(&mut installed) {
            let result = watch.turn(&shard);
            assert!(result.is_pending(), "heard at {heard_at}: {result:?}");
        }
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
