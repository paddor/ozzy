use super::*;
use crate::replica_actor::{
    ActorIds, RecoveryActor, RecoveryTiming,
    simulation::{ControlledRecovery, RecoveryTransition},
};
use crate::replica_journal::{
    OwnedRecoveringJournal, OwnedRecoveryGenerations, OwnedRecoveryOpen, ShardRecoveringJournal,
};

use ozzy_replication::{
    Scope, StartViewChange,
    wire::{Control, encode_control},
};

type Recovering = ControlledRecovery<ShardRecoveringJournal>;
mod busy;
mod scheduled;

fn recovery(controller: &mut Controller, io: Local) -> Recovering {
    ControlledRecovery::new(recovery_actor(controller, io, actor_config().sessions).0)
}

/// The new store of the copy that recovers.
fn replacement_config() -> OwnedConfig {
    let mut config = config("/replacement", 4);
    config.identity.replica_node_id = NodeId::from_bytes([3; 16]);
    config.append_buffers = 12;
    config
}

pub(super) fn recovery_actor(
    controller: &mut Controller,
    io: Local,
    sessions: [LinkSessionId; 3],
) -> (RecoveryActor<ShardRecoveringJournal>, crate::memory::Owner) {
    let memory = payload_owner(1024 * 1024);
    let mode = OwnedRecoveryOpen::FormatNew {
        segment_capacity: 32768,
    };
    let store = (replacement_config(), mode);
    let actor = recovery_of(controller, io, store, sessions, Some(&memory));
    (actor, memory)
}

/// The copy that `config` describes, opened for a recovery as `mode` says.
pub(super) fn recovery_of(
    controller: &mut Controller,
    io: Local,
    (config, mode): (OwnedConfig, OwnedRecoveryOpen),
    sessions: [LinkSessionId; 3],
    memory: Option<&crate::memory::Owner>,
) -> RecoveryActor<ShardRecoveringJournal> {
    let generations = OwnedRecoveryGenerations {
        attempt: JournalGeneration(900),
        temporary: JournalGeneration(901),
    };
    let (mut owner, startup) = drive(
        controller,
        OwnedRecoveringJournal::start(config, io, generations, mode),
    )
    .unwrap();
    if let Some(memory) = memory {
        owner.bind_append_memory(memory).unwrap();
    }
    let journal =
        ShardRecoveringJournal::from_owned(owner, ShardJournalConfig::default(), || 123).unwrap();
    let ids = ActorIds::deterministic(
        std::num::NonZeroU64::new(9).unwrap(),
        crate::replica_actor::ReceiptHandles::default(),
    );
    let config = ActorConfig {
        sessions,
        ..actor_config()
    };
    RecoveryActor::new_with_ids(journal, startup, config, RecoveryTiming::default(), ids).unwrap()
}

pub(super) fn replace_sender(mut message: Message, from: usize) -> (usize, Message) {
    let route = message.pop_front().unwrap();
    let to = usize::from(route[0] - 1);
    (
        to,
        Message::with_prefix(bytes::Bytes::from(vec![from as u8 + 1; 16]), message),
    )
}

/// The word of `broker` that it leaves for the view in `scope`.
pub(super) fn leaves_for(broker: u8, scope: Scope) -> Message {
    let mut metadata = [0; 256];
    let control = Control::StartViewChange(StartViewChange { scope });
    let from = NodeId::from_bytes([broker + 1; 16]);
    let session = actor_config().sessions[usize::from(broker)];
    let encoded = encode_control(from, session, control, &mut metadata).unwrap();
    Message::multipart([
        bytes::Bytes::copy_from_slice(from.as_bytes()),
        bytes::Bytes::copy_from_slice(&encoded.header),
        bytes::Bytes::copy_from_slice(&metadata[..encoded.metadata_bytes]),
        bytes::Bytes::new(),
    ])
}

/// One turn of the two voters a recovering copy asks, with what they sent.
pub(super) fn donor_turns(actors: &mut [Actor], now: Duration) -> Vec<(usize, Message)> {
    let mut messages = Vec::new();
    for (from, actor) in actors.iter_mut().enumerate().take(2) {
        actor.advance(now).unwrap();
        if let Poll::Ready(result) = poll(std::pin::pin!(actor.complete_disk(now))) {
            result.unwrap();
        }
        actor
            .flush(|message| {
                messages.push(replace_sender(message, from));
                Ok(())
            })
            .unwrap();
    }
    messages
}

fn round_recovery(actors: &mut [Actor], recovering: &mut Recovering, now: Duration) {
    let mut messages = donor_turns(actors, now);
    recovering.advance(now).unwrap();
    if !recovering.transition_pending() {
        let mut disk = std::pin::pin!(recovering.complete_disk(now));
        if let Poll::Ready(result) = poll(disk.as_mut()) {
            result.unwrap();
        }
    }
    if !recovering.transition_pending() {
        recovering
            .flush(|message| {
                messages.push(replace_sender(message, 2));
                Ok(())
            })
            .unwrap();
    }
    for (to, message) in messages {
        if to == 2 {
            if !recovering.transition_pending() {
                recovering.receive(&message, now).unwrap();
            }
        } else {
            actors[to].receive(&message, now).unwrap();
        }
    }
}

#[test]
fn shard_owned_recovery_actor_publishes_and_rejoins_without_journal_workers() {
    rebuild();
}

fn rebuild() {
    let (mut controller, io) = setup();
    let (mut actors, pending) = cluster(&mut controller, &io, 0);
    let mut pending = std::pin::pin!(pending);
    let mut confirmed = false;
    for _ in 0..10000 {
        round(&mut actors, Duration::ZERO);
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
        if let Poll::Ready(reply) = poll(pending.as_mut()) {
            assert!(
                matches!(reply.unwrap().outcome, ProposalOutcome::Committed { through, .. } if through.op.0 == 1)
            );
            confirmed = true;
            break;
        }
    }
    assert!(confirmed);
    let mut recovering = recovery(&mut controller, io);
    let mut finished = false;
    for _ in 0..10000 {
        round_recovery(&mut actors, &mut recovering, Duration::ZERO);
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
        if recovering.transition_pending() {
            finished = true;
            break;
        }
    }
    assert!(
        finished,
        "recovery did not finish: {:?}",
        recovering.status()
    );
    assert!(!recovering.status().application_ready);
    assert!(recovering.status().normal.is_none());
    let mut transition = std::pin::pin!(recovering.transition());
    let mut replacement = None;
    for _ in 0..10000 {
        if let Poll::Ready(result) = poll(transition.as_mut()) {
            let RecoveryTransition::Normal(actor) = result.unwrap() else {
                panic!("published recovery must reopen for election");
            };
            replacement = Some(ControlledReplica::new(*actor));
            break;
        }
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
    }
    let replacement = replacement.expect("recovery adoption");
    assert!(!replacement.status().application_ready);
    let old = std::mem::replace(&mut actors[2], replacement);
    close(&mut controller, old);
    let mut activated = false;
    for step in 0..10000 {
        round(&mut actors, Duration::from_millis(step / 100));
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
        if actors.iter().all(|actor| {
            let status = actor.status();
            status.application_ready
                && status.scope.view > 0
                && status.normal.is_some_and(|normal| normal.applied.op.0 == 1)
        }) {
            activated = true;
            break;
        }
    }
    assert!(activated, "recovered broker failed election/activation");
    for actor in actors {
        close(&mut controller, actor);
    }
}
