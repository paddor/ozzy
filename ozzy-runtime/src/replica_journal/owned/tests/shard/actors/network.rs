//! What moves messages between the copies of a group, and completes their
//! file operations.

use super::*;
use crate::replica_actor::{PartitionActors, ScheduledReplica};
use ozzy_proto::Opcode;

pub(super) type Actor = ScheduledReplica;

/// One turn of every actor, then what they sent.
pub(super) fn round(actors: &mut [Actor], now: Duration) {
    round_without(actors, now, None);
}

/// As [`round`], while the broker `missing` neither runs nor receives.
pub(super) fn round_without(actors: &mut [Actor], now: Duration, missing: Option<usize>) {
    let mut messages = Vec::new();
    for (from, actor) in actors.iter_mut().enumerate() {
        if Some(from) != missing {
            messages.extend(turn(actor, from, now));
        }
    }
    for (to, message) in messages {
        if Some(to) != missing {
            deliver(&mut actors[to], &message, now);
        }
    }
}

/// One turn of every actor while no broker takes a message.
pub(super) fn round_blocked(actors: &mut [Actor]) {
    for actor in actors {
        actor.advance(Duration::ZERO).unwrap();
        observe(actor, Duration::ZERO);
        actor
            .flush(|message| Err(omq_tokio::TrySendError::Full(message)))
            .unwrap();
    }
}

/// One turn of every actor. Its messages, each with its receiver.
pub(super) fn collect(actors: &mut [Actor], now: Duration) -> Vec<(usize, Message)> {
    (actors.iter_mut().enumerate())
        .flat_map(|(from, actor)| turn(actor, from, now))
        .collect()
}

/// One turn of the broker `from`. Its messages, each with its receiver.
pub(super) fn turn(actor: &mut Actor, from: usize, now: Duration) -> Vec<(usize, Message)> {
    actor.advance(now).unwrap();
    observe(actor, now);
    sent(actor, from)
}

/// What the broker `from` has to send, each message with its receiver.
pub(super) fn sent(actor: &mut Actor, from: usize) -> Vec<(usize, Message)> {
    let mut messages = Vec::new();
    actor
        .flush(|message| {
            messages.extend(route(from, message));
            Ok(())
        })
        .unwrap();
    messages
}

/// Poll `actor` once. That cancels its observation, not the file work it
/// waits for.
pub(super) fn observe(actor: &mut Actor, now: Duration) {
    if let Poll::Ready(result) = poll(std::pin::pin!(actor.changed(now))) {
        result.unwrap();
    }
}

/// A message that the broker `from` sent, as each receiver gets it. The other
/// two brokers subscribe to a publication.
pub(in crate::replica_journal::owned::tests) fn route(
    from: usize,
    mut message: Message,
) -> Vec<(usize, Message)> {
    let published = opcode(&message) == Opcode::PreparePub;
    let receiver = message.pop_front().unwrap();
    let source = bytes::Bytes::from(vec![from as u8 + 1; 16]);
    (0..3)
        .filter(|to| {
            if published {
                *to != from
            } else {
                *to + 1 == usize::from(receiver[0])
            }
        })
        .map(|to| (to, Message::with_prefix(source.clone(), message.clone())))
        .collect()
}

/// The group of an outgoing message. A publication carries it as its topic.
pub(super) fn group_of(message: &Message) -> GroupId {
    let first = message.part_slice(0).expect("routed message");
    if opcode(message) == Opcode::PreparePub {
        return GroupId::from_bytes(first.try_into().unwrap());
    }
    let limits = ozzy_proto::EnvelopeLimits::default();
    let frames = std::array::from_fn::<_, 3, _>(|i| message.part_slice(i + 1).unwrap());
    let packet = ozzy_proto::decode_packet(&frames, limits).unwrap();
    ozzy_replication::wire::route(packet, limits)
        .unwrap()
        .group_id
}

/// `route`, with the message's group for a shard that hosts several.
pub(super) fn route_group(from: usize, message: Message) -> Vec<(usize, GroupId, Message)> {
    let group = group_of(&message);
    route(from, message)
        .into_iter()
        .map(|(to, message)| (to, group, message))
        .collect()
}

/// Whether `message` brings live or repaired records to a follower.
pub(super) fn is_data(message: &Message) -> bool {
    matches!(opcode(message), Opcode::PreparePub | Opcode::PrepareFlow)
}

/// Hand a routed message over as the broker does: data has its own lane.
pub(super) fn deliver(actor: &mut Actor, message: &Message, now: Duration) {
    if is_data(message) {
        assert!(actor.receive_data(message, now).unwrap(), "data must wait");
    } else {
        actor.receive(message, now).unwrap();
    }
}

/// Hand a routed message to the shard that owns `group`. False for data that
/// the shard would keep until the copy can take it.
pub(in crate::replica_journal::owned::tests) fn deliver_to(
    shard: &mut PartitionActors,
    group: ozzy_proto::GroupId,
    message: &Message,
    now: Duration,
) -> bool {
    if is_data(message) {
        return shard.receive_data(group, message, now).unwrap();
    }
    shard.receive(group, message, now).unwrap();
    true
}

pub(super) fn envelope(message: &Message) -> ozzy_proto::Envelope {
    let frames = std::array::from_fn::<_, 3, _>(|i| message.part_slice(i + 1).unwrap());
    ozzy_proto::decode_packet(&frames, ozzy_proto::EnvelopeLimits::default())
        .unwrap()
        .envelope
}

pub(super) fn opcode(message: &Message) -> Opcode {
    envelope(message).opcode
}

/// Complete every file operation but the `held` ones.
pub(in crate::replica_journal::owned::tests) fn settle(
    controller: &mut Controller,
    held: &[JobId],
) {
    for (id, _) in controller.jobs() {
        if !held.contains(&id) {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
    }
}

pub(super) fn close(controller: &mut Controller, actor: Actor) {
    close_all(controller, [actor]);
}

/// Drain `actors` together, as a shard does: jobs that wait for the lane
/// they share are polled when woken.
pub(super) fn close_all(controller: &mut Controller, actors: impl IntoIterator<Item = Actor>) {
    let mut closing: Vec<_> = (actors.into_iter())
        .map(|actor| Some(Box::pin(actor.shutdown())))
        .collect();
    for _ in 0..10000 {
        for slot in &mut closing {
            if let Some(drain) = slot
                && let Poll::Ready(result) = poll(drain.as_mut())
            {
                result.unwrap();
                *slot = None;
            }
        }
        if closing.iter().all(Option::is_none) {
            return;
        }
        settle(controller, &[]);
    }
    panic!("the actors did not drain");
}
