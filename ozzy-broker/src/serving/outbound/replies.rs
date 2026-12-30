//! Replies of one class on their way to the dispatcher, by destination.

use super::{failure, most, waiting::Room};
use crate::StartupError;
use omq_tokio::{Message, TrySendError};
use ozzy_proto::NodeId;
use ozzy_runtime::{
    dispatch::Class,
    frontend::{Pending, Port, PortError, ReplyError, ReplyResult},
    profiling,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    pin::Pin,
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

/// First and longest wait before a destination without room is tried again. The
/// wait doubles, so one that takes nothing for long costs the dispatcher little.
const RETRY: [Duration; 2] = [Duration::from_millis(10), Duration::from_millis(160)];

struct Reply {
    message: Message,
    bytes: usize,
    /// Send order. The dispatcher refuses a later sequence of a destination
    /// while an earlier refused one awaits re-admission.
    sequence: u64,
    queued: Option<Instant>,
}

/// A reply the port took, until the dispatcher says whether it had room.
struct Handed {
    peer: NodeId,
    bytes: usize,
    sequence: u64,
    queued: Option<Instant>,
    /// Its destination hands over no other reply until this one's result.
    trial: bool,
    result: Pending<ReplyResult>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Listed {
    /// Nothing to hand over, or a trial is on its way.
    #[default]
    No,
    Due,
    /// Until its next try.
    Refused,
}

#[derive(Default)]
struct Destination {
    unsent: VecDeque<Reply>,
    /// All its replies, including those handed over.
    count: usize,
    bytes: usize,
    listed: Listed,
    /// Its last wait for room, until the dispatcher takes a reply again.
    waited: Option<Duration>,
}

/// Each destination has its own few places. One that takes nothing is set
/// aside, so it costs the others no turns.
pub(super) struct Replies {
    class: Class,
    /// Most destinations.
    peers: usize,
    /// Most bytes of one destination.
    bytes: usize,
    destinations: BTreeMap<NodeId, Destination>,
    sequence: u64,
    /// Destinations with replies to hand over, the longest waiting first. One
    /// that is no longer `Listed::Due` is skipped.
    due: VecDeque<NodeId>,
    /// When to try the destinations without room again. Nothing else announces
    /// their room.
    refused: BTreeSet<(Duration, NodeId)>,
    /// In the order of their results. The port's capacity bounds them.
    handed: VecDeque<Handed>,
    /// The port refused a reply in the last poll. All destinations share its
    /// room, so that poll offered no other one.
    pub(super) port_refused: bool,
}

/// What a reply is charged to its destination.
pub(super) fn charge(message: &Message) -> usize {
    message.max_message_size_len().saturating_add(2048)
}

impl Replies {
    pub(super) const fn new(class: Class, peers: usize, bytes: usize) -> Self {
        Self {
            class,
            peers,
            bytes,
            destinations: BTreeMap::new(),
            sequence: 0,
            due: VecDeque::new(),
            refused: BTreeSet::new(),
            handed: VecDeque::new(),
            port_refused: false,
        }
    }

    /// What `peer` has room for.
    pub(super) fn room(&self, peer: NodeId) -> Room {
        let (count, bytes) = match self.destinations.get(&peer) {
            Some(destination) => (destination.count, destination.bytes),
            None if self.destinations.len() >= self.peers => (usize::MAX, 0),
            None => (0, 0),
        };
        Room {
            messages: most(self.class).saturating_sub(count),
            bytes: self.bytes.saturating_sub(bytes),
        }
    }

    pub(super) fn queue(&mut self, peer: NodeId, message: Message) -> Result<(), TrySendError> {
        let bytes = charge(&message);
        let room = self.room(peer);
        let (true, Some(sequence)) = (
            room.messages > 0 && bytes <= room.bytes,
            self.sequence.checked_add(1),
        ) else {
            return Err(TrySendError::Full(message));
        };
        self.sequence = sequence;
        let destination = self.destinations.entry(peer).or_default();
        destination.count += 1;
        destination.bytes += bytes;
        destination.unsent.push_back(Reply {
            message,
            bytes,
            sequence,
            queued: profiling::start(),
        });
        // One that waits for room or for its trial hands over nothing yet.
        if destination.listed == Listed::No && destination.waited.is_none() {
            destination.listed = Listed::Due;
            self.due.push_back(peer);
        }
        Ok(())
    }

    /// The earliest try of a destination without room.
    pub(super) fn next_retry(&self) -> Option<Duration> {
        self.refused.first().map(|&(at, _)| at)
    }

    /// Whether a destination hands over more only after a result. The port
    /// must then announce it.
    pub(super) fn trying(&self) -> bool {
        self.handed.iter().any(|handed| handed.trial)
    }

    /// Collect the results of the replies on their way, then hand over the
    /// others until the port has no more room.
    pub(super) fn poll(
        &mut self,
        port: &mut Port,
        now: Duration,
        waker: &Waker,
    ) -> Result<(), StartupError> {
        self.settle(now, waker)?;
        while let Some(&(at, peer)) = self.refused.first()
            && at <= now
        {
            self.refused.pop_first();
            if let Some(destination) = self.destinations.get_mut(&peer) {
                destination.listed = Listed::Due;
                self.due.push_back(peer);
            }
        }
        let idle = self.handed.is_empty();
        self.port_refused = false;
        while !self.port_refused
            && let Some(&peer) = self.due.front()
        {
            self.offer(peer, port)?;
        }
        // Asking for the oldest result has it wake the shard.
        if idle {
            self.settle(now, waker)?;
        }
        Ok(())
    }

    /// Hand over what `peer` may have on its way. It stays the first one due if
    /// the port refuses.
    fn offer(&mut self, peer: NodeId, port: &mut Port) -> Result<(), StartupError> {
        if let Some(destination) = self.destinations.get_mut(&peer)
            && destination.listed == Listed::Due
        {
            let trial = destination.waited.is_some();
            while let Some(reply) = destination.unsent.pop_front() {
                let Reply {
                    message,
                    bytes,
                    sequence,
                    queued,
                } = reply;
                match port.try_reply(self.class, message, bytes, sequence) {
                    Ok(result) => self.handed.push_back(Handed {
                        peer,
                        bytes,
                        sequence,
                        queued,
                        trial,
                        result,
                    }),
                    Err((PortError::Admission(_), message)) => {
                        profiling::event(profiling::Event::ShardPortRefusal);
                        destination.unsent.push_front(Reply {
                            message,
                            bytes,
                            sequence,
                            queued,
                        });
                        // Returning port capacity wakes the shard.
                        self.port_refused = true;
                        return Ok(());
                    }
                    Err((error, _)) => return Err(failure(error)),
                }
                if trial {
                    break;
                }
            }
            destination.listed = Listed::No;
        }
        self.due.pop_front();
        Ok(())
    }

    /// Collect results, the oldest reply first.
    fn settle(&mut self, now: Duration, waker: &Waker) -> Result<(), StartupError> {
        let mut cx = Context::from_waker(waker);
        while let Some(handed) = self.handed.front_mut()
            && let Poll::Ready(result) = Pin::new(&mut handed.result).poll(&mut cx)
        {
            let Some(handed) = self.handed.pop_front() else {
                break;
            };
            match result.map_err(failure)? {
                Ok(()) | Err((ReplyError::Peer | ReplyError::Session, _)) => self.release(&handed),
                Err((ReplyError::Full, message)) => self.take_back(&handed, message, now),
                Err((error, _)) => return Err(failure(error)),
            }
        }
        Ok(())
    }

    /// Free the place of a reply that is delivered or has no receiver.
    fn release(&mut self, handed: &Handed) {
        profiling::finish(profiling::Stage::ShardReplyQueue, handed.queued);
        let Some(destination) = self.destinations.get_mut(&handed.peer) else {
            return;
        };
        destination.count -= 1;
        destination.bytes -= handed.bytes;
        destination.waited = None;
        if destination.count == 0 {
            self.destinations.remove(&handed.peer);
        } else if destination.listed == Listed::No && !destination.unsent.is_empty() {
            destination.listed = Listed::Due;
            self.due.push_back(handed.peer);
        }
    }

    /// Keep a reply the dispatcher had no room for, in send order, and set its
    /// destination aside.
    fn take_back(&mut self, handed: &Handed, message: Message, now: Duration) {
        profiling::event(profiling::Event::ShardReplyRefusal);
        let Some(destination) = self.destinations.get_mut(&handed.peer) else {
            return;
        };
        let earlier = |other: &Reply| other.sequence < handed.sequence;
        let at = destination.unsent.partition_point(earlier);
        destination.unsent.insert(
            at,
            Reply {
                message,
                bytes: handed.bytes,
                sequence: handed.sequence,
                queued: handed.queued,
            },
        );
        if destination.listed != Listed::Refused {
            destination.listed = Listed::Refused;
            let wait = (destination.waited).map_or(RETRY[0], |last| (last * 2).min(RETRY[1]));
            destination.waited = Some(wait);
            self.refused.insert((now.saturating_add(wait), handed.peer));
        }
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.destinations.is_empty()
    }

    #[cfg(test)]
    pub(super) fn unsent(&self) -> usize {
        (self.destinations.values())
            .map(|destination| destination.unsent.len())
            .sum()
    }

    #[cfg(test)]
    pub(super) fn count(&self, peer: NodeId) -> usize {
        (self.destinations.get(&peer)).map_or(0, |destination| destination.count)
    }
}
