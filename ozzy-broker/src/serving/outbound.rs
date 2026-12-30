//! What a shard sends: bounded queues to the dispatchers, and retries of what
//! they had no room for.

mod publications;
mod replies;
mod waiting;

use super::{Bindings, config::Config, failure};
use crate::StartupError;
use futures::task::AtomicWaker;
use omq_tokio::{Message, TrySendError};
use ozzy_proto::{EnvelopeLimits, NodeId, Opcode};
use ozzy_runtime::{dispatch::Class, frontend::Port};
use publications::Publications;
use replies::{Replies, charge};
use std::{
    cell::Cell,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    time::Duration,
};
use waiting::{Queue, Room, Waiting};

/// The waker outbound requests register with the port. A poll visits its
/// requests right after the port collects their results, so the wakes of
/// that collection on this thread would only cost the shard another turn.
/// Every other wake reaches the shard.
#[derive(Debug, Default)]
struct Results {
    shard: AtomicWaker,
}

std::thread_local! {
    /// The outbound whose port collects results on this thread right now.
    static COLLECTING: Cell<*const Results> = const { Cell::new(std::ptr::null()) };
}

impl Wake for Results {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if COLLECTING.get() != Arc::as_ptr(self) {
            self.shard.wake();
        }
    }
}

/// The port collects results that the same poll visits next.
struct Collecting(());

impl Collecting {
    fn enter(results: &Arc<Results>) -> Self {
        COLLECTING.set(Arc::as_ptr(results));
        Self(())
    }
}

impl Drop for Collecting {
    fn drop(&mut self) {
        COLLECTING.set(std::ptr::null());
    }
}

/// What one dispatcher gets from the shard.
struct Outbound {
    control: Replies,
    data: Replies,
    publications: Publications,
    /// Partitions whose send was refused as full.
    waiting: Waiting,
    /// The port refused a publication in the last poll.
    publication_refused: bool,
    results: Arc<Results>,
    /// `results` as a waker, for polling requests.
    waker: Waker,
}

/// Most replies of one destination class on their way from one shard.
pub(super) const fn most(class: Class) -> usize {
    match class {
        Class::Data => 4,
        Class::Control => 8,
    }
}

impl Outbound {
    /// The earliest retry of a refused reply, or the end of a publication's
    /// wait. Nothing else announces them.
    fn next_retry(&self, now: Duration) -> Option<Duration> {
        [&self.control, &self.data]
            .into_iter()
            .filter_map(Replies::next_retry)
            .chain(self.publications.wait_ends())
            .filter(|retry| *retry > now)
            .min()
    }

    fn new(peers: usize, message_bytes: usize) -> Self {
        let results = Arc::new(Results::default());
        Self {
            control: Replies::new(Class::Control, peers, 1024 * 1024),
            data: Replies::new(Class::Data, peers, message_bytes.saturating_mul(4)),
            publications: Publications::default(),
            waiting: Waiting::default(),
            publication_refused: false,
            waker: Waker::from(results.clone()),
            results,
        }
    }

    /// Whether returning port capacity should wake the shard.
    fn port_refused(&self) -> bool {
        self.publication_refused || self.control.port_refused || self.data.port_refused
    }

    /// Take a message on its way. A refused one wakes `cx` once there is room.
    fn send(&mut self, cx: &Context<'_>, to: To, message: Message) -> Result<(), TrySendError> {
        let (peer, class) = match to {
            To::Followers | To::Readers => {
                let sent = self.publications.send(message);
                if sent.is_err() {
                    self.waiting.add(Queue::Publications, cx.waker(), 0);
                }
                return sent;
            }
            To::Peer(peer, class) => (peer, class),
        };
        let replies = match class {
            Class::Data => &mut self.data,
            Class::Control => &mut self.control,
        };
        replies.queue(peer, message).inspect_err(|error| {
            if let TrySendError::Full(message) = error {
                let queue = Queue::Replies(peer, class);
                self.waiting.add(queue, cx.waker(), charge(message));
            }
        })
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        port: &mut Port,
        now: Duration,
    ) -> Result<(), StartupError> {
        self.results.shard.register(cx.waker());
        // This poll uses the results the port collects here.
        let collecting = Collecting::enter(&self.results);
        // A turn polls twice, so the second one asks for the result of a reply
        // that the first handed over as a trial.
        let wanted = !self.waiting.is_empty() || self.control.trying();
        port.poll_progress(cx, wanted).map_err(failure)?;
        drop(collecting);
        // OMQ writes a publication to each subscriber, which a confirmation
        // need not wait for. Replayed records come last: a subscriber that
        // gets them live too can drop them.
        self.control.poll(port, now, &self.waker)?;
        self.publication_refused = self.publications.poll(port, now)?;
        self.data.poll(port, now, &self.waker)?;
        self.wake_waiting();
        Ok(())
    }

    /// Wake as many of the refused partitions as there is room for now.
    fn wake_waiting(&mut self) {
        self.waiting.wake(|queue| match queue {
            Queue::Publications => Room {
                messages: self.publications.room(),
                bytes: 0,
            },
            Queue::Replies(peer, Class::Data) => self.data.room(peer),
            Queue::Replies(peer, Class::Control) => self.control.room(peer),
        });
    }
}

/// Whom a message is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum To {
    /// Every broker that follows the partition.
    Followers,
    /// Every client that reads it.
    Readers,
    Peer(NodeId, Class),
}

impl To {
    fn of(message: &Message, envelope: EnvelopeLimits) -> Option<Self> {
        let to = message.part_slice(0)?;
        // The topic of a partition's readers.
        if to.len() == 32 {
            return Some(Self::Readers);
        }
        let frames: [&[u8]; 3] =
            std::array::from_fn(|index| message.part_slice(index + 1).unwrap_or_default());
        let packet = ozzy_proto::decode_packet(&frames, envelope);
        let class = match packet.map(|packet| packet.envelope.opcode) {
            Ok(Opcode::PreparePub) => return Some(Self::Followers),
            Ok(Opcode::PrepareFlow | Opcode::Ops | Opcode::SnapshotChunk | Opcode::Records) => {
                Class::Data
            }
            _ => Class::Control,
        };
        Some(Self::Peer(NodeId::from_bytes(to.try_into().ok()?), class))
    }
}

/// What a shard sends, by the dispatcher whose sockets it leaves on.
pub(super) struct Outbounds {
    envelope: EnvelopeLimits,
    clients: Outbound,
    /// The other brokers, if there are any.
    others: Vec<NodeId>,
    brokers: Outbound,
}

impl Outbounds {
    pub(super) fn new(config: &Config) -> Self {
        let others: Vec<_> = config.remote.peers.keys().copied().collect();
        let outbound = |peers| Outbound::new(peers, config.transport.message_bytes);
        Self {
            envelope: config.envelope,
            clients: outbound(config.clients.maximum),
            brokers: outbound(others.len()),
            others,
        }
    }

    /// Take a message on its way. A refused one wakes `cx` once there is room.
    pub(super) fn send(&mut self, cx: &Context<'_>, message: Message) -> Result<(), TrySendError> {
        let to = To::of(&message, self.envelope).ok_or_else(|| {
            TrySendError::Error(omq_tokio::Error::Config(
                "invalid shard reply routing".into(),
            ))
        })?;
        let between_brokers = match to {
            To::Followers => true,
            To::Readers => false,
            To::Peer(peer, _) => self.others.contains(&peer),
        };
        let outbound = if between_brokers {
            &mut self.brokers
        } else {
            &mut self.clients
        };
        outbound.send(cx, to, message)
    }

    /// Hand over what the dispatchers have room for. Writes wait for the other
    /// brokers, so those come first.
    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        bindings: &mut Bindings,
        now: Duration,
    ) -> Result<(), StartupError> {
        if let Some(brokers) = &mut bindings.brokers {
            self.brokers.poll(cx, &mut brokers.port, now)?;
        }
        self.clients.poll(cx, &mut bindings.clients.port, now)
    }

    /// The earliest time to offer something again that nothing announces.
    pub(super) fn next_retry(&self, now: Duration) -> Option<Duration> {
        let retries = [&self.brokers, &self.clients];
        let retries = retries.into_iter();
        retries.filter_map(|side| side.next_retry(now)).min()
    }

    /// Ready once a dispatcher that had no room may have some, which `clients`
    /// and `brokers` wait for.
    pub(super) fn poll_room(
        &self,
        cx: &mut Context<'_>,
        (clients, brokers): (Pin<&mut impl Future>, Pin<&mut impl Future>),
    ) -> Poll<()> {
        if self.clients.port_refused() && clients.poll(cx).is_ready()
            || self.brokers.port_refused() && brokers.poll(cx).is_ready()
        {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

#[cfg(test)]
mod tests;
