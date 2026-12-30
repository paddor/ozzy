//! Bounded observation and retry of shard-to-dispatcher replies.

mod publications;
mod waiting;

use super::failure;
use crate::StartupError;
use futures::task::AtomicWaker;
use omq_tokio::{Message, TrySendError};
use ozzy_proto::{EnvelopeLimits, NodeId, Opcode};
use ozzy_runtime::{
    dispatch::Class,
    frontend::{Pending, Port, ReplyError, ReplyResult},
};
use publications::{Audience, Publications};
use std::{
    cell::Cell,
    collections::{BTreeMap, VecDeque, btree_map},
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};
use waiting::{Queue, Room, Waiting};

/// Oldest entries one poll visits.
const VISITS: usize = 64;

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

enum State {
    Ready(Message),
    Pending(Pending<ReplyResult>),
}

struct Entry {
    peer: NodeId,
    class: Class,
    bytes: usize,
    state: State,
    retry: Duration,
    queued: Option<Instant>,
    /// Send order across this shard's replies. One destination class receives
    /// its replies in this order; the dispatcher refuses a later sequence
    /// while an earlier refused one awaits re-admission.
    sequence: u64,
}

pub(super) struct Outbound {
    slots: Vec<Option<Entry>>,
    /// Free data and control slots. Data slots come first in `slots`.
    free: [Vec<usize>; 2],
    usage: BTreeMap<(NodeId, Class), (usize, usize)>,
    limits: [usize; 2],
    sequence: u64,
    /// Occupied slots in send order, oldest first. A turn visits only these.
    order: VecDeque<(u64, usize)>,
    /// Destination classes whose oldest unsent reply stayed unsent this turn.
    held: Vec<(NodeId, Class)>,
    publications: Publications,
    envelope: EnvelopeLimits,
    /// Partitions whose send was refused as full.
    waiting: Waiting,
    /// The port refused a publication in the last poll.
    publication_refused: bool,
    /// The port refused a data or control reply in the last poll. All
    /// destinations share its room, so that poll offered no other one.
    reply_refused: [bool; 2],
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

/// What a reply is charged to its destination class.
fn charge(message: &Message) -> usize {
    message.max_message_size_len().saturating_add(2048)
}

impl Outbound {
    /// The earliest retry of a refused reply, or the end of a publication's
    /// wait. Nothing else announces them.
    pub(super) fn next_retry(&self, now: Duration) -> Option<Duration> {
        self.order
            .iter()
            .filter_map(|&(_, index)| self.slots[index].as_ref())
            .filter(|entry| matches!(entry.state, State::Ready(_)))
            .map(|entry| entry.retry)
            .chain(self.publications.wait_ends())
            .filter(|retry| *retry > now)
            .min()
    }

    pub(super) fn new(peers: usize, message_bytes: usize, envelope: EnvelopeLimits) -> Self {
        let slots = peers.saturating_mul(12);
        let results = Arc::new(Results::default());
        let data = slots / 3;
        Self {
            slots: (0..slots).map(|_| None).collect(),
            // Popped from the back, so the lowest index is reused first.
            free: [(0..data).rev().collect(), (data..slots).rev().collect()],
            usage: BTreeMap::new(),
            limits: [message_bytes.saturating_mul(4), 1024 * 1024],
            sequence: 0,
            order: VecDeque::with_capacity(slots),
            held: Vec::with_capacity(8),
            publications: Publications::default(),
            envelope,
            waiting: Waiting::default(),
            publication_refused: false,
            reply_refused: [false; 2],
            waker: Waker::from(results.clone()),
            results,
        }
    }

    /// Whether returning port capacity should wake the shard.
    pub(super) fn port_refused(&self) -> bool {
        self.publication_refused || self.reply_refused != [false; 2]
    }

    /// Take a message on its way. A refused one wakes `cx` once there is room.
    pub(super) fn send(&mut self, cx: &Context<'_>, message: Message) -> Result<(), TrySendError> {
        let frames: [&[u8]; 3] =
            std::array::from_fn(|index| message.part_slice(index + 1).unwrap_or_default());
        let opcode = ozzy_proto::decode_packet(&frames, self.envelope)
            .ok()
            .map(|packet| packet.envelope.opcode);
        if opcode == Some(Opcode::PreparePub)
            || message
                .part_slice(0)
                .is_some_and(|prefix| prefix.len() == 32)
        {
            let audience = if opcode == Some(Opcode::PreparePub) {
                Audience::Followers
            } else {
                Audience::Readers
            };
            let sent = self.publications.send(audience, message);
            if sent.is_err() {
                let queue = Queue::Publications(audience);
                self.waiting.add(queue, cx.waker(), 0);
            }
            return sent;
        }
        let Some(peer) = message
            .part_slice(0)
            .and_then(|bytes| bytes.try_into().ok())
            .map(NodeId::from_bytes)
        else {
            return Err(TrySendError::Error(omq_tokio::Error::Config(
                "invalid shard reply routing".into(),
            )));
        };
        let class = match opcode {
            Some(Opcode::PrepareFlow | Opcode::Ops | Opcode::SnapshotChunk | Opcode::Records) => {
                Class::Data
            }
            _ => Class::Control,
        };
        self.queue(peer, class, message).inspect_err(|error| {
            if let TrySendError::Full(message) = error {
                let queue = Queue::Replies(peer, class);
                self.waiting.add(queue, cx.waker(), charge(message));
            }
        })
    }

    /// Charge one reply to its destination class and take a free slot, or
    /// refuse it while that class is at its count or byte limit.
    fn queue(&mut self, peer: NodeId, class: Class, message: Message) -> Result<(), TrySendError> {
        let index = usize::from(class != Class::Data);
        let bytes = charge(&message);
        let (count, charged) = self.usage.get(&(peer, class)).copied().unwrap_or_default();
        let charged = charged
            .checked_add(bytes)
            .filter(|&total| count < most(class) && total <= self.limits[index]);
        let (Some(charged), Some(sequence)) = (charged, self.sequence.checked_add(1)) else {
            return Err(TrySendError::Full(message));
        };
        let Some(slot) = self.free[index].pop() else {
            return Err(TrySendError::Full(message));
        };
        // The count limit above keeps this far from overflow.
        self.usage
            .insert((peer, class), (count.saturating_add(1), charged));
        self.sequence = sequence;
        self.order.push_back((self.sequence, slot));
        self.slots[slot] = Some(Entry {
            peer,
            class,
            bytes,
            state: State::Ready(message),
            retry: Duration::ZERO,
            queued: ozzy_runtime::profiling::start(),
            sequence: self.sequence,
        });
        Ok(())
    }

    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        port: &mut Port,
        now: Duration,
    ) -> Result<(), StartupError> {
        self.results.shard.register(cx.waker());
        // This poll visits every request whose result the port collects
        // here, unless more entries wait than one poll visits.
        let collecting = (self.order.len() <= VISITS).then(|| Collecting::enter(&self.results));
        port.poll_progress(cx, !self.waiting.is_empty())
            .map_err(failure)?;
        drop(collecting);
        self.reply_refused = [false; 2];
        self.held.clear();
        // Writes wait for followers. OMQ writes a publication to each reader,
        // which a confirmation need not wait for. Replayed records come last:
        // a reader that gets them live too can drop them.
        let followers = self.publications.poll(Audience::Followers, port, now)?;
        self.offer_replies(Class::Control, port, now)?;
        let readers = self.publications.poll(Audience::Readers, port, now)?;
        self.offer_replies(Class::Data, port, now)?;
        self.publication_refused = followers || readers;
        self.wake_waiting();
        Ok(())
    }

    /// Hand over the oldest due replies of `class` and collect the results of
    /// those on their way.
    fn offer_replies(
        &mut self,
        class: Class,
        port: &mut Port,
        now: Duration,
    ) -> Result<(), StartupError> {
        // Visit the oldest entries first, at most 64 per turn. One destination
        // class is handed over in send order: once its oldest unsent reply
        // stays unsent, its later replies wait for a following turn.
        let mut released = false;
        for position in 0..self.order.len().min(VISITS) {
            let index = self.order[position].1;
            let Some(entry) = self.slots[index].take_if(|entry| entry.class == class) else {
                continue;
            };
            // A reply handed over now is polled at once, which registers
            // the results waker for its result.
            let mut entry = self.offer(entry, port, now)?;
            if let State::Pending(pending) = &mut entry.state {
                let polled = Pin::new(pending).poll(&mut Context::from_waker(&self.waker));
                match polled {
                    Poll::Pending => {}
                    Poll::Ready(Ok(Ok(()) | Err((ReplyError::Peer | ReplyError::Session, _)))) => {
                        self.release(index, &entry);
                        released = true;
                        continue;
                    }
                    Poll::Ready(Ok(Err((ReplyError::Full, message)))) => {
                        ozzy_runtime::profiling::event(
                            ozzy_runtime::profiling::Event::ShardReplyRefusal,
                        );
                        entry.state = State::Ready(message);
                        entry.retry = now.saturating_add(Duration::from_millis(10));
                    }
                    Poll::Ready(Ok(Err((error, _)))) => return Err(failure(error)),
                    Poll::Ready(Err(error)) => return Err(failure(error)),
                }
            }
            let destination = (entry.peer, entry.class);
            if matches!(entry.state, State::Ready(_)) && !self.held.contains(&destination) {
                self.held.push(destination);
            }
            self.slots[index] = Some(entry);
        }
        if released {
            let slots = &self.slots;
            self.order.retain(|&(_, index)| slots[index].is_some());
        }
        Ok(())
    }

    /// Wake as many of the refused partitions as there is room for now.
    fn wake_waiting(&mut self) {
        self.waiting.wake(|queue| match queue {
            Queue::Publications(audience) => Room {
                messages: self.publications.room(audience),
                bytes: 0,
            },
            Queue::Replies(peer, class) => {
                let index = usize::from(class != Class::Data);
                let (count, bytes) = self.usage.get(&(peer, class)).copied().unwrap_or_default();
                Room {
                    messages: (most(class).saturating_sub(count)).min(self.free[index].len()),
                    bytes: self.limits[index].saturating_sub(bytes),
                }
            }
        });
    }

    /// Free a delivered reply's slot and its destination class charge.
    fn release(&mut self, index: usize, entry: &Entry) {
        ozzy_runtime::profiling::finish(
            ozzy_runtime::profiling::Stage::ShardReplyQueue,
            entry.queued,
        );
        if let btree_map::Entry::Occupied(mut usage) = self.usage.entry((entry.peer, entry.class)) {
            let (count, bytes) = usage.get_mut();
            *count = count.saturating_sub(1);
            *bytes = bytes.saturating_sub(entry.bytes);
            if *count == 0 {
                usage.remove();
            }
        }
        self.free[usize::from(entry.class != Class::Data)].push(index);
    }

    /// Offer a due reply to the dispatcher port unless an older reply of its
    /// destination class is still unsent. A reply left unsent holds back the
    /// rest of its class this turn.
    fn offer(
        &mut self,
        mut entry: Entry,
        port: &mut Port,
        now: Duration,
    ) -> Result<Entry, StartupError> {
        let destination = (entry.peer, entry.class);
        let class = usize::from(entry.class != Class::Data);
        if now >= entry.retry
            && !self.reply_refused[class]
            && !self.held.contains(&destination)
            && let State::Ready(message) = entry.state
        {
            entry.state = match port.try_reply(entry.class, message, entry.bytes, entry.sequence) {
                Ok(pending) => State::Pending(pending),
                Err((ozzy_runtime::frontend::PortError::Admission(_), message)) => {
                    ozzy_runtime::profiling::event(
                        ozzy_runtime::profiling::Event::ShardPortRefusal,
                    );
                    // Returning port capacity wakes the shard.
                    self.reply_refused[class] = true;
                    State::Ready(message)
                }
                Err((error, _)) => return Err(failure(error)),
            };
        }
        Ok(entry)
    }
}

#[cfg(test)]
mod tests;
