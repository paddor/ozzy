//! Separate bounded queues for reliable replay and disposable live data.
//!
//! Local raw-ring exception: every followed partition has both queues, and a
//! socket pair for each would take hundreds of KiB per partition. The SDK
//! thread is the only sender and the reader's cursor the only receiver.

use super::{Admission, frame_slots};
use crate::transport::Frames;
use crate::{memory::hold, signal::StateSignal, wanted::Wanted};
use arc_swap::ArcSwapOption;
use bytes::Bytes;
use omq_tokio::Message;
use ozzy_proto::{EnvelopeLimits, LinkSessionId, NodeId, RequestId, SubscriptionId, reader};
use std::sync::{
    Arc, OnceLock, Weak,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use yring::{Consumer, Producer};

/// What an inbox and its frames keep: the reader slot, and who hears of a
/// released frame.
#[derive(Debug)]
struct Lease {
    _permit: OwnedSemaphorePermit,
    freed: Arc<Freed>,
    reader: Bell,
}

/// What one queued message holds until the last alias of its frames drops:
/// one of the inbox's frame permits, and the inbox's own lease.
#[derive(Debug)]
struct MessageLease {
    permit: Option<OwnedSemaphorePermit>,
    subscription: Arc<Lease>,
}

impl Drop for MessageLease {
    fn drop(&mut self) {
        drop(self.permit.take());
        self.subscription.freed.notify();
        self.subscription.reader.freed();
    }
}

/// How an inbox reaches its cursor.
#[derive(Debug)]
struct Bell {
    /// Grows with every input, rejection, loss, and the installation, so the
    /// reader skips the cursors of its other partitions.
    generation: AtomicU64,
    /// The reader's own signal: any of its inboxes changed. Other readers do
    /// not wake for it.
    input: Arc<StateSignal>,
    /// The cursor has no frame permit to subscribe with. The next released
    /// frame rings.
    wanted: Wanted,
}

impl Bell {
    /// The cursor has something new to look at. The reader reads the
    /// generation before it looks, so it cannot miss what came with it.
    fn ring(&self) {
        self.generation.fetch_add(1, Ordering::Release);
        self.input.notify_changed();
    }

    fn freed(&self) {
        if self.wanted.take() {
            self.ring();
        }
    }
}

/// Inbox capacity coming free for the driver: a dequeued slot or a released
/// frame. It needs to hear of it only with a source paused on a full inbox.
/// It raises `wanted`, then checks the capacity again; the next release ends
/// the wait and rings `changed`. No reader waits here: a client can have
/// hundreds, and each would wake for every other's.
#[derive(Debug, Default)]
pub(in crate::replicated::broker_links) struct Freed {
    wanted: Wanted,
    pub(in crate::replicated::broker_links) changed: Arc<StateSignal>,
}

impl Freed {
    /// Wait for capacity: the next release rings `changed`.
    pub(in crate::replicated::broker_links) fn want(&self) {
        self.wanted.want();
    }

    fn notify(&self) {
        if self.wanted.take() {
            self.changed.notify_changed();
        }
    }
}

/// A sent SUBSCRIBE: its broker, link session, and request ID. Records and
/// replies of the selection must come back on the same.
#[derive(Clone, Copy, Debug)]
pub(in crate::replicated::broker_links) struct Sent {
    pub(in crate::replicated::broker_links) broker: NodeId,
    pub(in crate::replicated::broker_links) session: LinkSessionId,
    pub(in crate::replicated::broker_links) request: RequestId,
}

#[derive(Debug)]
struct Selection {
    sent: Sent,
    subscribed: reader::Subscribed,
}

/// A broker refusal of a subscription, tagged with the generation it ended.
#[derive(Debug)]
struct Rejection {
    subscription: reader::Subscription,
    message: Message,
}

/// What the SDK driver and one partition subscription's cursor share. The
/// driver alone selects and rejects. A selection changes only when it sends a
/// SUBSCRIBE or UNSUBSCRIBE.
#[derive(Debug)]
pub(in crate::replicated) struct Inbox {
    pub(in crate::replicated) id: SubscriptionId,
    selected: ArcSwapOption<Selection>,
    rejection: ArcSwapOption<Rejection>,
    /// The driver installed the inbox, so records of a SUBSCRIBE find it.
    installed: OnceLock<()>,
    /// A publication found no room, or was too large, since the cursor last
    /// asked.
    lost: AtomicBool,
    /// Driver: publications came in that the cursor has not heard of.
    published: AtomicBool,
    lease: Arc<Lease>,
    /// Bounds the messages whose bytes are alive: those queued, and those the
    /// application still holds records of.
    frames: Arc<Semaphore>,
    limits: EnvelopeLimits,
    /// The SUB drivers' signal. It rings when the cursor drops, so that they
    /// leave a topic nobody else follows.
    interests: Arc<StateSignal>,
}

/// The reader's side of an [`Inbox`]: its cursor alone pops and clears. It
/// drops input of any generation other than the one it selected or is
/// opening.
#[derive(Debug)]
pub(in crate::replicated) struct Input {
    pub(in crate::replicated) inbox: Arc<Inbox>,
    replay: Consumer<Message>,
    live: Consumer<Message>,
}

/// The driver's end of one of an inbox's queues. Only the SDK thread has it.
#[derive(Debug)]
pub(super) struct Lane {
    inbox: Weak<Inbox>,
    queue: Producer<Message>,
    capacity: usize,
}

impl Lane {
    /// The inbox, while its cursor lives.
    pub(super) fn inbox(&self) -> Option<Arc<Inbox>> {
        self.inbox.upgrade()
    }

    pub(super) fn is_open(&self) -> bool {
        self.inbox.strong_count() != 0
    }

    /// Whether the cursor has received everything pushed.
    pub(super) fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Queue a copy of `message` and tell the cursor. `false` without room
    /// for it.
    pub(super) fn push(&mut self, message: &Message) -> bool {
        let Some(inbox) = self.inbox() else {
            return false;
        };
        let placed = self.place(&inbox, message);
        if placed {
            inbox.changed();
        }
        placed
    }

    /// Queue a copy of a publication. Without room it drops, as does one that
    /// this client cannot take, `None`, and the cursor repairs. The inbox if its
    /// cursor still has to hear of this from [`Inbox::announce`].
    pub(super) fn publish(&mut self, message: Option<&Message>) -> Option<Arc<Inbox>> {
        let inbox = self.inbox()?;
        if !message.is_some_and(|message| self.place(&inbox, message)) {
            inbox.lost.store(true, Ordering::Release);
        }
        let first = !inbox.published.swap(true, Ordering::Relaxed);
        first.then_some(inbox)
    }

    fn place(&mut self, inbox: &Inbox, message: &Message) -> bool {
        // The ring rounds its capacity up to a power of two.
        if self.queue.len() >= self.capacity {
            return false;
        }
        // The cursor returns the place when it receives. Frame aliases
        // independently retain the bounded backing-memory admission.
        let Some(message) = inbox.compact(message) else {
            return false;
        };
        self.queue.push_and_flush(message).is_ok()
    }
}

/// The driver's ends of a new inbox.
#[derive(Debug)]
pub(super) struct Lanes {
    pub(super) replay: Lane,
    pub(super) live: Lane,
}

impl Input {
    /// The cursor's side of a new inbox, and the driver's.
    pub(super) fn new(
        id: SubscriptionId,
        permit: OwnedSemaphorePermit,
        admission: &Admission,
        input: Arc<StateSignal>,
    ) -> (Self, Lanes) {
        let capacity = admission.queue;
        let inbox = Arc::new(Inbox {
            id,
            selected: ArcSwapOption::empty(),
            rejection: ArcSwapOption::empty(),
            installed: OnceLock::new(),
            lost: AtomicBool::new(false),
            published: AtomicBool::new(false),
            lease: Arc::new(Lease {
                _permit: permit,
                freed: admission.freed.clone(),
                reader: Bell {
                    generation: AtomicU64::new(0),
                    input,
                    wanted: Wanted::default(),
                },
            }),
            frames: Arc::new(Semaphore::new(frame_slots(admission.queue))),
            limits: admission.limits,
            interests: admission.interests.clone(),
        });
        let lane = || {
            let (queue, receive) = yring::spsc(capacity);
            let inbox = Arc::downgrade(&inbox);
            let lane = Lane {
                inbox,
                queue,
                capacity,
            };
            (lane, receive)
        };
        let ((replay, replayed), (live, published)) = (lane(), lane());
        let input = Self {
            inbox,
            replay: replayed,
            live: published,
        };
        (input, Lanes { replay, live })
    }

    pub(in crate::replicated) fn can_subscribe(&self) -> bool {
        // The cursor drops queued replay of old generations while it opens
        // a replacement. Late old frames must not keep it from opening.
        self.inbox.installed.get().is_some()
            && (self.inbox.frames.available_permits() > 0 || !self.replay.is_empty())
    }

    /// Wait for a frame permit to subscribe with; check again after this.
    pub(in crate::replicated) fn want_capacity(&self) {
        self.inbox.lease.reader.wanted.want();
    }

    /// Whether a publication found no room since the last call. The cursor
    /// asks once it has received all that did.
    pub(in crate::replicated) fn lost_publication(&self) -> bool {
        let lost = &self.inbox.lost;
        lost.load(Ordering::Relaxed) && lost.swap(false, Ordering::AcqRel)
    }

    /// The next publication received.
    pub(in crate::replicated) fn publication(&mut self) -> Option<Message> {
        self.live.prefetch_and_pop()
    }

    /// The next replay frame or rejection of `current`, the generation
    /// selected or being opened. Input of every other generation is stale
    /// and dropped, which frees its queue slot and backing.
    pub(in crate::replicated) fn pop(
        &mut self,
        current: Option<reader::Subscription>,
    ) -> Option<Message> {
        let mut popped = false;
        let mut found = None;
        for _ in 0..self.replay.capacity() {
            let Some(message) = self.replay.prefetch_and_pop() else {
                break;
            };
            popped = true;
            if current.is_some() && self.inbox.subscription(&message) == current {
                found = Some(message);
                break;
            }
        }
        // A swap pays every thread's debts; a load first keeps the common
        // case cheap.
        if found.is_none()
            && self.inbox.rejection.load().is_some()
            && let Some(rejection) = self.inbox.rejection.swap(None)
        {
            popped = true;
            if Some(rejection.subscription) == current {
                found = Some(rejection.message.clone());
            }
        }
        if popped {
            self.inbox.lease.freed.notify();
        }
        found
    }

    /// Drop all queued replay input and any rejection.
    pub(in crate::replicated) fn clear(&mut self) {
        let _ = self.pop(None);
        self.inbox.lease.freed.notify();
    }
}

impl Drop for Input {
    /// Queued messages hold the reader's slot and stay in the rings until
    /// the driver drops its ends.
    fn drop(&mut self) {
        while self.replay.prefetch_and_pop().is_some() {}
        while self.live.prefetch_and_pop().is_some() {}
    }
}

impl Inbox {
    /// Driver: the cursor has something new to look at.
    fn changed(&self) {
        self.lease.reader.ring();
    }

    /// Driver: tell the cursors of `inboxes` about their publications. A
    /// reader of several wakes once and finds them all.
    pub(super) fn announce(inboxes: &mut Vec<Arc<Self>>) {
        for inbox in &*inboxes {
            inbox.published.store(false, Ordering::Relaxed);
            let generation = &inbox.lease.reader.generation;
            generation.fetch_add(1, Ordering::Release);
        }
        for inbox in inboxes.drain(..) {
            inbox.lease.reader.input.notify_changed();
        }
    }

    pub(in crate::replicated) fn generation(&self) -> u64 {
        self.lease.reader.generation.load(Ordering::Acquire)
    }

    /// Driver: its registry has the inbox's lanes.
    pub(super) fn install(&self) {
        self.installed.get_or_init(|| ());
        self.changed();
    }

    /// Driver: a SUBSCRIBE was sent. Queued input of earlier generations
    /// stays for the cursor to drop.
    pub(super) fn select(&self, sent: Sent, subscribed: reader::Subscribed) {
        self.selected
            .store(Some(Arc::new(Selection { sent, subscribed })));
    }

    /// Driver: an UNSUBSCRIBE of `subscription` was sent. `true` when that
    /// generation was selected, so its later frames no longer enter.
    pub(super) fn unselect(&self, subscription: reader::Subscription) -> bool {
        let selected = self
            .selected
            .load()
            .as_ref()
            .is_some_and(|selected| selected.subscribed.subscription == subscription);
        if selected {
            self.selected.store(None);
        }
        selected
    }

    /// Driver: no frame of the selected generation enters any more. The cursor
    /// selects a new one.
    pub(super) fn end_replay(&self) {
        self.selected.store(None);
        self.changed();
    }

    /// Whether a record frame belongs to the selected generation and came from
    /// where that was sent.
    pub(super) fn matches_records(
        &self,
        broker: NodeId,
        session: Option<LinkSessionId>,
        subscription: reader::Subscription,
        source: reader::Source,
    ) -> bool {
        self.selected.load().as_ref().is_some_and(|selected| {
            selected.sent.broker == broker
                && Some(selected.sent.session) == session
                && selected.subscribed.subscription == subscription
                && selected.subscribed.source == source
        })
    }

    /// The same for a reply, which carries the request ID of the SUBSCRIBE and
    /// not the subscription.
    pub(super) fn matches_request(
        &self,
        broker: NodeId,
        session: Option<LinkSessionId>,
        request: Option<RequestId>,
    ) -> bool {
        self.selected.load().as_ref().is_some_and(|selected| {
            selected.sent.broker == broker
                && Some(selected.sent.session) == session
                && Some(selected.sent.request) == request
        })
    }

    /// Whether replay from `broker` is selected.
    pub(super) fn replays(&self, broker: NodeId) -> bool {
        (self.selected.load().as_ref()).is_some_and(|selected| selected.sent.broker == broker)
    }

    /// Whether `subscription` is still the selected generation.
    pub(in crate::replicated) fn selects(&self, subscription: reader::Subscription) -> bool {
        (self.selected.load().as_ref())
            .is_some_and(|selected| selected.subscribed.subscription == subscription)
    }

    /// Driver: the broker refused the selected subscription.
    pub(super) fn reject(&self, message: &Message) {
        let Some(selected) = self.selected.load_full() else {
            return;
        };
        self.rejection.store(Some(Arc::new(Rejection {
            subscription: selected.subscribed.subscription,
            message: Message::multipart(message.slices().map(Bytes::copy_from_slice)),
        })));
        self.changed();
    }

    /// A copy of `message` that holds a frame permit, or `None` without one
    /// free. The copy lets go of the transport's receive buffer.
    fn compact(&self, message: &Message) -> Option<Message> {
        let lease = Arc::new(MessageLease {
            permit: Some(self.frames.clone().try_acquire_owned().ok()?),
            subscription: self.lease.clone(),
        });
        Some(Message::multipart_payloads(message.slices().map(|frame| {
            omq_tokio::message::Payload::from_bytes(hold(
                Bytes::copy_from_slice(frame),
                lease.clone(),
            ))
        })))
    }

    pub(in crate::replicated) fn selected(
        &self,
    ) -> Option<(NodeId, LinkSessionId, reader::Subscribed)> {
        self.selected.load().as_ref().map(|selected| {
            (
                selected.sent.broker,
                selected.sent.session,
                selected.subscribed,
            )
        })
    }

    /// The subscription generation a replay frame belongs to.
    fn subscription(&self, message: &Message) -> Option<reader::Subscription> {
        let (_, frames) = message.routed_packet()?;
        let packet = ozzy_proto::decode_packet(&frames, self.limits).ok()?;
        reader::route_subscription(packet, self.limits)
            .ok()
            .map(|(subscription, _)| subscription)
    }
}

impl Drop for Inbox {
    fn drop(&mut self) {
        self.interests.notify_changed();
    }
}
