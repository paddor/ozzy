//! Bounded observation and retry of shard-to-dispatcher replies.

mod publications;
mod replies;
mod waiting;

use super::failure;
use crate::StartupError;
use futures::task::AtomicWaker;
use omq_tokio::{Message, TrySendError};
use ozzy_proto::{EnvelopeLimits, NodeId, Opcode};
use ozzy_runtime::{dispatch::Class, frontend::Port};
use publications::{Audience, Publications};
use replies::{Replies, charge};
use std::{
    cell::Cell,
    sync::Arc,
    task::{Context, Wake, Waker},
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

pub(super) struct Outbound {
    control: Replies,
    data: Replies,
    publications: Publications,
    envelope: EnvelopeLimits,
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
    pub(super) fn next_retry(&self, now: Duration) -> Option<Duration> {
        [&self.control, &self.data]
            .into_iter()
            .filter_map(Replies::next_retry)
            .chain(self.publications.wait_ends())
            .filter(|retry| *retry > now)
            .min()
    }

    pub(super) fn new(peers: usize, message_bytes: usize, envelope: EnvelopeLimits) -> Self {
        let results = Arc::new(Results::default());
        Self {
            control: Replies::new(Class::Control, peers, 1024 * 1024),
            data: Replies::new(Class::Data, peers, message_bytes.saturating_mul(4)),
            publications: Publications::default(),
            envelope,
            waiting: Waiting::default(),
            publication_refused: false,
            waker: Waker::from(results.clone()),
            results,
        }
    }

    /// Whether returning port capacity should wake the shard.
    pub(super) fn port_refused(&self) -> bool {
        self.publication_refused || self.control.port_refused || self.data.port_refused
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

    pub(super) fn poll(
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
        // Writes wait for followers. OMQ writes a publication to each reader,
        // which a confirmation need not wait for. Replayed records come last:
        // a reader that gets them live too can drop them.
        let followers = self.publications.poll(Audience::Followers, port, now)?;
        self.control.poll(port, now, &self.waker)?;
        let readers = self.publications.poll(Audience::Readers, port, now)?;
        self.data.poll(port, now, &self.waker)?;
        self.publication_refused = followers || readers;
        self.wake_waiting();
        Ok(())
    }

    /// Wake as many of the refused partitions as there is room for now.
    fn wake_waiting(&mut self) {
        self.waiting.wake(|queue| match queue {
            Queue::Publications(audience) => Room {
                messages: self.publications.room(audience),
                bytes: 0,
            },
            Queue::Replies(peer, Class::Data) => self.data.room(peer),
            Queue::Replies(peer, Class::Control) => self.control.room(peer),
        });
    }
}

#[cfg(test)]
mod tests;
