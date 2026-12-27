//! The requests of one broker on their way through the catalog: those the
//! owner has not appended yet, and those whose entry is appended and not
//! applied. Each is answered by its time, whatever the catalog does.

use super::{REQUESTS, Reply, Request};
use ozzy_proto::MessageId;
use ozzy_runtime::replicated::SdkClock;
use std::{
    collections::{BTreeMap, VecDeque},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, mpsc};

/// What a request hears when its time ran out.
const LATE: &str = "the catalog did not answer in time; the request may still take effect";

/// The owner's end of the broker handle, and the requests it took.
#[derive(Debug)]
pub(super) struct Intake {
    requests: mpsc::Receiver<Request>,
    clock: SdkClock,
    /// The broker handle is gone; nothing more arrives.
    closed: bool,
    /// Taken while the owner could not append.
    queued: VecDeque<Request>,
    /// Appended and not applied, by the message ID of the entry.
    waiting: BTreeMap<MessageId, Waiting>,
}

/// One request whose entry is appended and not applied.
#[derive(Debug)]
struct Waiting {
    reply: Reply,
    /// When it is answered at the latest.
    due: Duration,
    /// Its share of the requests, until it is answered.
    _room: Option<OwnedSemaphorePermit>,
}

impl Intake {
    pub(super) fn new(requests: mpsc::Receiver<Request>, clock: SdkClock) -> Self {
        Self {
            requests,
            clock,
            closed: false,
            queued: VecDeque::new(),
            waiting: BTreeMap::new(),
        }
    }

    /// Wait for the next thing to do: a request to append, when
    /// `appending`, or `None` after the intake kept a request for later or
    /// answered those whose time ran out.
    pub(super) async fn turn(&mut self, appending: bool) -> Option<Request> {
        let room = self.queued.len() + self.waiting.len() < REQUESTS;
        if appending && self.waiting.len() < REQUESTS {
            while let Some(request) = self.queued.pop_front() {
                if let Some(request) = self.current(request) {
                    return Some(request);
                }
            }
        }
        let due = self.due();
        tokio::select! {
            received = self.requests.recv(), if room && !self.closed => {
                let Some(request) = received else {
                    self.closed = true;
                    return None;
                };
                let request = self.current(request)?;
                if appending {
                    return Some(request);
                }
                self.queued.push_back(request);
            }
            () = until(&self.clock, due), if due.is_some() => self.expire(),
            else => std::future::pending().await,
        }
        None
    }

    /// Run `work` to its end while requests keep arriving and running out
    /// of time.
    pub(super) async fn during<T>(&mut self, work: impl Future<Output = T>) -> T {
        tokio::pin!(work);
        loop {
            tokio::select! {
                done = &mut work => return done,
                _ = self.turn(false) => {}
            }
        }
    }

    /// Let `wait` pass on the broker's clock, while requests keep arriving
    /// and running out of time.
    pub(super) async fn pause(&mut self, wait: Duration) {
        let clock = self.clock.clone();
        self.during(clock.until(clock.now() + wait)).await;
    }

    /// Keep the reply of `request` until entry `id` is applied.
    pub(super) fn wait(
        &mut self,
        id: MessageId,
        reply: Reply,
        due: Duration,
        room: Option<OwnedSemaphorePermit>,
    ) {
        let waiting = Waiting {
            reply,
            due,
            _room: room,
        };
        self.waiting.insert(id, waiting);
    }

    /// The reply that waits for entry `id`, if this broker asked for it and
    /// still waits.
    pub(super) fn applied(&mut self, id: MessageId) -> Option<Reply> {
        self.waiting.remove(&id).map(|waiting| waiting.reply)
    }

    /// Answer every request whose entry is appended and not applied: the
    /// owner lost its way to the catalog.
    pub(super) fn fail(&mut self, reason: &str) {
        for waiting in std::mem::take(&mut self.waiting).into_values() {
            waiting.reply.fail(reason);
        }
    }

    /// `request`, unless its time ran out or nobody waits for its answer.
    fn current(&self, request: Request) -> Option<Request> {
        if request.reply.abandoned() {
            return None;
        }
        if request.due <= self.clock.now() {
            request.reply.fail(LATE);
            return None;
        }
        Some(request)
    }

    /// The earliest time a kept request is answered by.
    fn due(&self) -> Option<Duration> {
        let queued = self.queued.iter().map(|request| request.due);
        let waiting = self.waiting.values().map(|waiting| waiting.due);
        queued.chain(waiting).min()
    }

    /// Answer every kept request whose time ran out.
    fn expire(&mut self) {
        let now = self.clock.now();
        let (late, queued): (VecDeque<Request>, VecDeque<Request>) =
            std::mem::take(&mut self.queued)
                .into_iter()
                .partition(|request| request.due <= now);
        self.queued = queued;
        for request in late {
            request.reply.fail(LATE);
        }
        let late = self
            .waiting
            .iter()
            .filter(|(_, waiting)| waiting.due <= now);
        let late: Vec<MessageId> = late.map(|(id, _)| *id).collect();
        for id in late {
            if let Some(reply) = self.applied(id) {
                reply.fail(LATE);
            }
        }
    }
}

/// Wait until `clock` reaches `due`.
async fn until(clock: &SdkClock, due: Option<Duration>) {
    match due {
        Some(due) => clock.until(due).await,
        None => std::future::pending().await,
    }
}
