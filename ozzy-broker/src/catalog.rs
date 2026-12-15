//! The catalog: the topic `__catalog` orders the creation and deletion of
//! runtime topics across the brokers of a deployment. Every broker holds a
//! copy and one owner thread, which appends the requests of its own broker
//! and applies every entry in offset order. Entries decide alike on every
//! broker, so all of them hold the same topics.

mod intake;
mod owner;
mod topics;

pub(crate) use owner::Owner;

use crate::logs::{CreateError, DeleteError, TopicSpec};
use ozzy_proto::TopicId;
use ozzy_runtime::replicated::SdkClock;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

/// Requests one broker may have on their way through its catalog owner.
const REQUESTS: usize = 64;
/// How long a request waits for its answer. Longer than an election of
/// the catalog topic takes.
const ANSWER: Duration = Duration::from_secs(30);

/// One request from the broker handle to the catalog owner, answered once
/// this broker applied its entry, or at `due`.
#[derive(Debug)]
pub(crate) struct Request {
    ask: Ask,
    reply: Reply,
    /// On the broker's SDK clock.
    due: Duration,
}

/// What a request asks for.
#[derive(Debug)]
enum Ask {
    Create(Box<TopicSpec>),
    Delete(TopicId),
}

/// Where the result of a request goes.
#[derive(Debug)]
enum Reply {
    Create(oneshot::Sender<Result<(), CreateError>>),
    Delete(oneshot::Sender<Result<(), DeleteError>>),
}

impl Reply {
    /// Answer that the request has no result: its entry may still be
    /// applied later. Asking again is safe.
    fn fail(self, reason: &str) {
        match self {
            Self::Create(reply) => drop(reply.send(Err(CreateError::Failed(reason.into())))),
            Self::Delete(reply) => drop(reply.send(Err(DeleteError::Failed(reason.into())))),
        }
    }

    /// Answer a creation the broker refuses as it stands.
    fn refuse(self, error: CreateError) {
        match self {
            Self::Create(reply) => drop(reply.send(Err(error))),
            Self::Delete(reply) => drop(reply.send(Err(DeleteError::Failed(error.to_string())))),
        }
    }

    /// Whether nobody waits for the answer anymore.
    fn abandoned(&self) -> bool {
        match self {
            Self::Create(reply) => reply.is_closed(),
            Self::Delete(reply) => reply.is_closed(),
        }
    }
}

/// The broker handle's way to its catalog owner.
#[derive(Debug, Clone)]
pub(crate) struct Handle {
    requests: mpsc::Sender<Request>,
    clock: SdkClock,
    applied: Arc<AtomicU64>,
}

/// Where the answer of a queued request arrives.
type Answer<E> = oneshot::Receiver<Result<(), E>>;

impl Handle {
    /// The handle and the owner's end of it. Requests are timed on
    /// `clock`.
    pub(crate) fn new(clock: SdkClock) -> (Self, mpsc::Receiver<Request>) {
        let (requests, receiver) = mpsc::channel(REQUESTS);
        let handle = Self {
            requests,
            clock,
            applied: Arc::default(),
        };
        (handle, receiver)
    }

    /// Queue `ask` with `reply` for its answer. `Err(true)` when the owner
    /// has no room for it now, `Err(false)` when the owner is gone.
    fn ask(&self, ask: Ask, reply: Reply) -> Result<(), bool> {
        let due = self.clock.now() + ANSWER;
        let sent = self.requests.try_send(Request { ask, reply, due });
        sent.map_err(|error| matches!(error, mpsc::error::TrySendError::Full(_)))
    }

    /// Queue the creation of `spec`.
    pub(crate) fn create(&self, spec: &TopicSpec) -> Result<Answer<CreateError>, CreateError> {
        let (reply, answer) = oneshot::channel();
        let ask = Ask::Create(Box::new(spec.clone()));
        match self.ask(ask, Reply::Create(reply)) {
            Ok(()) => Ok(answer),
            Err(true) => Err(CreateError::Busy),
            Err(false) => Err(CreateError::Stopped),
        }
    }

    /// Queue the deletion of topic `id`.
    pub(crate) fn delete(&self, id: TopicId) -> Result<Answer<DeleteError>, DeleteError> {
        let (reply, answer) = oneshot::channel();
        match self.ask(Ask::Delete(id), Reply::Delete(reply)) {
            Ok(()) => Ok(answer),
            Err(true) => Err(DeleteError::Busy),
            Err(false) => Err(DeleteError::Stopped),
        }
    }

    /// Catalog entries this broker has applied since it started.
    pub(crate) fn applied(&self) -> u64 {
        self.applied.load(Ordering::Acquire)
    }

    /// The owner applied every entry below offset `next`.
    fn advance(&self, next: u64) {
        self.applied.store(next, Ordering::Release);
    }
}
