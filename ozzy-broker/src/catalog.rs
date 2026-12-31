//! The catalog: the topic `__catalog` orders the creation, change, and
//! deletion of runtime topics, and changes of principals, across the brokers
//! of a deployment. Every broker holds a copy and one owner thread, which appends
//! the requests of its own broker and applies every entry in offset order.
//! Entries decide alike on every broker, so all of them hold the same topics
//! and principals.

mod copies;
mod intake;
mod links;
mod owner;
mod principals;
mod rules;
mod topics;

pub(crate) use owner::Owner;
pub(crate) use principals::PrincipalError;

use crate::logs::{ChangeError, CreateError, DeleteError, TopicSpec};
use crate::{StartupError, failure};
use ozzy_config::RetentionChange;
use ozzy_proto::{TopicId, access::Principal, admin::PrincipalRow};
use ozzy_runtime::replicated::SdkClock;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};

/// Requests one broker may have on their way through its catalog owner.
const REQUESTS: usize = 64;
/// How many of them may create, change, or delete topics, which can take long. The
/// others are for changes of principals.
const TOPIC_REQUESTS: usize = 48;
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
    /// Its share of the [`TOPIC_REQUESTS`], if it is for a topic.
    room: Option<OwnedSemaphorePermit>,
}

/// What a request asks for.
#[derive(Debug)]
enum Ask {
    Create(Box<TopicSpec>),
    SetRetention(TopicId, RetentionChange),
    /// Give a topic this many partitions.
    AddPartitions(TopicId, u32),
    Delete(TopicId),
    /// Set a principal in place of the version it names.
    SetPrincipal(Principal, Option<u64>),
    /// Remove this version of the principal with this name.
    RemovePrincipal(String, u64),
    /// Remove every principal.
    ResetPrincipals,
    /// List the principals. This makes no entry.
    Principals,
    /// Whether this broker carried out every entry below this offset. This
    /// makes no entry.
    Held(u64),
}

/// Where the result of a request goes.
#[derive(Debug)]
enum Reply {
    Create(oneshot::Sender<Result<(), CreateError>>),
    /// For a topic changed.
    Change(oneshot::Sender<Result<(), ChangeError>>),
    /// Whether the topic was live until this.
    Delete(oneshot::Sender<Result<bool, DeleteError>>),
    /// For principals set or removed.
    Principal(oneshot::Sender<Result<(), PrincipalError>>),
    Principals(oneshot::Sender<Result<Vec<PrincipalRow>, PrincipalError>>),
    Held(oneshot::Sender<bool>),
}

impl Reply {
    /// Answer that the request has no result: its entry may still be
    /// applied later. Asking again is safe.
    fn fail(self, reason: &str) {
        match self {
            Self::Create(reply) => drop(reply.send(Err(CreateError::Failed(reason.into())))),
            Self::Change(reply) => {
                drop(reply.send(Err(ChangeError::Failed(reason.into()))));
            }
            Self::Delete(reply) => drop(reply.send(Err(DeleteError::Failed(reason.into())))),
            Self::Principal(reply) => {
                drop(reply.send(Err(PrincipalError::Failed(reason.into()))));
            }
            Self::Principals(reply) => {
                drop(reply.send(Err(PrincipalError::Failed(reason.into()))));
            }
            Self::Held(reply) => drop(reply.send(false)),
        }
    }

    /// Whether nobody waits for the answer anymore.
    fn abandoned(&self) -> bool {
        match self {
            Self::Create(reply) => reply.is_closed(),
            Self::Change(reply) => reply.is_closed(),
            Self::Delete(reply) => reply.is_closed(),
            Self::Principal(reply) => reply.is_closed(),
            Self::Principals(reply) => reply.is_closed(),
            Self::Held(reply) => reply.is_closed(),
        }
    }
}

/// The broker handle's way to its catalog owner.
#[derive(Debug, Clone)]
pub(crate) struct Handle {
    requests: mpsc::Sender<Request>,
    clock: SdkClock,
    /// Room for [`TOPIC_REQUESTS`].
    topics: Arc<Semaphore>,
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
            topics: Arc::new(Semaphore::new(TOPIC_REQUESTS)),
            applied: Arc::default(),
        };
        (handle, receiver)
    }

    /// Queue `ask` with `reply` for its answer. `Err(true)` when the owner
    /// has no room for it now, `Err(false)` when the owner is gone.
    fn ask(&self, ask: Ask, reply: Reply) -> Result<(), bool> {
        let room = match &ask {
            Ask::Create(_) | Ask::SetRetention(..) | Ask::AddPartitions(..) | Ask::Delete(_) => {
                let room = self.topics.clone().try_acquire_owned();
                Some(room.map_err(|_| true)?)
            }
            _ => None,
        };
        let request = Request {
            ask,
            reply,
            due: self.clock.now() + ANSWER,
            room,
        };
        let sent = self.requests.try_send(request);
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

    /// Queue other retention targets for topic `id`.
    pub(crate) fn set_retention(
        &self,
        id: TopicId,
        retention: RetentionChange,
    ) -> Result<Answer<ChangeError>, ChangeError> {
        self.change_topic(Ask::SetRetention(id, retention))
    }

    /// Queue `partitions` partitions for topic `id`.
    pub(crate) fn add_partitions(
        &self,
        id: TopicId,
        partitions: u32,
    ) -> Result<Answer<ChangeError>, ChangeError> {
        self.change_topic(Ask::AddPartitions(id, partitions))
    }

    fn change_topic(&self, ask: Ask) -> Result<Answer<ChangeError>, ChangeError> {
        let (reply, answer) = oneshot::channel();
        match self.ask(ask, Reply::Change(reply)) {
            Ok(()) => Ok(answer),
            Err(true) => Err(ChangeError::Busy),
            Err(false) => Err(ChangeError::Stopped),
        }
    }

    /// Queue the deletion of topic `id`. The answer tells whether it was live
    /// until then.
    pub(crate) fn delete(
        &self,
        id: TopicId,
    ) -> Result<oneshot::Receiver<Result<bool, DeleteError>>, DeleteError> {
        let (reply, answer) = oneshot::channel();
        match self.ask(Ask::Delete(id), Reply::Delete(reply)) {
            Ok(()) => Ok(answer),
            Err(true) => Err(DeleteError::Busy),
            Err(false) => Err(DeleteError::Stopped),
        }
    }

    /// Queue a list of the principals.
    pub(crate) fn principals(
        &self,
    ) -> Result<oneshot::Receiver<Result<Vec<PrincipalRow>, PrincipalError>>, PrincipalError> {
        let (reply, answer) = oneshot::channel();
        self.ask(Ask::Principals, Reply::Principals(reply))
            .map_err(unasked)?;
        Ok(answer)
    }

    /// Queue `principal` in place of version `replaces`.
    pub(crate) fn set_principal(
        &self,
        principal: Principal,
        replaces: Option<u64>,
    ) -> Result<Answer<PrincipalError>, PrincipalError> {
        self.change(Ask::SetPrincipal(principal, replaces))
    }

    /// Queue the removal of version `replaces` of the principal `name`.
    pub(crate) fn remove_principal(
        &self,
        name: String,
        replaces: u64,
    ) -> Result<Answer<PrincipalError>, PrincipalError> {
        self.change(Ask::RemovePrincipal(name, replaces))
    }

    /// Queue the removal of every principal.
    pub(crate) fn reset_principals(&self) -> Result<Answer<PrincipalError>, PrincipalError> {
        self.change(Ask::ResetPrincipals)
    }

    fn change(&self, ask: Ask) -> Result<Answer<PrincipalError>, PrincipalError> {
        let (reply, answer) = oneshot::channel();
        self.ask(ask, Reply::Principal(reply)).map_err(unasked)?;
        Ok(answer)
    }

    /// Catalog entries this broker has applied since it started.
    pub(crate) fn applied(&self) -> u64 {
        self.applied.load(Ordering::Acquire)
    }

    /// Whether this broker holds everything the entries below offset `end`
    /// name.
    pub(crate) async fn held(&self, end: u64) -> Result<bool, StartupError> {
        let (reply, answer) = oneshot::channel();
        match self.ask(Ask::Held(end), Reply::Held(reply)) {
            Ok(()) => Ok(answer.await.unwrap_or(false)),
            Err(true) => Ok(false),
            Err(false) => Err(failure("the catalog stopped")),
        }
    }

    /// The owner applied every entry below offset `next`.
    fn advance(&self, next: u64) {
        self.applied.store(next, Ordering::Release);
    }
}

/// Why a request for principals did not reach the owner, which is `busy` or
/// gone.
const fn unasked(busy: bool) -> PrincipalError {
    if busy {
        PrincipalError::Busy
    } else {
        PrincipalError::Stopped
    }
}
