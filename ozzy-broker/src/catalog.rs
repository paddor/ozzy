//! The catalog: the topic `__catalog` orders the creation and deletion of
//! runtime topics across the brokers of a deployment. Every broker holds a
//! copy and one owner thread, which appends the requests of its own broker
//! and applies every entry in offset order. Entries decide alike on every
//! broker, so all of them hold the same topics.

mod owner;
mod topics;

pub(crate) use owner::Owner;

use crate::logs::{CreateError, DeleteError, TopicSpec};
use ozzy_proto::TopicId;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use tokio::sync::{mpsc, oneshot};

/// Requests one broker may have queued for its catalog owner.
const REQUESTS: usize = 64;

/// One request from the broker handle to the catalog owner, answered once
/// this broker applied its entry.
#[derive(Debug)]
pub(crate) enum Request {
    Create {
        spec: Box<TopicSpec>,
        reply: oneshot::Sender<Result<(), CreateError>>,
    },
    Delete {
        id: TopicId,
        reply: oneshot::Sender<Result<(), DeleteError>>,
    },
}

/// The broker handle's way to its catalog owner.
#[derive(Debug, Clone)]
pub(crate) struct Handle {
    requests: mpsc::Sender<Request>,
    applied: Arc<AtomicU64>,
}

/// Where the answer of a queued request arrives.
type Answer<E> = oneshot::Receiver<Result<(), E>>;

impl Handle {
    /// The handle and the owner's end of it.
    pub(crate) fn new() -> (Self, mpsc::Receiver<Request>) {
        let (requests, receiver) = mpsc::channel(REQUESTS);
        let applied = Arc::default();
        (Self { requests, applied }, receiver)
    }

    /// Queue the creation of `spec`.
    pub(crate) fn create(&self, spec: &TopicSpec) -> Result<Answer<CreateError>, CreateError> {
        let (reply, answer) = oneshot::channel();
        let spec = Box::new(spec.clone());
        let sent = self.requests.try_send(Request::Create { spec, reply });
        sent.map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => CreateError::Busy,
            mpsc::error::TrySendError::Closed(_) => CreateError::Stopped,
        })?;
        Ok(answer)
    }

    /// Queue the deletion of topic `id`.
    pub(crate) fn delete(&self, id: TopicId) -> Result<Answer<DeleteError>, DeleteError> {
        let (reply, answer) = oneshot::channel();
        let sent = self.requests.try_send(Request::Delete { id, reply });
        sent.map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => DeleteError::Busy,
            mpsc::error::TrySendError::Closed(_) => DeleteError::Stopped,
        })?;
        Ok(answer)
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
