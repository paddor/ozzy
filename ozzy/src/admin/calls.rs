//! Admin requests with the reply each one has.

use super::{Admin, NewTopic, PrincipalRow, Refusal, Reply, Request, TopicRow, Topics, Unanswered};
use ozzy_proto::TopicId;
use std::fmt;
use tokio::time::Instant;

/// How many topics of one name a deletion tries in search of the live one.
const DELETIONS: usize = 3;

/// Why an admin request was not carried out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// No reply came. The [`Unanswered`] says whether the request may still
    /// take effect.
    Unanswered(Unanswered),
    /// The broker refused. Go by the kind of the [`Refusal`]: its message is
    /// for people and may change.
    Refused(Refusal),
    /// The broker sent the reply to another request.
    Unexpected,
    /// Each time one topic was deleted, the name had another one.
    Recreated,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unanswered(unanswered) => unanswered.fmt(f),
            Self::Refused(refusal) => refusal.fmt(f),
            Self::Unexpected => f.write_str("the broker sent another reply than expected"),
            Self::Recreated => f.write_str("the topic was created again each time"),
        }
    }
}

impl std::error::Error for Error {}

impl From<Unanswered> for Error {
    fn from(unanswered: Unanswered) -> Self {
        Self::Unanswered(unanswered)
    }
}

/// Requests with one kind of reply. Each waits like [`Admin::ask`].
impl Admin {
    /// The reply to `request`, unless the broker refused.
    ///
    /// # Errors
    ///
    /// [`Error`] says why there is none.
    pub async fn request(&self, request: &Request, deadline: Instant) -> Result<Reply, Error> {
        match self.ask(request, deadline).await? {
            Reply::Refused(refusal) => Err(Error::Refused(refusal)),
            reply => Ok(reply),
        }
    }

    /// Every topic the broker holds, and the room for created ones.
    ///
    /// # Errors
    ///
    /// [`Error`] says why there is no list.
    pub async fn topics(&self, deadline: Instant) -> Result<Topics, Error> {
        match self.request(&Request::Topics, deadline).await? {
            Reply::Topics(topics) => Ok(topics),
            _ => Err(Error::Unexpected),
        }
    }

    /// Create `topic` on every broker. Returns once this one serves it; the
    /// others follow.
    ///
    /// # Errors
    ///
    /// [`Error`] says why not. Without a reply, the topic may still appear.
    pub async fn create_topic(&self, topic: NewTopic, deadline: Instant) -> Result<TopicId, Error> {
        let request = Request::CreateTopic(topic);
        match self.request(&request, deadline).await? {
            Reply::TopicCreated(id) => Ok(id),
            _ => Err(Error::Unexpected),
        }
    }

    /// Delete a topic by its name: `topic`, or the one that has the name now.
    /// The broker may still list an earlier one, and hears of its deletion
    /// with this one. `current` finds the topic in a newer list, and `topic`
    /// becomes the one last tried.
    ///
    /// # Errors
    ///
    /// [`Error`] says why not. Without a reply, the topic may still go.
    pub async fn delete_current_topic(
        &self,
        topic: &mut TopicRow,
        current: impl Fn(Topics) -> Option<TopicRow>,
        deadline: Instant,
    ) -> Result<(), Error> {
        for _ in 0..DELETIONS {
            if self.delete_topic(topic.id, deadline).await? {
                return Ok(());
            }
            match current(self.topics(deadline).await?) {
                Some(other) if other.id != topic.id => *topic = other,
                _ => return Ok(()),
            }
        }
        Err(Error::Recreated)
    }

    /// Delete the topic with this ID. Whether it was there until now.
    ///
    /// # Errors
    ///
    /// [`Error`] says why not. Without a reply, the topic may still go.
    pub async fn delete_topic(&self, id: TopicId, deadline: Instant) -> Result<bool, Error> {
        let request = Request::DeleteTopic(id);
        match self.request(&request, deadline).await? {
            Reply::TopicDeleted { live } => Ok(live),
            _ => Err(Error::Unexpected),
        }
    }

    /// Every principal, by name.
    ///
    /// # Errors
    ///
    /// [`Error`] says why there is no list. Only an admin and the gateways
    /// get it.
    pub async fn principals(&self, deadline: Instant) -> Result<Vec<PrincipalRow>, Error> {
        match self.request(&Request::Principals, deadline).await? {
            Reply::Principals(rows) => Ok(rows),
            _ => Err(Error::Unexpected),
        }
    }
}
