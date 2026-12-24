//! What a coordinator is asked by whom, and what it answers.

use super::ImageMember;
use crate::membership::{JoinAnswer, SyncAnswer};
use tokio::sync::oneshot;

/// An answer given at once, or held until the coordinator gives it.
#[derive(Debug)]
pub enum Answer<T> {
    /// Answered at once.
    Now(T),
    /// Answered later. The sender is gone once the coordinator is.
    Held(oneshot::Receiver<T>),
}

impl<T> Answer<T> {
    /// The answer, or `gone()` if the coordinator was dropped first.
    pub async fn wait(self, gone: impl FnOnce() -> T) -> T {
        match self {
            Self::Now(answer) => answer,
            Self::Held(held) => held.await.unwrap_or_else(|_| gone()),
        }
    }
}

/// The answer to a `JoinGroup`, now or once the rebalance completes.
pub type Joined = Answer<JoinAnswer>;

/// The answer to a `SyncGroup`, now or once the leader's assignment is
/// stored.
pub type Synced = Answer<SyncAnswer>;

/// Who sent a `JoinGroup`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Client<'a> {
    /// The client's ID from the request header.
    pub id: &'a str,
    /// The client's address.
    pub host: &'a str,
    /// The request's version: from 4 a new member is handed an ID first.
    pub version: i16,
}

/// A group as `DescribeGroups` gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Described {
    /// Its state, as Kafka names it: `Dead` for none.
    pub state: &'static str,
    /// Its kind, such as `consumer`, or empty.
    pub protocol_type: String,
    /// Its protocol once stable, or empty.
    pub protocol: String,
    /// Its members, with their metadata and assignment once stable.
    pub members: Vec<ImageMember>,
}

impl Described {
    /// What Kafka gives for a group that is not there.
    pub const fn dead() -> Self {
        Self {
            state: "Dead",
            protocol_type: String::new(),
            protocol: String::new(),
            members: Vec::new(),
        }
    }
}

/// A group as `ListGroups` gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    /// Its name.
    pub group: String,
    /// Its kind, or empty.
    pub protocol_type: String,
    /// Its state.
    pub state: &'static str,
}
