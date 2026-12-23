//! What the client of a connection may do. The brokers check only what the
//! gateway itself may do, so the gateway checks each user.

use ozzy_proto::access::{Principal, TopicRight};
use std::sync::Arc;

/// The rights of one connection's client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Rights {
    /// The network is trusted: everything the gateway may do.
    Trusted,
    /// What this principal may do.
    User(Arc<Principal>),
}

impl Rights {
    /// The user's name, empty on a trusted network.
    pub fn user(&self) -> &str {
        match self {
            Self::Trusted => "",
            Self::User(principal) => &principal.name,
        }
    }

    /// Whether the client has `right` on `topic`.
    pub fn allows(&self, right: TopicRight, topic: &str) -> bool {
        match self {
            Self::Trusted => true,
            Self::User(principal) => principal.allows(right, topic),
        }
    }

    /// Whether the client has any right on `topic`, and so may learn that it
    /// exists.
    pub fn knows(&self, topic: &str) -> bool {
        match self {
            Self::Trusted => true,
            Self::User(principal) => principal.knows(topic),
        }
    }

    /// Whether the client may use consumer group `group`.
    pub fn uses(&self, group: &str) -> bool {
        match self {
            Self::Trusted => true,
            Self::User(principal) => principal.uses(group),
        }
    }
}
