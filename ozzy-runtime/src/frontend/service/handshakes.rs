//! The handshake of each peer that this broker began or must still answer. A
//! flush visits only peers with an unsent message, never every peer.

use omq_tokio::Message;
use ozzy_proto::NodeId;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};

/// Each peer's one replaceable unsent handshake message, the last peer
/// served, and whether the next flush tries a handshake before replies.
#[derive(Debug)]
pub(super) struct Handshakes {
    pending: BTreeMap<NodeId, Message>,
    /// Peers whose replies wait until the WELCOME of their link has left.
    awaiting_welcome: BTreeSet<NodeId>,
    /// Peers this broker sent a HELLO since they last disconnected.
    initiated: BTreeSet<NodeId>,
    turn: Option<NodeId>,
    pub(super) first: bool,
}

impl Default for Handshakes {
    fn default() -> Self {
        Self {
            pending: BTreeMap::new(),
            awaiting_welcome: BTreeSet::new(),
            initiated: BTreeSet::new(),
            turn: None,
            first: true,
        }
    }
}

impl Handshakes {
    /// Begin a fresh attempt with `hello`.
    pub(super) fn start(&mut self, peer: NodeId, hello: Message) {
        self.initiated.insert(peer);
        self.awaiting_welcome.remove(&peer);
        self.pending.insert(peer, hello);
    }

    /// Whether this broker began the handshake with `peer`.
    pub(super) fn initiated(&self, peer: NodeId) -> bool {
        self.initiated.contains(&peer)
    }

    /// A new link replaced whatever was unsent. The link's replies wait for
    /// `welcome`, if this side owes one.
    pub(super) fn establish(&mut self, peer: NodeId, welcome: Option<Message>) {
        if let Some(welcome) = welcome {
            self.awaiting_welcome.insert(peer);
            self.pending.insert(peer, welcome);
        } else {
            self.awaiting_welcome.remove(&peer);
            self.pending.remove(&peer);
        }
    }

    /// Whether the replies to `peer` wait for its WELCOME.
    pub(super) fn awaits_welcome(&self, peer: NodeId) -> bool {
        self.awaiting_welcome.contains(&peer)
    }

    /// Keep `message` until it is sent, in place of an earlier one.
    pub(super) fn keep(&mut self, peer: NodeId, message: Message) {
        self.pending.insert(peer, message);
    }

    /// Drop the unsent message to `peer`.
    pub(super) fn discard(&mut self, peer: NodeId) {
        self.pending.remove(&peer);
    }

    /// Forget everything about `peer`.
    pub(super) fn forget(&mut self, peer: NodeId) {
        self.pending.remove(&peer);
        self.awaiting_welcome.remove(&peer);
        self.initiated.remove(&peer);
    }

    /// Take the next unsent message after the last peer served, wrapping to
    /// the first. The caller keeps it again if there was no room for it.
    pub(super) fn take_next(&mut self) -> Option<(NodeId, Message)> {
        let next = self
            .turn
            .and_then(|last| self.pending.range((Excluded(last), Unbounded)).next())
            .or_else(|| self.pending.first_key_value())
            .map(|(&peer, _)| peer)?;
        self.turn = Some(next);
        self.pending.remove_entry(&next)
    }

    /// The message of `peer` left, so its replies may follow.
    pub(super) fn sent(&mut self, peer: NodeId) {
        self.awaiting_welcome.remove(&peer);
    }

    /// Every unsent message.
    pub(super) fn messages(&self) -> impl Iterator<Item = &Message> {
        self.pending.values()
    }

    pub(super) fn len(&self) -> usize {
        self.pending.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Whether no handshake was begun or needs an answer.
    pub(super) fn is_idle(&self) -> bool {
        self.pending.is_empty() && self.initiated.is_empty()
    }

    #[cfg(test)]
    pub(super) fn holds(&self, peer: NodeId) -> bool {
        self.pending.contains_key(&peer)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turns_rotate_over_pending_peers_only() {
        let node = |byte| NodeId::from_bytes([byte; 16]);
        let mut handshakes = Handshakes::default();
        for byte in [5, 1, 3] {
            handshakes.keep(node(byte), Message::default());
        }
        handshakes.discard(node(3));
        let mut turn = || {
            let (peer, message) = handshakes.take_next().unwrap();
            handshakes.keep(peer, message);
            peer
        };
        assert_eq!([turn(), turn(), turn()], [node(1), node(5), node(1)]);
        handshakes.discard(node(1));
        handshakes.discard(node(5));
        assert!(handshakes.take_next().is_none());
        assert!(handshakes.is_empty());
    }
}
