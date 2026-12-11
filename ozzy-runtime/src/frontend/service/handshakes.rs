//! Which peers hold an unsent handshake reply, so a flush visits only those
//! and never scans every authorized peer.

use ozzy_proto::NodeId;
use std::collections::BTreeSet;
use std::ops::Bound::{Excluded, Unbounded};

/// Peers with an unsent handshake reply, the last one served, and whether
/// the next flush tries a handshake before replies.
#[derive(Debug)]
pub(in crate::frontend) struct Handshakes {
    pending: BTreeSet<NodeId>,
    turn: Option<NodeId>,
    pub(in crate::frontend) first: bool,
}

impl Default for Handshakes {
    fn default() -> Self {
        Self {
            pending: BTreeSet::new(),
            turn: None,
            first: true,
        }
    }
}

impl Handshakes {
    /// Record whether `peer` holds an unsent handshake reply.
    pub(in crate::frontend) fn track(&mut self, peer: NodeId, pending: bool) {
        if pending {
            self.pending.insert(peer);
        } else {
            self.pending.remove(&peer);
        }
    }

    /// The next peer with an unsent handshake after the last one served,
    /// wrapping to the first.
    pub(in crate::frontend) fn next(&mut self) -> Option<NodeId> {
        let next = self
            .turn
            .and_then(|last| self.pending.range((Excluded(last), Unbounded)).next())
            .or_else(|| self.pending.first())
            .copied()?;
        self.turn = Some(next);
        Some(next)
    }

    pub(in crate::frontend) fn peers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.pending.iter().copied()
    }

    pub(in crate::frontend) fn len(&self) -> usize {
        self.pending.len()
    }

    pub(in crate::frontend) fn is_empty(&self) -> bool {
        self.pending.is_empty()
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
            handshakes.track(node(byte), true);
        }
        handshakes.track(node(3), false);
        let turns: Vec<_> = (0..3).map(|_| handshakes.next()).collect();
        assert_eq!(turns, [Some(node(1)), Some(node(5)), Some(node(1))]);
        handshakes.track(node(1), false);
        handshakes.track(node(5), false);
        assert_eq!(handshakes.next(), None);
        assert!(handshakes.is_empty());
    }
}
