//! Which peers hold replies the dispatcher can send now, so a flush visits
//! those peers in turn and never scans idle sessions.

use ozzy_proto::NodeId;
use std::collections::{BTreeSet, VecDeque};

/// Peers with a queued reply in a class OMQ has not refused, in turn order,
/// and the classes OMQ refused. A refused class holds its front frame until
/// the owner observes send progress for it.
#[derive(Debug, Default)]
pub(in crate::frontend) struct Ready {
    /// Peers awaiting a turn, oldest first. Each appears at most once.
    order: VecDeque<NodeId>,
    /// The peers in `order`.
    members: BTreeSet<NodeId>,
    /// Refused classes by peer.
    blocked: BTreeSet<(NodeId, usize)>,
}

impl Ready {
    /// Give `peer` a turn unless it already awaits one.
    pub(in crate::frontend) fn mark(&mut self, peer: NodeId) {
        if self.members.insert(peer) {
            self.order.push_back(peer);
        }
    }

    /// The peer whose turn is next. It leaves the order; mark it again if
    /// it still has sendable replies after its turn.
    pub(in crate::frontend) fn next(&mut self) -> Option<NodeId> {
        let peer = self.order.pop_front()?;
        self.members.remove(&peer);
        Some(peer)
    }

    /// Peers awaiting a turn.
    pub(in crate::frontend) fn waiting(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.order.iter().copied()
    }

    pub(in crate::frontend) fn len(&self) -> usize {
        self.order.len()
    }

    pub(in crate::frontend) fn block(&mut self, peer: NodeId, class: usize) {
        self.blocked.insert((peer, class));
    }

    pub(in crate::frontend) fn unblock(&mut self, peer: NodeId, class: usize) {
        self.blocked.remove(&(peer, class));
    }

    pub(in crate::frontend) fn is_blocked(&self, peer: NodeId, class: usize) -> bool {
        self.blocked.contains(&(peer, class))
    }

    /// Refused classes, by peer.
    pub(in crate::frontend) fn blocked(&self) -> impl Iterator<Item = (NodeId, usize)> + '_ {
        self.blocked.iter().copied()
    }

    pub(in crate::frontend) fn any_blocked(&self) -> bool {
        !self.blocked.is_empty()
    }

    /// Drop `peer`'s turn and refusals, as for a closed or replaced link.
    pub(in crate::frontend) fn forget(&mut self, peer: NodeId) {
        if self.members.remove(&peer) {
            self.order.retain(|&waiting| waiting != peer);
        }
        self.blocked.remove(&(peer, 0));
        self.blocked.remove(&(peer, 1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(byte: u8) -> NodeId {
        NodeId::from_bytes([byte; 16])
    }

    #[test]
    fn peers_take_turns_once_each_in_marking_order() {
        let mut ready = Ready::default();
        for byte in [3, 1, 3, 2] {
            ready.mark(node(byte));
        }
        assert_eq!(ready.len(), 3);
        assert_eq!(ready.next(), Some(node(3)));
        ready.mark(node(3));
        let order: Vec<_> = std::iter::from_fn(|| ready.next()).collect();
        assert_eq!(order, [node(1), node(2), node(3)]);
    }

    #[test]
    fn forgetting_a_peer_drops_its_turn_and_refusals() {
        let mut ready = Ready::default();
        ready.mark(node(1));
        ready.mark(node(2));
        ready.block(node(1), 1);
        ready.block(node(2), 0);
        ready.forget(node(1));
        assert_eq!(ready.waiting().collect::<Vec<_>>(), [node(2)]);
        assert_eq!(ready.blocked().collect::<Vec<_>>(), [(node(2), 0)]);
        assert!(!ready.is_blocked(node(1), 1));
    }
}
