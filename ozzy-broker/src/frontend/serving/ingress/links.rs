//! The connections of the other brokers that have sent something.

use omq_tokio::ReceiveLane;
use ozzy_proto::NodeId;
use std::collections::BTreeMap;
use std::ops::Bound;

/// The receive lane of every connection of another broker, by its identity,
/// from its first message until it pauses or closes.
#[derive(Default)]
pub(super) struct BrokerLinks {
    lanes: BTreeMap<NodeId, ReceiveLane>,
}

impl BrokerLinks {
    /// Remember where `link` sends, unless it is known.
    pub(super) fn insert(&mut self, link: NodeId, lane: &ReceiveLane) {
        self.lanes.entry(link).or_insert_with(|| lane.clone());
    }

    pub(super) fn remove(&mut self, link: NodeId) {
        self.lanes.remove(&link);
    }

    pub(super) fn get(&self, link: NodeId) -> Option<&ReceiveLane> {
        self.lanes.get(&link)
    }

    pub(super) fn first(&self) -> Option<NodeId> {
        self.lanes.keys().next().copied()
    }

    /// The link that comes after `link`, which may have left.
    pub(super) fn after(&self, link: NodeId) -> Option<NodeId> {
        let later = (Bound::Excluded(link), Bound::Unbounded);
        self.lanes.range(later).next().map(|(link, _)| *link)
    }
}
