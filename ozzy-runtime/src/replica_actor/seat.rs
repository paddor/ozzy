//! A replica's place among the voters of its group.

use ozzy_proto::NodeId;
use ozzy_replication::Configuration;

/// The three voters of a group, and which of them this broker is. Voter slots
/// are their positions in the configuration.
#[derive(Debug, Clone, Copy)]
pub(super) struct Seat {
    configuration: Configuration,
    local: NodeId,
}

impl Seat {
    pub(super) const fn new(configuration: Configuration, local: NodeId) -> Self {
        Self {
            configuration,
            local,
        }
    }

    pub(super) const fn configuration(self) -> Configuration {
        self.configuration
    }

    pub(super) const fn local(self) -> NodeId {
        self.local
    }

    /// The slot of `node`, if it votes in this group.
    pub(super) fn slot(self, node: NodeId) -> Option<usize> {
        self.configuration
            .voters()
            .iter()
            .position(|voter| *voter == node)
    }

    /// The slot of `node`, if it is one of the other two voters.
    pub(super) fn peer_slot(self, node: NodeId) -> Option<usize> {
        self.slot(node).filter(|_| node != self.local)
    }

    /// The broker in `slot`, which is below three.
    pub(super) fn voter(self, slot: usize) -> NodeId {
        self.configuration.voters()[slot]
    }

    /// The other two voters, with their slots.
    pub(super) fn peers(self) -> impl Iterator<Item = (usize, NodeId)> {
        (0..3)
            .map(move |slot| (slot, self.voter(slot)))
            .filter(move |(_, voter)| *voter != self.local)
    }

    pub(super) fn primary(self, view: u64) -> NodeId {
        self.configuration.primary(view)
    }

    /// Whether this broker is the primary of `view`.
    pub(super) fn leads(self, view: u64) -> bool {
        self.primary(view) == self.local
    }
}
