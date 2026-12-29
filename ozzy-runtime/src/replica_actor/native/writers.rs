//! The clients and writers one partition serves now. The frontend established
//! each client's link; neither a node ID nor a writer ID authenticates anyone.

use super::{NativeIntakeConfig, Slots};
use crate::frontend::Link;
use ozzy_proto::{LinkSessionId, NodeId, ProducerId};

#[derive(Clone, Copy, Debug)]
struct Writer {
    node: NodeId,
    producer: ProducerId,
    session: LinkSessionId,
    revoked: bool,
}

/// Entries own no payload or authority. Every slot has its arena reserved.
#[derive(Debug)]
pub(super) struct Writers {
    entries: Vec<Option<Writer>>,
    clients: Vec<Option<NodeId>>,
    /// Generation of the links that every entry was checked against.
    checked: Option<u64>,
}

impl Writers {
    pub(super) fn new(config: &NativeIntakeConfig) -> Self {
        Self {
            entries: vec![None; config.writers],
            clients: vec![None; config.clients],
            checked: None,
        }
    }

    /// This client's peer index, assigning a free one to a new client.
    pub(super) fn peer(&mut self, node: NodeId) -> Option<usize> {
        if let Some(index) = self.known_peer(node) {
            return Some(index);
        }
        let index = self.clients.iter().position(Option::is_none)?;
        self.clients[index] = Some(node);
        Some(index)
    }

    /// This client's peer index, if it has one. Assigns nothing.
    fn known_peer(&self, node: NodeId) -> Option<usize> {
        self.clients.iter().position(|&client| client == Some(node))
    }

    pub(super) const fn rejection_slot(&self, peer: usize, stride: usize) -> usize {
        self.entries.len() * stride + peer
    }

    pub(super) fn select(
        &mut self,
        link: Link,
        producer: ProducerId,
        slots: &Slots,
        stride: usize,
    ) -> Option<usize> {
        if let Some(index) = self.assigned(link.binding.peer, producer) {
            if let Some(entry) = &mut self.entries[index] {
                entry.session = link.binding.session;
            }
            return Some(index);
        }
        let index = self
            .entries
            .iter()
            .position(Option::is_none)
            .or_else(|| (0..self.entries.len()).find(|&index| idle(slots, index, stride)))?;
        // Assignment is only an arena cache. Canonical epochs, sequences,
        // and retry results remain owned by the partition journal.
        self.entries[index] = Some(Writer {
            node: link.binding.peer,
            producer,
            session: link.binding.session,
            revoked: false,
        });
        Some(index)
    }

    /// Existing assignment of this client's writer. Assigns nothing.
    pub(super) fn assigned(&self, node: NodeId, producer: ProducerId) -> Option<usize> {
        self.entries.iter().position(|entry| {
            entry.is_some_and(|entry| entry.node == node && entry.producer == producer)
        })
    }

    pub(super) fn revoked(&self, node: NodeId, producer: ProducerId) -> bool {
        self.assigned(node, producer)
            .and_then(|index| self.entries.get(index).copied().flatten())
            .is_some_and(|entry| entry.revoked)
    }

    /// Invalidate old physical attachments before capturing resume coordinates.
    /// No accepted record or physical job is canceled.
    pub(super) fn attach(
        &mut self,
        link: Link,
        producer: ProducerId,
        slots: &Slots,
        stride: usize,
    ) {
        for (index, entry) in self.entries.iter_mut().enumerate() {
            let Some(entry) = entry else {
                continue;
            };
            if entry.producer != producer {
                continue;
            }
            let same_client = entry.node == link.binding.peer;
            if same_client && entry.session == link.binding.session {
                entry.revoked = false;
                continue;
            }
            entry.revoked = !same_client;
            for (_, slot) in slots.used(index * stride..(index + 1) * stride) {
                if let Some(pending) = &slot.pending {
                    pending.proposal.fence_unadmitted();
                }
            }
            if same_client {
                entry.session = link.binding.session;
            }
        }
    }

    /// Existing rejection slot of this client. Assigns nothing.
    pub(super) fn assigned_rejection(&self, node: NodeId, stride: usize) -> Option<usize> {
        Some(self.rejection_slot(self.known_peer(node)?, stride))
    }

    /// Writers currently assigned to this client. Assigns nothing.
    pub(super) fn assigned_to(&self, node: NodeId) -> impl Iterator<Item = usize> {
        self.entries
            .iter()
            .enumerate()
            .filter(move |(_, entry)| entry.is_some_and(|entry| entry.node == node))
            .map(|(writer, _)| writer)
    }

    pub(super) fn producer(&self, writer: usize) -> Option<ProducerId> {
        self.entries.get(writer)?.map(|entry| entry.producer)
    }

    /// Free the entries of clients without a link. There can be new ones only
    /// once `generation`, read before the links, has moved on, or while the
    /// slots of one that is gone are still busy.
    pub(super) fn reclaim(
        &mut self,
        slots: &Slots,
        stride: usize,
        generation: u64,
        mut current: impl FnMut(NodeId) -> Option<Link>,
    ) {
        if self.checked == Some(generation) {
            return;
        }
        let mut busy = false;
        for (index, entry) in self.entries.iter_mut().enumerate() {
            let Some(writer) = entry else {
                continue;
            };
            let live =
                current(writer.node).is_some_and(|link| link.binding.session == writer.session);
            if live {
                continue;
            }
            if idle(slots, index, stride) {
                *entry = None;
            } else {
                busy = true;
            }
        }
        for (index, client) in self.clients.iter_mut().enumerate() {
            let Some(node) = *client else {
                continue;
            };
            if current(node).is_some() {
                continue;
            }
            let writes =
                (self.entries.iter()).any(|entry| entry.is_some_and(|writer| writer.node == node));
            if writes || slots[self.entries.len() * stride + index].active() {
                busy = true;
            } else {
                *client = None;
            }
        }
        self.checked = (!busy).then_some(generation);
    }
}

fn idle(slots: &Slots, index: usize, stride: usize) -> bool {
    (index * stride..(index + 1) * stride).all(|slot| slots.idle(slot))
}
