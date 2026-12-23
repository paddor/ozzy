//! Who may connect, and the link each peer has established.

use super::links::{Access, Link, LinkState, Links};
use super::{ReceiveError, ServiceError};
use crate::frontend::Kind;
use crate::signal::StateSignal;
use arc_swap::ArcSwap;
use ozzy_proto::{LinkSessionId, NodeId, Opcode, Packet, handshake};
use std::{collections::BTreeMap, sync::Arc};

const BROKER_ROLE: u32 = 1 << 3;

/// These bits constrain the authorized profile. They do not authorize a
/// routing identity or establish replication membership.
pub(super) fn validate_roles(kind: Kind, roles: u32) -> Result<(), ReceiveError> {
    let valid = match kind {
        Kind::Client => roles != 0 && roles & !(handshake::PRODUCER | handshake::CONSUMER) == 0,
        Kind::Broker => roles & BROKER_ROLE != 0 && roles & !(handshake::OWNER | BROKER_ROLE) == 0,
    };
    valid.then_some(()).ok_or(ReceiveError::Role)
}

#[derive(Debug)]
struct Peer {
    access: Access,
    /// Introduced by the trusted transport, not by configuration.
    trusted: bool,
    link: Option<Link>,
}

/// The configured peers, the clients a trusted transport introduced, and
/// their links. Every change of a link is published to its [`Links`].
#[derive(Debug)]
pub(super) struct Admission {
    local: NodeId,
    peers: BTreeMap<NodeId, Peer>,
    links: Links,
    /// Most peers at once, configured ones included. Zero while only
    /// configured peers may connect.
    trusted_maximum: usize,
}

impl Admission {
    /// Only the peers in `access`. Refuses a duplicate, `local`, and zero.
    pub(super) fn new(local: NodeId, access: &[Access]) -> Result<Self, ServiceError> {
        let mut peers = BTreeMap::new();
        for &access in access {
            let peer = Peer {
                access,
                trusted: false,
                link: None,
            };
            if !valid(local, access.peer) || peers.insert(access.peer, peer).is_some() {
                return Err(ServiceError::Access);
            }
        }
        let links = Links(Arc::new(LinkState {
            current: ArcSwap::from_pointee(peers.keys().map(|&peer| (peer, None)).collect()),
            changed: StateSignal::default(),
        }));
        Ok(Self {
            local,
            peers,
            links,
            trusted_maximum: 0,
        })
    }

    /// Also admit up to `maximum` clients that no configuration names, while
    /// all peers together stay within `limit`. Once only.
    pub(super) fn trust_clients(
        &mut self,
        maximum: usize,
        limit: usize,
    ) -> Result<(), ServiceError> {
        if maximum == 0
            || self.trusted_maximum != 0
            || maximum > limit.saturating_sub(self.peers.len())
        {
            return Err(ServiceError::Access);
        }
        self.trusted_maximum = self.peers.len() + maximum;
        Ok(())
    }

    /// Whether clients that no configuration names may connect.
    pub(super) fn trusts_clients(&self) -> bool {
        self.trusted_maximum != 0
    }

    /// Most peers that may be connected at once.
    pub(super) fn capacity(&self) -> usize {
        self.trusted_maximum.max(self.peers.len())
    }

    /// Whether `peer` is known, or there is room to introduce it.
    pub(super) fn accepts(&self, peer: NodeId) -> bool {
        self.peers.contains_key(&peer)
            || (self.peers.len() < self.trusted_maximum && valid(self.local, peer))
    }

    /// Introduce the unknown client `peer` by its HELLO in `packet`.
    pub(super) fn admit(
        &mut self,
        peer: NodeId,
        packet: Packet<'_>,
        parameters: handshake::Parameters,
    ) -> Result<Access, ReceiveError> {
        if packet.envelope.opcode != Opcode::Hello
            || packet.envelope.sender != peer
            || !valid(self.local, peer)
        {
            return Err(ReceiveError::Peer);
        }
        if self.peers.len() >= self.trusted_maximum {
            // No reply route exists before admission; the client times out.
            crate::profiling::event(crate::profiling::Event::ClientLimitRefusal);
            crate::profiling::log(
                crate::profiling::Level::Warn,
                "client limit reached; dropped HELLO",
            );
            return Err(ReceiveError::Peer);
        }
        let hello = handshake::decode(packet, parameters.receive.envelope)?;
        validate_roles(Kind::Client, hello.parameters.roles)?;
        // Complete profile validation before reserving a metadata slot.
        parameters.select(hello.parameters)?;
        let access = Access {
            peer,
            kind: Kind::Client,
        };
        let state = Peer {
            access,
            trusted: true,
            link: None,
        };
        self.peers.insert(peer, state);
        Ok(access)
    }

    /// Whether `peer` was introduced by [`Self::admit`].
    pub(super) fn introduced(&self, peer: NodeId) -> bool {
        self.peers.get(&peer).is_some_and(|state| state.trusted)
    }

    /// Forget `peer`, which was introduced, and its link.
    pub(super) fn retire(&mut self, peer: NodeId) {
        if self.introduced(peer) {
            self.peers.remove(&peer);
            self.publish();
        }
    }

    pub(super) fn access(&self, peer: NodeId) -> Option<Access> {
        self.peers.get(&peer).map(|state| state.access)
    }

    pub(super) fn peers(&self) -> impl Iterator<Item = NodeId> + '_ {
        self.peers.keys().copied()
    }

    /// Clients that may connect, configured or introduced.
    pub(super) fn clients(&self) -> usize {
        let peers = self.peers.values();
        peers
            .filter(|state| state.access.kind == Kind::Client)
            .count()
    }

    pub(super) fn links(&self) -> &Links {
        &self.links
    }

    pub(super) fn link(&self, peer: NodeId) -> Option<Link> {
        self.peers.get(&peer)?.link
    }

    pub(super) fn has_links(&self) -> bool {
        self.peers.values().any(|state| state.link.is_some())
    }

    /// The brokers with an established link, and its session.
    pub(super) fn linked_brokers(&self) -> Vec<(NodeId, LinkSessionId)> {
        let brokers = self.peers.iter();
        brokers
            .filter(|(_, state)| state.access.kind == Kind::Broker)
            .filter_map(|(&peer, state)| Some((peer, state.link?.binding.session)))
            .collect()
    }

    /// Replace the link of `peer`, if it is known.
    pub(super) fn set_link(&mut self, peer: NodeId, link: Option<Link>) {
        if let Some(state) = self.peers.get_mut(&peer)
            && state.link != link
        {
            state.link = link;
            self.publish();
        }
    }

    /// Close every link.
    pub(super) fn close_links(&mut self) {
        if self.has_links() {
            for state in self.peers.values_mut() {
                state.link = None;
            }
            self.publish();
        }
    }

    /// Shards read immutable snapshots.
    fn publish(&self) {
        let current = self.peers.iter().map(|(&id, state)| (id, state.link));
        self.links.0.current.store(Arc::new(current.collect()));
        self.links.0.changed.notify_changed();
    }
}

/// Whether `peer` can name a peer of `local`.
fn valid(local: NodeId, peer: NodeId) -> bool {
    peer != local && peer.as_bytes() != &[0; 16]
}
