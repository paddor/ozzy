//! Who may connect, and the link each peer has established.

use super::links::{Access, Link, LinkState, Links};
use super::{ReceiveError, ServiceError};
use crate::frontend::{Kind, PolicyView, SharedPolicy};
use crate::signal::StateSignal;
use arc_swap::ArcSwap;
use ozzy_proto::access::{Subject, TopicRight};
use ozzy_proto::{LinkSessionId, NodeId, Opcode, Packet, handshake};
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::{Duration, Instant},
};

const BROKER_ROLE: u32 = 1 << 3;
/// One in this many clients may only be a broker or an administrator,
const KEPT_SHARE: usize = 8;
/// up to this many.
const KEPT: usize = 32;
/// How often the log tells of refused clients.
const TELL_REFUSALS: Duration = Duration::from_mins(1);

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
    /// Introduced by its HELLO, not by configuration.
    introduced: bool,
    /// The holder of its key, when a policy says who that is.
    subject: Option<Arc<Subject>>,
    link: Option<Link>,
}

/// The configured peers, the clients that introduced themselves, what each
/// client may do, and their links. Every change of a link is published to
/// its [`Links`].
#[derive(Debug)]
pub struct Admission {
    /// IDs no client may take: zero, this broker's, and the other brokers'.
    reserved: BTreeSet<NodeId>,
    peers: BTreeMap<NodeId, Peer>,
    links: Links,
    /// Most peers at once, configured ones included. Zero while only
    /// configured peers may connect.
    maximum: usize,
    /// Whom clients act for. Absent on a trusted transport.
    policy: Option<PolicyView>,
    /// When the log last told of a refused client.
    told: Cell<Option<Instant>>,
}

impl Admission {
    /// Only the peers in `access`. Refuses a duplicate, `local`, and zero.
    pub(super) fn new(local: NodeId, access: &[Access]) -> Result<Self, ServiceError> {
        let mut peers = BTreeMap::new();
        for &access in access {
            let peer = Peer {
                access,
                introduced: false,
                subject: None,
                link: None,
            };
            let invalid = access.peer == local || access.peer == NodeId::from_bytes([0; 16]);
            if invalid || peers.insert(access.peer, peer).is_some() {
                return Err(ServiceError::Access);
            }
        }
        let links = Links(Arc::new(LinkState {
            current: ArcSwap::from_pointee(peers.keys().map(|&peer| (peer, None)).collect()),
            changed: StateSignal::default(),
        }));
        Ok(Self {
            reserved: BTreeSet::from([local, NodeId::from_bytes([0; 16])]),
            peers,
            links,
            maximum: 0,
            policy: None,
            told: Cell::new(None),
        })
    }

    /// Also admit up to `maximum` clients that no configuration names, while
    /// all peers together stay within `limit`: those `policy` knows, or any
    /// without one. Once only.
    pub(super) fn introduce_clients(
        &mut self,
        maximum: usize,
        limit: usize,
        policy: Option<&SharedPolicy>,
    ) -> Result<(), ServiceError> {
        if maximum == 0 || self.maximum != 0 || maximum > limit.saturating_sub(self.peers.len()) {
            return Err(ServiceError::Access);
        }
        self.maximum = self.peers.len() + maximum;
        self.policy = policy.map(SharedPolicy::view);
        Ok(())
    }

    /// Take no client under the ID of one of `brokers`.
    pub(super) fn reserve(&mut self, brokers: impl IntoIterator<Item = NodeId>) {
        self.reserved.extend(brokers);
    }

    /// Whether clients that no configuration names may connect.
    pub(super) fn introduces(&self) -> bool {
        self.maximum != 0
    }

    /// Most peers that may be connected at once, clients before their HELLO
    /// included.
    pub fn capacity(&self) -> usize {
        self.maximum.max(self.peers.len())
    }

    /// Whether `peer` is known, or may introduce itself as a client.
    pub fn accepts(&self, peer: NodeId) -> bool {
        self.peers.contains_key(&peer)
            || (!self.reserved.contains(&peer)
                && (self.subject(peer)).is_ok_and(|subject| self.room(subject.as_deref())))
    }

    /// Input of `peer` was dropped, since its connection was not taken. Counts
    /// and logs that if there was no room for one more client.
    pub fn observe_refused(&self, peer: NodeId) {
        let known = self.peers.contains_key(&peer) || self.reserved.contains(&peer);
        let subject = (!known).then(|| self.subject(peer));
        if subject
            .is_some_and(|subject| subject.is_ok_and(|subject| !self.room(subject.as_deref())))
        {
            self.tell_refusal();
        }
    }

    /// Whether one more client that acts for `subject` may connect. The last
    /// places are kept for brokers and administrators, so principals cannot
    /// keep them from taking rights away.
    fn room(&self, subject: Option<&Subject>) -> bool {
        let kept = match subject {
            Some(Subject::Principal(_)) => (self.maximum / KEPT_SHARE).min(KEPT),
            Some(Subject::Broker(_) | Subject::Admin(_)) | None => 0,
        };
        self.peers.len() + kept < self.maximum
    }

    /// Count a client refused for want of room, and log it once a minute: a
    /// refused client tries again all the time.
    fn tell_refusal(&self) {
        crate::profiling::event(crate::profiling::Event::ClientLimitRefusal);
        let recent = |told: Instant| told.elapsed() < TELL_REFUSALS;
        if !self.told.get().is_some_and(recent) {
            self.told.set(Some(Instant::now()));
            let (taken, maximum) = (self.peers.len(), self.maximum);
            let message = format!("refuses clients: {taken} of {maximum} places are taken");
            crate::profiling::log(crate::profiling::Level::Warn, &message);
        }
    }

    /// Whom `peer` acts for. Fails for a node ID the policy does not know.
    fn subject(&self, peer: NodeId) -> Result<Option<Arc<Subject>>, ReceiveError> {
        let Some(policy) = &self.policy else {
            return Ok(None);
        };
        let subject = policy.applied().subject(peer);
        subject.cloned().map(Some).ok_or(ReceiveError::Peer)
    }

    /// Whether what `peer` may do depends on its rights.
    pub(super) fn restricts(&self, peer: NodeId) -> bool {
        let broker = |access: Access| access.kind == Kind::Broker;
        self.policy.is_some() && !self.access(peer).is_some_and(broker)
    }

    /// Whether `peer` has any of `rights` on `topic`. No client has one on a
    /// topic without a name here.
    pub(super) fn allows(&self, peer: NodeId, rights: &[TopicRight], topic: Option<&str>) -> bool {
        if !self.restricts(peer) {
            return true;
        }
        let state = self.peers.get(&peer);
        let subject = state.and_then(|state| state.subject.as_ref());
        subject.zip(topic).is_some_and(|(subject, topic)| {
            let mut rights = rights.iter();
            rights.any(|&right| subject.allows(right, topic))
        })
    }

    /// Whether `peer` may know of `topic`: it has any right on it.
    pub(super) fn knows(&self, peer: NodeId, topic: &str) -> bool {
        let any = [TopicRight::Read, TopicRight::Write, TopicRight::Manage];
        self.allows(peer, &any, Some(topic))
    }

    /// Whether [`Service::apply_policy`](super::Service::apply_policy) is due.
    pub fn policy_changed(&self) -> bool {
        self.policy.as_ref().is_some_and(PolicyView::stale)
    }

    /// Completes once [`Self::policy_changed`].
    pub fn policy_change(&self) -> impl Future<Output = ()> + use<> {
        let outdated = self.policy.as_ref().map(PolicyView::outdated);
        async move {
            match outdated {
                Some(outdated) => outdated.await,
                None => std::future::pending().await,
            }
        }
    }

    /// Take the newest policy over. Returns the clients whose subject is gone
    /// or changed in any way.
    pub(super) fn apply_policy(&mut self) -> Vec<NodeId> {
        let Some(policy) = &mut self.policy else {
            return Vec::new();
        };
        policy.apply();
        let policy = policy.applied();
        let clients = self.peers.iter().filter(|(_, state)| state.introduced);
        clients
            .filter(|(peer, state)| policy.subject(**peer) != state.subject.as_ref())
            .map(|(&peer, _)| peer)
            .collect()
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
            || self.reserved.contains(&peer)
        {
            return Err(ReceiveError::Peer);
        }
        let subject = self.subject(peer)?;
        if !self.room(subject.as_deref()) {
            // No reply route exists before admission; the client times out.
            self.tell_refusal();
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
            introduced: true,
            subject,
            link: None,
        };
        self.peers.insert(peer, state);
        Ok(access)
    }

    /// Whether `peer` was introduced by [`Self::admit`].
    pub(super) fn introduced(&self, peer: NodeId) -> bool {
        self.peers.get(&peer).is_some_and(|state| state.introduced)
    }

    /// Forget `peer`, which was introduced, and its link.
    pub(super) fn retire(&mut self, peer: NodeId) {
        if self.introduced(peer) {
            self.peers.remove(&peer);
            self.publish();
        }
    }

    /// Independently configured access, not a role claimed by a remote HELLO.
    pub fn access(&self, peer: NodeId) -> Option<Access> {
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
