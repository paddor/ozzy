//! Shared link negotiation, routing, and bounded transport progress.

use std::collections::BTreeMap;

use bytes::Bytes;
use omq_tokio::Message;
use ozzy_proto::{NodeId, data::DataLimits, handshake, nack};

use super::directory::{Directory, REPLY_RESERVE};
use super::{
    Binding, CatalogError, Dispatcher, Kind, LinkIds, LinkSessions, ReplyError, SetupError,
    SharedPolicy, TopicCatalog, WatchRegistry,
};
use crate::dispatch::Class;

mod admission;
mod beats;
mod clock;
mod directory;
mod handshakes;
mod links;
mod origins;
pub use admission::Admission;
pub use beats::{BeatTiming, Beats};
pub use clock::{ClockNow, ClockSampling, ClockStatus, ClockTrust};
use handshakes::Handshakes;
pub use links::{Access, Link, Links};
mod progress;
mod receive;

/// Dispatcher-thread service shared by broker transports and deterministic
/// harnesses. Owns no partition state or payload validation. Each authorized
/// peer has one replaceable handshake reply and independent bounded outboxes.
#[derive(Debug)]
pub struct Service {
    pub(super) dispatcher: Dispatcher,
    sessions: LinkSessions,
    parameters: handshake::Parameters,
    admission: Admission,
    /// The topic catalog and the partition watch registry.
    pub(super) directory: Directory,
    handshakes: Handshakes,
    pub(super) ports: super::port::Mailboxes,
    pub(super) publications: super::publication::Publications,
    /// One send-progress wait per refused destination class, kept across
    /// progress calls. Building OMQ waits is too costly to repeat each turn.
    pub(super) reply_waits: progress::ReplyWaits,
    /// Per shard and destination class, the lowest reply sequence refused for
    /// capacity and not yet re-admitted. Later sequences wait behind it.
    pub(super) refused_replies: BTreeMap<(u32, NodeId, Class), u64>,
    /// Sampling of this broker's clock against its peers, when it has peers.
    clock: Option<ClockSampling>,
    /// Beats to and from broker peers, when resting groups rely on them.
    beats: Option<beats::BeatSchedule>,
    /// The stores each broker peer must still serve, when that is checked.
    origins: Option<origins::Origins>,
}

impl Service {
    /// Construct on the dispatcher thread, before binding any peer. The fixed
    /// authorization table and dispatcher limits bound all link metadata.
    pub fn new(
        dispatcher: Dispatcher,
        parameters: handshake::Parameters,
        access: &[Access],
        ids: LinkIds,
    ) -> Result<Self, ServiceError> {
        Self::new_with_broker_limits(dispatcher, parameters, parameters.receive, access, ids)
    }

    /// Advertise canonical transfer bounds to independently configured brokers.
    /// Clients retain the default native record profile. Record bounds carry
    /// neither broker authorization nor partition authority.
    pub fn new_with_broker_limits(
        dispatcher: Dispatcher,
        parameters: handshake::Parameters,
        broker_receive: DataLimits,
        access: &[Access],
        ids: LinkIds,
    ) -> Result<Self, ServiceError> {
        if !dispatcher.peers.is_empty() || access.len() > dispatcher.limits.peers {
            return Err(ServiceError::Access);
        }
        let admission = Admission::new(dispatcher.local, access)?;
        let profiles = access
            .iter()
            .filter(|access| access.kind == Kind::Broker && broker_receive != parameters.receive)
            .map(|access| (access.peer, broker_receive))
            .collect::<Vec<_>>();
        let sessions = LinkSessions::with_ids(
            dispatcher.local,
            parameters,
            0,
            dispatcher.limits.peers,
            ids,
        )?
        .with_receive_profiles(&profiles)?;
        Ok(Self {
            dispatcher,
            sessions,
            parameters,
            admission,
            directory: Directory::default(),
            handshakes: Handshakes::default(),
            ports: super::port::Mailboxes::default(),
            reply_waits: progress::ReplyWaits::default(),
            refused_replies: BTreeMap::new(),
            publications: super::publication::Publications::default(),
            clock: None,
            beats: None,
            origins: None,
        })
    }

    /// Read-only observations for every application shard and service.
    pub fn links(&self) -> Links {
        self.admission.links().clone()
    }

    /// Local identity of the single bound broker socket.
    pub fn local(&self) -> NodeId {
        self.dispatcher.local
    }

    /// Who may connect, and as what.
    pub fn admission(&self) -> &Admission {
        &self.admission
    }

    /// Allow additional client identities. They get only client access; broker
    /// access still comes from the configured authorization table. Without a
    /// `policy` the transport is trusted, any node ID may connect, and every
    /// client may do everything. With one, a node ID names the holder of a key,
    /// which the transport must have verified, and each command needs a right.
    ///
    /// Configure before starting negotiation. The transport owner completes
    /// already dequeued input before observing client retirement and relies on
    /// OMQ generation fencing for queued and restored input.
    /// The limit bounds concurrently retained client metadata, not lifetime churn.
    pub fn with_clients(
        mut self,
        maximum: usize,
        policy: Option<&SharedPolicy>,
    ) -> Result<Self, ServiceError> {
        if !self.dispatcher.peers.is_empty() || !self.handshakes.is_idle() {
            return Err(ServiceError::Access);
        }
        let limit = self.dispatcher.limits.peers;
        self.admission.introduce_clients(maximum, limit, policy)?;
        Ok(self)
    }

    /// Apply the newest policy. Retires and returns the clients whose rights
    /// are not what they were. The transport owner closes their connections;
    /// whoever is still known may connect again.
    pub fn apply_policy(&mut self) -> Vec<NodeId> {
        let changed = self.admission.apply_policy();
        for &peer in &changed {
            self.retire_transport_client(peer);
        }
        changed
    }

    /// Reclaim a dynamically admitted client after control retirement. The owner
    /// must complete already dequeued input before observing retirement, then
    /// rely on OMQ generation fencing for queued and restored input, including
    /// HELLO. Configured clients and broker membership are never removed.
    pub fn retire_transport_client(&mut self, peer: NodeId) -> bool {
        if !self.admission.introduced(peer) {
            return false;
        }
        if let Some(link) = self.admission.link(peer) {
            self.disconnect(link.binding);
        }
        self.dispatcher.disconnect(peer);
        self.sessions.retire(peer);
        self.handshakes.forget(peer);
        self.admission.retire(peer);
        true
    }

    /// Install configured routing interests before accepting connections.
    /// The maximum snapshot must fit one reserved control reply; larger topic
    /// sets use multiple bounded registrations. No partition actor moves here.
    pub fn install_watches(&mut self, watches: WatchRegistry) -> Result<(), ServiceError> {
        let limits = watches.limits();
        let maximum = ozzy_proto::directory::Limits::default()
            .maximum_snapshot_bytes(limits.interests_per_registration)
            .and_then(|size| size.checked_add(REPLY_RESERVE));
        if self.directory.watches.is_some()
            || self.admission.has_links()
            || limits.peers < self.admission.clients()
            || maximum
                .is_none_or(|size| size > self.dispatcher.limits.replies.control.message_bytes)
        {
            return Err(ServiceError::Watch);
        }
        self.directory.watches = Some(watches);
        self.parameters.capabilities |= handshake::OWNER_ROUTING;
        Ok(())
    }

    /// Install checked topic identity before client links are established.
    /// One partition plus explicit broker endpoints must fit a control reply.
    pub fn install_catalog(&mut self, catalog: TopicCatalog) -> Result<(), ServiceError> {
        if self.directory.catalog.is_some()
            || self.admission.has_links()
            || catalog
                .largest_single_bytes()
                .checked_add(REPLY_RESERVE)
                .is_none_or(|bytes| bytes > self.dispatcher.limits.replies.control.message_bytes)
        {
            return Err(ServiceError::Catalog);
        }
        self.directory.catalog = Some(catalog);
        let reply_bytes = self.dispatcher.limits.replies.control.message_bytes;
        self.directory.page_bytes = reply_bytes.saturating_sub(REPLY_RESERVE);
        Ok(())
    }

    /// Begin a fresh attempt, or retry an unfinished one. Starting after a live
    /// session fences its replies and shard observation immediately.
    /// No connection to another broker is required to finish this negotiation.
    pub fn start(&mut self, peer: NodeId) -> Result<(), ServiceError> {
        self.admission.access(peer).ok_or(ServiceError::Access)?;
        if let (Some(watches), Some(link)) =
            (&mut self.directory.watches, self.admission.link(peer))
        {
            watches.disconnect(peer, link.binding.session);
        }
        let frames = self.sessions.start(peer)?;
        self.dispatcher.disconnect(peer);
        self.handshakes.start(peer, routed(peer, frames));
        self.admission.set_link(peer, None);
        Ok(())
    }

    /// Timer-driven retry of an initiated, unfinished attempt. This preserves
    /// its HELLO identity and never renegotiates a healthy link.
    pub fn retry(&mut self, peer: NodeId) -> Result<(), ServiceError> {
        self.admission.access(peer).ok_or(ServiceError::Access)?;
        if self.retrying(peer) {
            self.start(peer)?;
        }
        Ok(())
    }

    /// Whether `peer` has an initiated, unfinished attempt for [`Self::retry`].
    pub fn retrying(&self, peer: NodeId) -> bool {
        self.handshakes.initiated(peer) && self.sessions.session(peer).is_none()
    }

    /// Fence an independently observed disconnect. A late disconnect cannot
    /// invalidate a replacement session. Reconnect requires an explicit start
    /// or a fresh remote HELLO; old queued frames remain charged until released.
    pub fn disconnect(&mut self, binding: Binding) -> bool {
        let current = self.admission.link(binding.peer);
        if current.map(|link| link.binding) != Some(binding) {
            return false;
        }
        self.dispatcher.disconnect(binding.peer);
        if let Some(watches) = &mut self.directory.watches {
            watches.disconnect(binding.peer, binding.session);
        }
        self.sessions.disconnect(binding.peer);
        self.handshakes.forget(binding.peer);
        self.admission.set_link(binding.peer, None);
        true
    }

    /// Broker-local maximum native framing, independent of remote negotiation.
    pub fn envelope_limits(&self) -> ozzy_proto::EnvelopeLimits {
        self.dispatcher.routes.limits
    }

    /// Completes once `room` changed after `generation`, without holding the
    /// service across the wait. `None` for an unknown shard lane.
    pub fn room_changed_after(
        &self,
        room: Room,
        generation: u64,
    ) -> Option<impl std::future::Future<Output = ()> + use<>> {
        match room {
            Room::Lane(shard, kind, class) => self
                .dispatcher
                .data_space_changed_after(shard, kind, class, generation)
                .map(futures::future::Either::Left),
            Room::Replies(_) => Some(futures::future::Either::Right(
                self.dispatcher.reply_space_changed_after(generation),
            )),
        }
    }
}

/// What a refused admission waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Room {
    /// Space in one shard's producer lane, after `DataPressure::Full`.
    Lane(u32, Kind, Class),
    /// Space in one peer's control queue for a reply the dispatcher answers
    /// itself, after `ReceiveError::ReplyFull`. Keyed by peer, so a stalled
    /// peer holds back only its own requests.
    Replies(NodeId),
}

impl Drop for Service {
    /// Holders of [`Links`] may outlive the service: they see every link
    /// gone.
    fn drop(&mut self) {
        for peer in self.admission.peers() {
            self.dispatcher.disconnect(peer);
        }
        self.admission.close_links();
    }
}

/// Destination identity in a routed message's first frame.
pub(super) fn route_peer(message: &Message) -> Option<NodeId> {
    Some(NodeId::from_bytes(message.part_slice(0)?.try_into().ok()?))
}

fn routed(peer: NodeId, frames: Vec<Bytes>) -> Message {
    Message::with_prefix(
        Bytes::copy_from_slice(peer.as_bytes()),
        Message::multipart(frames),
    )
}

/// Invalid setup or failed local negotiation operation.
#[derive(Debug, thiserror::Error)]
pub enum ServiceError {
    /// Duplicate, foreign, excessive, or invalid authorized identities.
    #[error("invalid frontend authorized peers")]
    Access,
    /// Topic metadata cannot fit one reserved control reply or was installed late.
    #[error("invalid frontend topic catalog setup")]
    Catalog,
    /// Watch table cannot fit the authorized clients or one bounded reply.
    #[error("invalid frontend routing watch setup")]
    Watch,
    /// Profile or session ID source failure.
    #[error(transparent)]
    Session(#[from] crate::Error),
}

/// Unaccepted input. A malformed peer or full queue need not stop healthy
/// destinations. Setup failures and dispatch accounting invariants are fatal.
#[derive(Debug, thiserror::Error)]
pub enum ReceiveError {
    /// Unknown transport identity or invalid routed frame count.
    #[error("unknown or invalid frontend transport peer")]
    Peer,
    /// Claimed roles conflict with the independent authorization table.
    #[error("handshake role differs from authorized frontend profile")]
    Role,
    /// Native framing is malformed or exceeds local receive limits.
    #[error(transparent)]
    Envelope(#[from] ozzy_proto::EnvelopeError),
    /// Invalid HELLO/WELCOME properties.
    #[error(transparent)]
    Handshake(#[from] handshake::HandshakeError),
    /// Invalid routing-interest command metadata.
    #[error(transparent)]
    Directory(#[from] ozzy_proto::data::CodecError),
    /// Negative directory reply could not fit negotiated bounds.
    #[error(transparent)]
    Nack(#[from] nack::NackError),
    /// Requested topic or page is unavailable under the checked deployment.
    #[error(transparent)]
    Catalog(#[from] CatalogError),
    /// Routing-interest registration, identity, or session refused.
    #[error(transparent)]
    Watch(#[from] super::WatchError),
    /// Local reply configuration cannot hold the generated snapshot.
    #[error(transparent)]
    DirectoryReply(ReplyError),
    /// Session negotiation failed before dispatch admission.
    #[error(transparent)]
    Session(#[from] crate::Error),
    /// Fatal failure installing newly negotiated routing state.
    #[error(transparent)]
    Setup(#[from] SetupError),
    /// A broker named no origin of its stores, or not the one it had.
    #[error("broker peer does not serve the stores it had")]
    Origin,
    /// Routing or bounded shard admission refused the packet.
    #[error(transparent)]
    Dispatch(super::Rejection),
    /// The peer's control replies fill its queue, so the dispatcher cannot
    /// answer this request now. Hold it until [`Service::room_changed_after`]
    /// [`Room::Replies`] passes this generation.
    #[error("peer control reply queue is full")]
    ReplyFull {
        /// Peer whose control queue is full.
        peer: NodeId,
        /// Reply-space generation observed before the refusal.
        generation: u64,
    },
}

#[cfg(test)]
pub(super) mod tests;
