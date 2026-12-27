//! A replica group's peer links: each voter's binding, the wire limits, the
//! encode scratch buffer, and the outbox. The normal and the recovering actor
//! both send and receive through one.

use super::{
    ActorConfig, ActorError, Bytes, Configuration, Message, NodeId, PeerBinding, WireLimits,
    voter_slot, wire,
};
use crate::replica_transport::{EnqueueError, ReplicaOutbox, SendClass};
use crate::transport::Frames;
use ozzy_proto::GroupId;
use ozzy_replication::flow::ReceiveEpoch;
use ozzy_replication::recovery::RecoveryError;

#[derive(Debug)]
pub(super) struct Link {
    /// The live binding of each peer voter, by voter slot.
    pub(super) bindings: [Option<PeerBinding>; 3],
    pub(super) wire_limits: WireLimits,
    /// Encode scratch. A queued message copies its metadata out first.
    pub(super) metadata: Vec<u8>,
    pub(super) outbox: ReplicaOutbox,
}

impl Link {
    /// Links to every peer voter `config` gives a session. Bindings carry
    /// `receive_epoch` when given.
    pub(super) fn new(
        configuration: Configuration,
        local: NodeId,
        config: &ActorConfig,
        receive_epoch: Option<ReceiveEpoch>,
        wire_limits: WireLimits,
    ) -> Result<Self, ActorError> {
        let outbox = ReplicaOutbox::new(configuration, local, config.control, config.data)?;
        Ok(Self {
            bindings: peer_bindings(configuration, local, config, receive_epoch)?,
            wire_limits,
            metadata: vec![0; wire_limits.envelope.max_metadata_bytes],
            outbox,
        })
    }

    /// The voter slot, binding, and frames of a packet from a bound voter of
    /// `configuration`.
    pub(super) fn route<'a>(
        &self,
        configuration: Configuration,
        message: &'a Message,
    ) -> Option<(usize, PeerBinding, [&'a [u8]; 3])> {
        let (route, frames) = message.routed_packet()?;
        let index = configuration
            .voters()
            .iter()
            .position(|voter| voter.as_bytes() == route)?;
        Some((index, self.bindings[index]?, frames))
    }

    /// The voter slot and state of a compact packet for `group` from a bound
    /// voter of `configuration`.
    pub(super) fn route_compact(
        &self,
        configuration: Configuration,
        group: GroupId,
        [peer, named, state]: [&[u8]; 3],
    ) -> Option<(usize, wire::CompactState)> {
        let peer = NodeId::from_bytes(peer.try_into().ok()?);
        let voter = voter_slot(configuration, peer)?;
        self.bindings[voter]?;
        let state = wire::CompactState::decode(state).ok()?;
        (named == group.as_bytes()).then_some((voter, state))
    }

    /// Queue one outgoing message. A full queue drops it: the protocol
    /// retains and retries its evidence.
    pub(super) fn offer(
        &mut self,
        to: NodeId,
        class: SendClass,
        message: Message,
    ) -> Result<(), ActorError> {
        match self.outbox.try_enqueue(to, class, message) {
            Ok(()) | Err((EnqueueError::Full, _)) => Ok(()),
            Err((error, _)) => Err(ActorError::Enqueue(error)),
        }
    }

    /// Queue a control packet without payload whose metadata `encoded` left
    /// in the scratch buffer.
    pub(super) fn offer_control(
        &mut self,
        to: NodeId,
        class: SendClass,
        encoded: wire::ControlEncoding,
    ) -> Result<(), ActorError> {
        let message = Message::multipart([
            Bytes::copy_from_slice(&encoded.header),
            Bytes::copy_from_slice(&self.metadata[..encoded.metadata_bytes]),
            Bytes::new(),
        ]);
        self.offer(to, class, message)
    }

    /// Ask the source of `request` for a range of its checkpoint, if there is
    /// a link to it.
    pub(super) fn ask_checkpoint(
        &mut self,
        configuration: Configuration,
        local: NodeId,
        config: &ActorConfig,
        request: wire::CheckpointRequest,
    ) -> Result<(), ActorError> {
        let source = request.source.voter;
        let index = voter_slot(configuration, source).ok_or(RecoveryError::InvalidResponse)?;
        if self.bindings[index].is_none() {
            return Ok(());
        }
        let encoded = wire::encode_checkpoint(
            local,
            config.sessions[index],
            wire::CheckpointMessage::Request(request),
            &mut self.metadata,
            self.wire_limits,
        )?;
        self.offer_control(source, SendClass::Control, encoded)
    }

    /// Drop everything queued for `peer`.
    pub(super) fn discard(&mut self, peer: NodeId) {
        for class in [
            SendClass::Control,
            SendClass::Data,
            SendClass::Receipt,
            SendClass::Exchange,
        ] {
            self.outbox.discard(peer, class);
        }
    }
}

/// Sessions bound to each configured peer voter, by voter slot.
fn peer_bindings(
    configuration: Configuration,
    local: NodeId,
    config: &ActorConfig,
    receive_epoch: Option<ReceiveEpoch>,
) -> Result<[Option<PeerBinding>; 3], ActorError> {
    let mut bindings = [None; 3];
    for (index, &peer) in configuration.voters().iter().enumerate() {
        if peer != local && config.sessions[index].as_bytes() != &[0; 16] {
            let binding = PeerBinding::new(configuration, peer, config.sessions[index])?;
            bindings[index] = Some(match receive_epoch {
                Some(epoch) => binding.with_receive_epoch(epoch),
                None => binding,
            });
        }
    }
    Ok(bindings)
}
