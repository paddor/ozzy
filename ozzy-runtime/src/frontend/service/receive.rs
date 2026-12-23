//! Inbound frames: peer checks, decoding, and routing to shards.

use super::admission::validate_roles;
use super::{Binding, Link, ReceiveError, Service, routed};
use crate::frontend::{DataPressure, Kind, Rejection, Routed, RoutingError, rights};
use crate::peer_sessions::Established;
use crate::transport::Frames;
use bytes::Bytes;
use omq_tokio::Message;
use ozzy_proto::nack::{RetryClass, code};
use ozzy_proto::{EnvelopeLimits, NodeId, Opcode, Packet, decode_packet, handshake};

impl Service {
    /// Receive one PEER frame. Full admission returns pressure without a refusal.
    /// The transport owner restores its original frame to the same receive source.
    /// Retained bytes cover backing storage, not just visible payload length.
    pub fn receive(
        &mut self,
        message: Message,
        retained_bytes: usize,
    ) -> Result<Option<Routed>, ReceiveError> {
        if message.len() == 2 {
            return self.receive_compact(&message, retained_bytes);
        }
        let Some((route, frames)) = message.routed_packet() else {
            return Err(ReceiveError::Peer);
        };
        let peer = NodeId::from_bytes(route.try_into().map_err(|_| ReceiveError::Peer)?);
        let access = self.admission.access(peer);
        if access.is_none() && !self.admission.introduces() {
            return Err(ReceiveError::Peer);
        }
        let envelope = self.sessions.receive_limits(peer).envelope;
        let packet = decode_packet(&frames, envelope)?;
        if packet.envelope.opcode == Opcode::PreparePub {
            return Err(ReceiveError::Peer);
        }
        let access = match access {
            Some(access) => access,
            None => self.admission.admit(peer, packet, self.parameters)?,
        };
        match packet.envelope.opcode {
            Opcode::Hello | Opcode::Welcome => {
                self.receive_handshake(peer, access.kind, packet, envelope)?;
                return Ok(None);
            }
            Opcode::StateSnapshotRequest => {
                // The dispatcher answers this itself.
                self.dispatcher.control_reply_room(peer)?;
                match packet.metadata.first() {
                    Some(0) => self.receive_topic(peer, packet)?,
                    Some(1) => self.receive_watch(peer, packet)?,
                    _ => {
                        return Err(ReceiveError::Directory(
                            ozzy_proto::data::CodecError::Profile,
                        ));
                    }
                }
                return Ok(None);
            }
            Opcode::ClockSample => {
                self.receive_clock(peer, access.kind, packet, envelope)?;
                return Ok(None);
            }
            Opcode::Beat => {
                self.receive_beat(peer, access.kind, packet, envelope)?;
                return Ok(None);
            }
            Opcode::ReplicaState => self.bind_incoming_channel(peer, packet, envelope)?,
            _ => {}
        }
        let (binding, route) = self
            .dispatcher
            .route(peer, &message)
            .map_err(ReceiveError::Dispatch)?;
        if self.admission.restricts(peer) && self.refused(peer, packet, &route)? {
            return Ok(None);
        }
        self.dispatcher
            .enqueue(binding, route, message, retained_bytes)
            .map(Some)
            .map_err(|rejected| ReceiveError::Dispatch(rejected.reason))
    }

    /// Whether the client `peer` was told that it has no right to the command
    /// in `packet`, which goes to `route`.
    fn refused(
        &mut self,
        peer: NodeId,
        packet: Packet<'_>,
        route: &Routed,
    ) -> Result<bool, ReceiveError> {
        let topic = self.directory.topic(route.placement.group);
        let sufficient = rights::sufficient(packet, self.parameters.receive.envelope);
        if self.admission.allows(peer, sufficient, topic) {
            return Ok(false);
        }
        self.dispatcher.control_reply_room(peer)?;
        let (code, retry) = (code::UNAUTHORIZED, RetryClass::Permanent);
        self.reject(peer, packet.envelope, code, retry)?;
        Ok(true)
    }

    /// Install the negotiated link only after dispatcher and watch fencing.
    fn receive_handshake(
        &mut self,
        peer: NodeId,
        kind: Kind,
        packet: Packet<'_>,
        envelope: EnvelopeLimits,
    ) -> Result<(), ReceiveError> {
        let hello = handshake::decode(packet, envelope)?;
        validate_roles(kind, hello.parameters.roles)?;
        if packet.envelope.sender != peer {
            return Err(ReceiveError::Peer);
        }
        self.check_origin(peer, kind, (hello.origin, hello.replacement))?;
        let handled = self.sessions.receive(peer, packet)?;
        let link = match handled.replaced {
            Some(established) => {
                if kind == Kind::Broker {
                    self.sample_soon();
                }
                Some(self.establish(peer, kind, established)?)
            }
            None => None,
        };
        let reply = handled.reply.map(|reply| routed(peer, reply));
        if let Some(link) = link {
            self.handshakes.establish(peer, reply);
            self.admission.set_link(peer, Some(link));
        } else if let Some(reply) = reply {
            self.handshakes.keep(peer, reply);
        }
        Ok(())
    }

    /// Bind a replacement session in the dispatcher and watch registry. A
    /// refusal fences the session again.
    fn establish(
        &mut self,
        peer: NodeId,
        kind: Kind,
        established: Established,
    ) -> Result<Link, ReceiveError> {
        let binding = Binding {
            peer,
            kind,
            session: established.session,
        };
        if let Err(error) = self.dispatcher.bind(binding) {
            self.abandon(peer);
            self.handshakes.discard(peer);
            return Err(error.into());
        }
        if kind == Kind::Client
            && let Some(watches) = &mut self.directory.watches
            && let Err(error) = watches.bind(peer, binding.session)
        {
            self.abandon(peer);
            return Err(ReceiveError::Watch(error));
        }
        Ok(Link {
            binding,
            send: established.send,
            remote: established.remote,
        })
    }

    fn abandon(&mut self, peer: NodeId) {
        self.dispatcher.disconnect(peer);
        self.sessions.disconnect(peer);
        self.admission.set_link(peer, None);
    }

    /// Lossy group publication from an independently configured SUB connection.
    /// Full shard capacity discards this attempt; accepted-tail probes repair it.
    pub fn receive_publication(
        &mut self,
        publisher: NodeId,
        message: &Message,
        retained_bytes: usize,
    ) -> Result<Option<Routed>, ReceiveError> {
        let Some((route, frames)) = message.routed_packet() else {
            return Err(ReceiveError::Peer);
        };
        if self
            .admission
            .link(publisher)
            .is_none_or(|link| link.binding.kind != Kind::Broker)
        {
            return Err(ReceiveError::Peer);
        }
        let packet = decode_packet(&frames, self.dispatcher.routes.limits)?;
        let scope = ozzy_replication::wire::route(packet, self.dispatcher.routes.limits).map_err(
            |error| ReceiveError::Dispatch(Rejection::Routing(RoutingError::Broker(error))),
        )?;
        if packet.envelope.opcode != Opcode::PreparePub
            || route != scope.group_id.as_bytes()
            || packet.envelope.sender != publisher
        {
            return Err(ReceiveError::Peer);
        }
        let (_, packet_frames) = message.routed_packet_bytes().ok_or(ReceiveError::Peer)?;
        let normalized = Message::multipart(
            std::iter::once(Bytes::copy_from_slice(publisher.as_bytes())).chain(packet_frames),
        );
        self.dispatcher
            .dispatch_data(publisher, normalized, retained_bytes)
            .map(Some)
            .map_err(|rejected| {
                if matches!(rejected.reason, Rejection::Data(DataPressure::Full { .. })) {
                    crate::profiling::event(crate::profiling::Event::ReplicaPublicationQueueDrop);
                }
                ReceiveError::Dispatch(rejected.reason)
            })
    }
}
