//! One PEER receive owner: lifecycle fences, admission, and bounded retry turns.

mod connections;

use super::{FollowerRoutes, StartupError, error, failure, fatal};
use crate::frontend::Arrivals;
use connections::Connections;
use futures::{StreamExt, stream::FuturesUnordered};
use omq_tokio::{IdentitySocket, Message, ReceiveLane, ReceiveReceipt};
use ozzy_proto::{NodeId, Opcode};
use ozzy_runtime::frontend::{
    BufferError, DataPressure, ReceiveBuffers, ReceiveError, Rejection, Room, Service,
};
use ozzy_runtime::transport::Frames;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    pin::Pin,
};

/// What a paused source waits for.
type Lane = Room;
type LaneWake = Pin<Box<dyn Future<Output = Lane>>>;
pub(super) const TURN_MESSAGES: usize = 16;
pub(super) const TURN_BYTES: usize = 2 * 1024 * 1024;

/// Who connects to a PEER socket, and what may come over it.
#[derive(Clone, Copy)]
pub(super) enum Source<'a> {
    /// Clients, with everything but APPENDs.
    Control,
    /// Clients, with APPENDs.
    Bulk,
    /// The other brokers: each with one connection for control, whose session
    /// its repair connections share.
    Brokers {
        routes: &'a FollowerRoutes,
        /// Broker peers whose traffic this simulated broker drops.
        #[cfg(feature = "simulation")]
        cut: &'a crate::serving::CutPeers,
    },
}

impl Source<'_> {
    /// Whether `peer` names a repair connection.
    fn repairs(self, peer: NodeId) -> bool {
        match self {
            Self::Brokers { routes, .. } => routes.incoming.contains_key(&peer),
            Self::Control | Self::Bulk => false,
        }
    }
}

pub(super) struct Ingress<'a> {
    pub(super) socket: &'a IdentitySocket,
    source: Source<'a>,
    shutdown: &'a crate::signal::CloseSignal,
    /// Receive backing and bounds of all inbound messages.
    pub(super) buffers: &'a ReceiveBuffers,
    /// Connection generation the tracked set reflects; `None` before the
    /// first snapshot.
    seen: Option<u64>,
    connections: Connections,
    /// Where to record this socket's connections.
    pub(super) arrivals: Option<&'a Arrivals>,
    pub(super) paused: PausedSources,
}

impl<'a> Ingress<'a> {
    pub(super) fn new(
        socket: &'a IdentitySocket,
        source: Source<'a>,
        shutdown: &'a crate::signal::CloseSignal,
        buffers: &'a ReceiveBuffers,
    ) -> Self {
        Self {
            socket,
            source,
            shutdown,
            buffers,
            seen: None,
            connections: Connections::default(),
            arrivals: None,
            paused: PausedSources::default(),
        }
    }

    /// Completes once [`Self::prepare`] has connections to track or retire.
    pub(super) fn changed(&self) -> impl Future<Output = Result<(), StartupError>> + use<'a> {
        let (socket, seen) = (self.socket, self.seen.unwrap_or_default());
        async move {
            let changed = socket.connections_changed(seen).await;
            changed.map(drop).map_err(failure)
        }
    }

    /// Bring the tracked connections up to the socket's ready set when it
    /// changed. A connection's input becomes readable only after the set
    /// changes for it; input from one that became ready after this snapshot
    /// is refused until the next turn tracks it, and its sender retries.
    pub(super) async fn prepare(&mut self, service: &mut Service) -> Result<(), StartupError> {
        let generation = self.socket.connections_generation();
        if self.seen == Some(generation) {
            return Ok(());
        }
        // The generation precedes the snapshot it describes, so a change
        // between the two wakes the next turn.
        self.seen = Some(generation);
        let connections = self.socket.connections().await.map_err(failure)?;
        if let Some(arrivals) = self.arrivals {
            arrivals.update(&connections);
        }
        let live = ozzy_runtime::transport::live_peers(connections);
        let gone: Vec<_> = (self.connections.map.iter())
            .filter(|&(peer, connection)| live.get(peer) != Some(connection))
            .map(|(&peer, &connection)| (peer, connection))
            .collect();
        for link in gone {
            self.connections.apply(link, false, service, self.source)?;
        }
        for link in live {
            if self.connections.map.get(&link.0) != Some(&link.1) {
                self.connections.apply(link, true, service, self.source)?;
            }
        }
        Ok(())
    }

    /// Close the connections of `changed`, whose rights changed, and look at
    /// all others again: a peer nobody knew may be known now.
    pub(super) async fn recheck(&mut self, changed: &[NodeId]) -> Result<(), StartupError> {
        for peer in changed {
            if let Some(connection) = self.connections.map.remove(peer) {
                match self.socket.disconnect_peer(connection).await {
                    // It may have gone by itself.
                    Ok(()) | Err(omq_tokio::Error::Unroutable) => {}
                    Err(error) => return Err(failure(error)),
                }
            }
        }
        self.seen = None;
        Ok(())
    }

    /// Take in a received message, and what waits behind it up to one turn.
    /// Changed connections or rights end a turn: they come before input.
    pub(super) async fn receive(
        &mut self,
        service: &mut Service,
        received: (ReceiveReceipt, Message),
    ) -> Result<(), StartupError> {
        let mut next = Some(received);
        let (mut messages, mut bytes) = (0, 0usize);
        while let Some((receipt, body)) = next.take() {
            messages += 1;
            bytes = bytes.saturating_add(body.max_message_size_len());
            self.take_in(service, receipt, body).await?;
            if messages < TURN_MESSAGES && bytes < TURN_BYTES && self.current(service) {
                next = match self.socket.try_recv_with_receipt(None) {
                    Ok(received) => Some(received),
                    // The next wait for input reports a closed socket.
                    Err(omq_tokio::Error::WouldBlock | omq_tokio::Error::Closed) => None,
                    Err(error) => return Err(failure(error)),
                };
            }
        }
        Ok(())
    }

    /// Whether the tracked connections and their rights are the latest.
    fn current(&self, service: &Service) -> bool {
        self.seen == Some(self.socket.connections_generation())
            && !service.admission().policy_changed()
    }

    async fn take_in(
        &mut self,
        service: &mut Service,
        receipt: ReceiveReceipt,
        body: Message,
    ) -> Result<(), StartupError> {
        ozzy_runtime::profiling::event(ozzy_runtime::profiling::Event::DispatcherReceived);
        // Input of a connection that became ready after the last snapshot:
        // track it first. Admission still refuses any older connection.
        if source(&receipt)
            .is_some_and(|(peer, connection)| !self.connections.tracks(peer, connection))
            && self.seen != Some(self.socket.connections_generation())
        {
            self.prepare(service).await?;
        }
        if let Some(pressure) = self.admit(service, receipt, body)? {
            self.paused.hold(service, pressure)?;
        }
        Ok(())
    }

    fn admit(
        &mut self,
        service: &mut Service,
        receipt: ReceiveReceipt,
        body: Message,
    ) -> Result<Option<Pressure>, StartupError> {
        // A peer whose routing identity is no node ID loses its input; it
        // must not end the dispatcher. Retain the original receive body for
        // exact-source restoration on Full.
        let Some(identity) = receipt
            .identity_bytes()
            .and_then(ozzy_runtime::transport::native_peer_identity)
        else {
            return Ok(None);
        };
        let message = Message::with_prefix(identity, body.clone());
        // Only the tracked connection of a peer is admitted, so an old body
        // cannot cross client retirement into a reused slot. Admission itself
        // contains no await or lifecycle observation. OMQ delivers what an old
        // connection left unread as that connection's, and rejects restoration
        // to a retired source.
        let Some((peer, connection)) = source(&receipt).filter(|_| receipt.lane().is_some()) else {
            return Ok(None);
        };
        if !self.connections.tracks(peer, connection) {
            if matches!(self.source, Source::Control) {
                service.admission().observe_refused(peer);
            }
            return Ok(None);
        }
        let (message, retained) = match self.buffers.prepare_borrowed(&message) {
            Ok(input) => input,
            Err(BufferError::Frames) => return Ok(None),
            Err(error) => return Err(failure(error)),
        };
        let Some(message) = self.route(service, message)? else {
            return Ok(None);
        };
        match service.receive(message, retained) {
            Err(ReceiveError::Dispatch(Rejection::Data(DataPressure::Full {
                shard,
                kind,
                class,
                generation,
            }))) => self.restore(receipt, body, Room::Lane(shard, kind, class), generation),
            Err(ReceiveError::ReplyFull { peer, generation }) => {
                self.restore(receipt, body, Room::Replies(peer), generation)
            }
            Err(ReceiveError::Dispatch(Rejection::Data(DataPressure::Closed)))
                if self.shutdown.is_closed() =>
            {
                Ok(None)
            }
            Err(error) if fatal(&error) => Err(failure(error)),
            Err(_) => {
                ozzy_runtime::profiling::event(
                    ozzy_runtime::profiling::Event::DispatcherInputDropped,
                );
                Ok(None)
            }
            Ok(_) => Ok(None),
        }
    }

    /// Return a refused body to its source, which stays paused until `lane`
    /// moves past `generation`.
    fn restore(
        &mut self,
        receipt: ReceiveReceipt,
        body: Message,
        lane: Lane,
        generation: u64,
    ) -> Result<Option<Pressure>, StartupError> {
        let source = receipt
            .lane()
            .cloned()
            .ok_or_else(|| error("PEER receive lacks a source"))?;
        ozzy_runtime::profiling::event(ozzy_runtime::profiling::Event::DispatcherInputPaused);
        match self.socket.unshift(receipt, body) {
            Ok(()) => Ok(Some(Pressure {
                lane,
                generation,
                source,
            })),
            Err(error) if matches!(error.error, omq_tokio::Error::Closed) => Ok(None),
            Err(error) => Err(failure(error)),
        }
    }

    /// Whether the traffic of broker `peer` still arrives. A simulated network
    /// partition drops that of the peers it cut.
    #[cfg(feature = "simulation")]
    pub(super) fn hears(&self, peer: NodeId) -> bool {
        match self.source {
            Source::Brokers { cut, .. } => cut.hears(peer),
            Source::Control | Source::Bulk => true,
        }
    }

    #[cfg(not(feature = "simulation"))]
    #[expect(clippy::unused_self, reason = "the simulated build checks partitions")]
    pub(super) const fn hears(&self, _peer: NodeId) -> bool {
        true
    }

    /// The message with its logical sender first, if it may come over the
    /// connection it came over.
    fn route(&self, service: &Service, message: Message) -> Result<Option<Message>, StartupError> {
        let bulk = match self.source {
            Source::Control => false,
            Source::Bulk => true,
            Source::Brokers { routes, .. } => return self.route_broker(service, routes, message),
        };
        let Some((_, frames)) = message.routed_packet() else {
            return Ok(None);
        };
        let packet = ozzy_proto::decode_packet(&frames, service.envelope_limits());
        let allowed = packet.is_ok_and(|packet| (packet.envelope.opcode == Opcode::Append) == bulk);
        Ok(allowed.then_some(message))
    }

    /// Repair comes over a repair connection of its sender, for a partition
    /// here, and everything else over the connection that has the session.
    fn route_broker(
        &self,
        service: &Service,
        routes: &FollowerRoutes,
        mut message: Message,
    ) -> Result<Option<Message>, StartupError> {
        let physical = message.part_slice(0).and_then(|part| part.try_into().ok());
        let physical = physical.map(NodeId::from_bytes);
        let physical = physical.ok_or_else(|| error("invalid physical identity"))?;
        let Some((_, frames)) = message.routed_packet() else {
            return Ok(None);
        };
        let limits = service.envelope_limits();
        let Ok(packet) = ozzy_proto::decode_packet(&frames, limits) else {
            return Ok(None);
        };
        let repair = matches!(
            packet.envelope.opcode,
            Opcode::PrepareFlow | Opcode::Ops | Opcode::SnapshotChunk
        );
        let sender = routes.incoming.get(&physical).map(|&(broker, _)| broker);
        if repair != sender.is_some() || !self.hears(sender.unwrap_or(physical)) {
            return Ok(None);
        }
        let Some(broker) = sender else {
            return Ok(Some(message));
        };
        let local = ozzy_replication::wire::route(packet, limits)
            .is_ok_and(|scope| routes.local_shard(scope.group_id).is_some());
        if packet.envelope.sender != broker || !local {
            return Ok(None);
        }
        message.pop_front_payload();
        let broker = bytes::Bytes::copy_from_slice(broker.as_bytes());
        Ok(Some(Message::with_prefix(broker, message)))
    }

    pub(super) fn retry(&mut self, lane: Lane, service: &mut Service) -> Result<(), StartupError> {
        self.paused.waiting.remove(&lane);
        let mut sources = self.paused.sources.remove(&lane).unwrap_or_default();
        let mut bytes = 0usize;
        for _ in 0..TURN_MESSAGES {
            if bytes >= TURN_BYTES {
                break;
            }
            let Some(source) = sources.pop_front() else {
                return Ok(());
            };
            ozzy_runtime::profiling::event(ozzy_runtime::profiling::Event::DispatcherInputRetry);
            let (receipt, body) = match self.socket.try_recv_with_receipt(Some(&source)) {
                Ok(received) => received,
                Err(omq_tokio::Error::Closed | omq_tokio::Error::WouldBlock) => continue,
                Err(error) => return Err(failure(error)),
            };
            bytes = bytes.saturating_add(body.max_message_size_len());
            if let Some(pressure) = self.admit(service, receipt, body)? {
                if pressure.lane == lane {
                    sources.push_back(source);
                    self.paused.sources.insert(lane, sources);
                    self.paused
                        .wait_for_space(service, lane, pressure.generation)?;
                    return Ok(());
                }
                self.paused.hold(service, pressure)?;
            }
        }
        if !sources.is_empty() {
            self.paused.sources.insert(lane, sources);
            self.paused.reschedule(lane);
        }
        Ok(())
    }
}

/// The peer and connection a PEER body arrived on.
fn source(receipt: &ReceiveReceipt) -> Option<(NodeId, u64)> {
    let identity = receipt.peer_identity()?;
    let peer = ozzy_runtime::transport::decode_peer_identity(receipt.identity()?)?;
    Some((peer, identity.peer_info().connection_id))
}

struct Pressure {
    lane: Lane,
    generation: u64,
    source: ReceiveLane,
}

#[derive(Default)]
pub(super) struct PausedSources {
    sources: BTreeMap<Lane, VecDeque<ReceiveLane>>,
    waiting: BTreeSet<Lane>,
    wakes: FuturesUnordered<LaneWake>,
}

impl PausedSources {
    pub(super) async fn writable(&mut self) -> Option<Lane> {
        self.wakes.next().await
    }

    fn hold(&mut self, service: &Service, pressure: Pressure) -> Result<(), StartupError> {
        self.sources
            .entry(pressure.lane)
            .or_default()
            .push_back(pressure.source);
        self.wait_for_space(service, pressure.lane, pressure.generation)
    }
    fn wait_for_space(
        &mut self,
        service: &Service,
        lane: Lane,
        generation: u64,
    ) -> Result<(), StartupError> {
        if self.waiting.insert(lane) {
            let changed = service
                .room_changed_after(lane, generation)
                .ok_or_else(|| error("missing data shard queue"))?;
            self.wakes.push(Box::pin(async move {
                changed.await;
                lane
            }));
        }
        Ok(())
    }
    fn reschedule(&mut self, lane: Lane) {
        if self.waiting.insert(lane) {
            self.wakes.push(Box::pin(std::future::ready(lane)));
        }
    }
}

#[cfg(test)]
mod tests;
