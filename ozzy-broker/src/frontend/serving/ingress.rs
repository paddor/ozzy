//! One PEER receive owner: lifecycle fences, admission, and bounded retry turns.

mod connections;
mod links;

use super::{FollowerRoutes, Serving, StartupError, error, failure, fatal};
use crate::frontend::Arrivals;
use connections::Connections;
use futures::{StreamExt, stream::FuturesUnordered};
use links::BrokerLinks;
use omq_tokio::{IdentitySocket, Message, ReceiveLane, ReceiveReceipt};
use ozzy_proto::{NodeId, Opcode};
use ozzy_runtime::frontend::{
    BufferError, DataPressure, Kind, ReceiveError, Rejection, Room, Service,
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

pub(super) struct Ingress<'a> {
    pub(super) socket: &'a IdentitySocket,
    shutdown: &'a crate::signal::CloseSignal,
    serving: Serving<'a>,
    /// Connection generation the tracked set reflects; `None` before the
    /// first snapshot.
    pub(super) seen: Option<u64>,
    connections: Connections,
    links: BrokerLinks,
    /// Where to record this socket's connections.
    pub(super) arrivals: Option<&'a Arrivals>,
    pub(super) paused: PausedSources,
    bulk: bool,
}

impl<'a> Ingress<'a> {
    pub(super) fn new(
        socket: &'a IdentitySocket,
        bulk: bool,
        shutdown: &'a crate::signal::CloseSignal,
        serving: Serving<'a>,
    ) -> Self {
        Self {
            socket,
            shutdown,
            serving,
            seen: None,
            connections: Connections::new(!bulk),
            links: BrokerLinks::default(),
            arrivals: None,
            paused: PausedSources::default(),
            bulk,
        }
    }

    fn follower_routes(&self) -> &'a FollowerRoutes {
        &self.serving.followers.routes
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
        let routes = self.follower_routes();
        let gone: Vec<_> = (self.connections.map.iter())
            .filter(|&(peer, connection)| live.get(peer) != Some(connection))
            .map(|(&peer, &connection)| (peer, connection))
            .collect();
        for link in gone {
            self.connections.apply(link, false, service, routes)?;
        }
        for link in live {
            if self.connections.map.get(&link.0) != Some(&link.1) {
                self.connections.apply(link, true, service, routes)?;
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
    /// Then the other brokers get turns of their own. Changed connections or
    /// rights end a turn: they come before input.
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
        self.receive_links(service).await
    }

    /// Whether the tracked connections and their rights are the latest.
    fn current(&self, service: &Service) -> bool {
        self.seen == Some(self.socket.connections_generation())
            && !service.admission().policy_changed()
    }

    /// Give each other broker's connection a turn. OMQ takes one message of
    /// every connection in turn, so the votes and repairs that all partitions
    /// of a broker send over one connection would wait behind every client.
    async fn receive_links(&mut self, service: &mut Service) -> Result<(), StartupError> {
        let mut bytes = 0usize;
        let mut next = self.links.first();
        while let Some(link) = next {
            for _ in 0..TURN_MESSAGES {
                if bytes >= TURN_BYTES || !self.current(service) {
                    return Ok(());
                }
                // A paused or closed connection is no longer here.
                let Some(lane) = self.links.get(link) else {
                    break;
                };
                let (receipt, body) = match self.socket.try_recv_with_receipt(Some(lane)) {
                    Ok(received) => received,
                    Err(omq_tokio::Error::WouldBlock) => break,
                    Err(omq_tokio::Error::Closed) => {
                        self.links.remove(link);
                        break;
                    }
                    Err(error) => return Err(failure(error)),
                };
                bytes = bytes.saturating_add(body.max_message_size_len());
                self.take_in(service, receipt, body).await?;
            }
            next = self.links.after(link);
        }
        Ok(())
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
            if !self.bulk {
                service.admission().observe_refused(peer);
            }
            return Ok(None);
        }
        let link = self.follower_routes().incoming.contains_key(&peer)
            || (service.admission().access(peer)).is_some_and(|known| known.kind == Kind::Broker);
        if link && let Some(lane) = receipt.lane() {
            self.links.insert(peer, lane);
        }
        let (message, retained) = match self.serving.buffers.prepare_borrowed(&message) {
            Ok(input) => input,
            Err(BufferError::Frames) => return Ok(None),
            Err(error) => return Err(failure(error)),
        };
        let Some(message) = self.route(service, message)? else {
            return Ok(None);
        };
        if !self.heard(&message) {
            return Ok(None);
        }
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
        if let Some((peer, _)) = self::source(&receipt) {
            self.links.remove(peer);
        }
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

    /// Whether a routed message still arrives. A simulated network partition
    /// drops traffic from the peers it cut; routing put the logical sender
    /// first, also for repair connections.
    #[cfg(feature = "simulation")]
    fn heard(&self, message: &Message) -> bool {
        message
            .part_slice(0)
            .and_then(|peer| <[u8; 16]>::try_from(peer).ok())
            .is_none_or(|peer| self.serving.cut.hears(NodeId::from_bytes(peer)))
    }

    #[cfg(not(feature = "simulation"))]
    #[expect(clippy::unused_self, reason = "the simulated build checks partitions")]
    const fn heard(&self, _message: &Message) -> bool {
        true
    }

    fn route(
        &self,
        service: &Service,
        mut message: Message,
    ) -> Result<Option<Message>, StartupError> {
        let followers = self.follower_routes();
        let Some((_, frames)) = message.routed_packet() else {
            // Compact broker progress belongs to control; Service validates it.
            return Ok((!self.bulk).then_some(message));
        };
        let Ok(packet) = ozzy_proto::decode_packet(&frames, service.envelope_limits()) else {
            return Ok(None);
        };
        let repair = matches!(
            packet.envelope.opcode,
            Opcode::PrepareFlow | Opcode::Ops | Opcode::SnapshotChunk
        );
        if self.bulk != (repair || packet.envelope.opcode == Opcode::Append) {
            return Ok(None);
        }
        let physical = NodeId::from_bytes(
            message
                .part_slice(0)
                .and_then(|part| part.try_into().ok())
                .ok_or_else(|| error("invalid physical identity"))?,
        );
        if let Some(&(broker, _)) = followers.incoming.get(&physical) {
            if !repair || packet.envelope.sender != broker {
                return Ok(None);
            }
            let Ok(scope) = ozzy_replication::wire::route(packet, service.envelope_limits()) else {
                return Ok(None);
            };
            if followers.local_shard(scope.group_id).is_none() {
                return Ok(None);
            }
            message.pop_front_payload();
            message =
                Message::with_prefix(bytes::Bytes::copy_from_slice(broker.as_bytes()), message);
        } else if repair
            && !followers.incoming.is_empty()
            && service
                .admission()
                .access(physical)
                .is_some_and(|access| access.kind == Kind::Broker)
        {
            return Ok(None);
        }
        Ok(Some(message))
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
