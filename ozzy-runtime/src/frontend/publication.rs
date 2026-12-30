//! Publications waiting for the broker's PUB sockets.

use super::Service;
use crate::transport::Frames;
use omq_tokio::Message;
use ozzy_proto::{GroupId, Packet, decode_packet, reader};
use std::collections::VecDeque;

/// Publication refused by metadata validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum PublicationError {
    /// Invalid framing, opcode, source, or subscription prefix.
    #[error("invalid frontend publication")]
    Source,
    /// The source partition belongs to another configured shard.
    #[error("publication belongs to another shard")]
    Destination,
    /// The actor observation no longer names this broker as the source leader.
    #[error("stale publication source")]
    Stale,
}

/// The broker PUB socket a publication leaves on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PublicationSocket {
    /// Live canonical replication to followers.
    Follower,
    /// Live confirmed records to readers.
    Reader,
}

impl PublicationSocket {
    const ALL: [Self; 2] = [Self::Follower, Self::Reader];

    /// Reader topics are 32 bytes; follower topics are a 16-byte group.
    fn of(message: &Message) -> Self {
        if message
            .part_slice(0)
            .is_some_and(|prefix| prefix.len() == 32)
        {
            Self::Reader
        } else {
            Self::Follower
        }
    }
}

/// Publications with their source shard, in the order they came, for each
/// broker PUB socket. Taken from the sockets in turn. The publication budget
/// of each shard's port bounds how many wait here.
#[derive(Debug, Default)]
pub(super) struct Publications {
    queues: [VecDeque<(u32, Message)>; 2],
    /// The queue taken from first next time.
    next: usize,
}

impl Publications {
    /// Hold `message` of `shard` for its socket.
    fn hold(&mut self, shard: u32, message: Message) {
        self.queues[PublicationSocket::of(&message) as usize].push_back((shard, message));
    }

    /// Whether any waits for `socket`.
    pub(super) fn waiting(&self, socket: PublicationSocket) -> bool {
        !self.queues[socket as usize].is_empty()
    }

    /// Take the publication for the next socket `ready` accepts, with its
    /// source shard.
    fn take(
        &mut self,
        ready: impl Fn(PublicationSocket) -> bool,
    ) -> Option<(u32, PublicationSocket, Message)> {
        let queue = (0..2)
            .map(|offset| (self.next + offset) % 2)
            .find(|&queue| {
                !self.queues[queue].is_empty() && ready(PublicationSocket::ALL[queue])
            })?;
        let (shard, message) = self.queues[queue].pop_front()?;
        self.next = (queue + 1) % 2;
        Some((shard, PublicationSocket::ALL[queue], message))
    }
}

impl Service {
    /// Hold one shard's publication for its socket, unless its source is not
    /// the shard's or no longer current.
    pub(super) fn publish(&mut self, shard: u32, message: Message) -> Result<(), PublicationError> {
        self.check_publication(shard, &message)?;
        self.publications.hold(shard, message);
        Ok(())
    }

    /// Take the oldest publication that is still valid for a socket `ready`
    /// accepts, alternating between sockets. Those of a socket that is not
    /// ready stay, and their charges hold back the source shards. Retained-byte
    /// ownership follows every transmitted alias until physical release; PEER
    /// repairs any loss.
    pub fn take_publication(
        &mut self,
        ready: impl Fn(PublicationSocket) -> bool,
    ) -> Option<(PublicationSocket, Message)> {
        loop {
            let (shard, socket, message) = self.publications.take(&ready)?;
            if self.check_publication(shard, &message).is_ok() {
                return Some((socket, message));
            }
        }
    }

    fn check_publication(&self, shard: u32, message: &Message) -> Result<(), PublicationError> {
        let (_, frames) = message.routed_packet().ok_or(PublicationError::Source)?;
        let packet = decode_packet(&frames, self.dispatcher.routes.limits)
            .map_err(|_| PublicationError::Source)?;
        if packet.envelope.sender != self.local()
            || packet.envelope.session.is_some()
            || packet.envelope.request_id.is_some()
        {
            return Err(PublicationError::Source);
        }
        if packet.envelope.opcode == ozzy_proto::Opcode::PreparePub {
            self.check_prepare(shard, message, packet)
        } else {
            self.check_records(shard, message, packet)
        }
    }

    fn check_prepare(
        &self,
        shard: u32,
        message: &Message,
        packet: Packet<'_>,
    ) -> Result<(), PublicationError> {
        let scope = ozzy_replication::wire::route(packet, self.dispatcher.routes.limits)
            .map_err(|_| PublicationError::Source)?;
        if message.part_slice(0) != Some(scope.group_id.as_bytes().as_slice()) {
            return Err(PublicationError::Source);
        }
        let routes = &self.dispatcher.routes;
        if let Some(placement) = routes.partitions.get(&scope.group_id) {
            if placement.shard != shard {
                return Err(PublicationError::Destination);
            }
            return self.check_leader(scope.group_id, scope.configuration_epoch, scope.view);
        }
        // No client watches a runtime log, so the dispatcher holds no leader
        // observation of it. Its followers check the view of every PREPARE.
        let runtime = routes.runtime.as_ref();
        match runtime.and_then(|runtime| runtime.get(scope.group_id)) {
            Some(route) if route.placement.shard == shard => Ok(()),
            _ => Err(PublicationError::Destination),
        }
    }

    fn check_records(
        &self,
        shard: u32,
        message: &Message,
        packet: Packet<'_>,
    ) -> Result<(), PublicationError> {
        let source = reader::route_publication(packet, self.dispatcher.routes.limits)
            .map_err(|_| PublicationError::Source)?;
        if message.part_slice(0) != Some(&reader::publication_topic(source)) {
            return Err(PublicationError::Source);
        }
        let reader::Source {
            authority,
            partition,
            ..
        } = source;
        if self
            .dispatcher
            .routes
            .partitions
            .get(&authority.group_id)
            .is_none_or(|placement| placement.shard != shard || placement.partition != partition)
        {
            return Err(PublicationError::Destination);
        }
        self.check_leader(authority.group_id, authority.config_epoch, authority.view)
    }

    /// The actor observation must still name this broker as the source leader.
    fn check_leader(
        &self,
        group: GroupId,
        config_epoch: u64,
        view: u64,
    ) -> Result<(), PublicationError> {
        if self
            .directory
            .watches
            .as_ref()
            .and_then(|watches| watches.route(group))
            .is_none_or(|route| {
                route.config_epoch != config_epoch
                    || route.view != view
                    || route.leader != Some(self.local())
            })
        {
            return Err(PublicationError::Stale);
        }
        Ok(())
    }
}
