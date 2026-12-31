//! Publications waiting for the dispatcher's PUB socket.

use super::{Kind, Service};
use crate::transport::Frames;
use omq_tokio::Message;
use ozzy_proto::{Packet, decode_packet, reader};
use std::collections::VecDeque;

/// Publication refused by metadata validation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub(super) enum PublicationError {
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

/// Whom a publication is for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Audience {
    /// The brokers that follow: live canonical replication.
    Followers,
    /// The clients that read: live confirmed records.
    Readers,
}

/// Publications with their source shard, in the order they came. The
/// publication budget of each shard's port bounds how many wait here.
#[derive(Debug, Default)]
pub(super) struct Publications {
    queue: VecDeque<(u32, Message)>,
}

impl Publications {
    /// Whom the oldest one is for. A dispatcher has one PUB socket, so the
    /// others are for the same audience.
    pub(super) fn waiting(&self) -> Option<Audience> {
        let (_, message) = self.queue.front()?;
        // Reader topics are 32 bytes; follower topics are a 16-byte group.
        let reader = message.part_slice(0).is_some_and(|topic| topic.len() == 32);
        Some(if reader {
            Audience::Readers
        } else {
            Audience::Followers
        })
    }
}

impl Service {
    /// Hold one shard's publication for the PUB socket, unless its source is
    /// not the shard's or no longer current.
    pub(super) fn publish(&mut self, shard: u32, message: Message) -> Result<(), PublicationError> {
        self.check_publication(shard, &message)?;
        self.publications.queue.push_back((shard, message));
        Ok(())
    }

    /// Take the oldest publication that is still valid. The charges of those
    /// that wait hold back their source shards. Retained-byte ownership
    /// follows every transmitted alias until physical release; PEER repairs
    /// any loss.
    pub fn take_publication(&mut self) -> Option<Message> {
        loop {
            let (shard, message) = self.publications.queue.pop_front()?;
            if self.check_publication(shard, &message).is_ok() {
                return Some(message);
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

    /// The PREPARE names a partition of its shard. Its followers check the
    /// view.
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
        match routes.placement(scope.group_id, Kind::Broker) {
            Ok(placement) if placement.shard == shard => Ok(()),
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
        // The actor observation must still name this broker as the leader.
        if self
            .directory
            .watches
            .as_ref()
            .and_then(|watches| watches.route(authority.group_id))
            .is_none_or(|route| {
                route.config_epoch != authority.config_epoch
                    || route.view != authority.view
                    || route.leader != Some(self.local())
            })
        {
            return Err(PublicationError::Stale);
        }
        Ok(())
    }
}
