use crate::transport::Frames;
use std::collections::{BTreeMap, BTreeSet};

use omq_tokio::Message;
use ozzy_proto::{
    EnvelopeLimits, GroupId, LinkSessionId, NodeId, Opcode, PartitionIncarnation, ProducerId,
    append, decode_packet, group, producer, progress, reader,
};
use ozzy_replication::wire;

use crate::dispatch::Class;

/// Local placement selected by deployment configuration, never by a client.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Placement {
    /// Stable partition replication/local-durability group.
    pub group: GroupId,
    /// Exact partition incarnation, shared by all writers.
    pub partition: PartitionIncarnation,
    /// Broker-local application shard; has no meaning on another broker.
    pub shard: u32,
}

/// Role of an independently authenticated or explicitly trusted connection.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum Kind {
    /// SDK writer/reader multiplexed over one broker connection.
    Client,
    /// Configured remote broker. Actors independently check group membership.
    Broker,
}

/// Trusted link state supplied by the session owner. Never construct this from
/// claimed sender or routing bytes alone. A routing ID is not authentication.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Binding {
    /// Verified peer identity associated with this link.
    pub peer: NodeId,
    /// Current established session; replacement fences every prior session.
    pub session: LinkSessionId,
    /// Role authorized by the connection owner.
    pub kind: Kind,
}

/// Metadata-only dispatch result. It neither reserves storage nor accepts work.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Routed {
    /// Configured destination of this partition on the receiving broker.
    pub placement: Placement,
    /// Queue class that must back admission before enqueue.
    pub class: Class,
    /// APPEND's logical writer for independent per-writer admission limits.
    pub writer: Option<ProducerId>,
}

/// Per-broker placement, owned by one thread. Connections can target every
/// entry; no accept-time shard affinity or special handling for shard zero
/// exists here.
#[derive(Debug)]
pub struct RoutingTable {
    pub(super) partitions: BTreeMap<GroupId, Placement>,
    incarnations: BTreeSet<PartitionIncarnation>,
    /// Placements the table may hold at once.
    maximum: usize,
    pub(super) shards: BTreeSet<u32>,
    pub(super) limits: EnvelopeLimits,
    /// Routes of logs created at run time, for broker traffic only.
    pub(super) runtime: Option<super::RuntimeRoutes>,
}

/// Destination decoded from one packet before placement lookup.
struct Target {
    group: GroupId,
    partition: Option<PartitionIncarnation>,
    class: Class,
    writer: Option<ProducerId>,
}

impl Target {
    fn control(group: GroupId, partition: PartitionIncarnation) -> Self {
        Self {
            group,
            partition: Some(partition),
            class: Class::Control,
            writer: None,
        }
    }
}

impl RoutingTable {
    /// Build from the placements held at start, at most `maximum` at any
    /// time. Duplicate groups/incarnations, unknown shards, and zero
    /// identities are refused before traffic starts.
    pub fn new(
        shards: &[u32],
        partitions: &[Placement],
        maximum: usize,
        limits: EnvelopeLimits,
    ) -> Result<Self, RoutingError> {
        let shard_set: BTreeSet<_> = shards.iter().copied().collect();
        if maximum == 0
            || partitions.len() > maximum
            || shards.is_empty()
            || shard_set.len() != shards.len()
            || limits.max_metadata_bytes == 0
            || limits.max_payload_bytes == 0
        {
            return Err(RoutingError::Configuration);
        }
        let mut table = Self {
            partitions: BTreeMap::new(),
            incarnations: BTreeSet::new(),
            maximum,
            shards: shard_set,
            limits,
            runtime: None,
        };
        for &placement in partitions {
            table.insert(placement)?;
        }
        Ok(table)
    }

    /// Whether the table holds as many placements as it may.
    pub fn full(&self) -> bool {
        self.partitions.len() >= self.maximum
    }

    /// Route one more partition to its shard. A full table, an unknown
    /// shard, a zero identity, or a group or incarnation already routed is
    /// refused.
    pub fn insert(&mut self, placement: Placement) -> Result<(), RoutingError> {
        if self.full()
            || placement.group.as_bytes() == &[0; 16]
            || placement.partition.as_bytes() == &[0; 16]
            || !self.shards.contains(&placement.shard)
            || self.partitions.contains_key(&placement.group)
            || !self.incarnations.insert(placement.partition)
        {
            return Err(RoutingError::Configuration);
        }
        self.partitions.insert(placement.group, placement);
        Ok(())
    }

    /// Stop routing `group`. Traffic that names it afterwards is unknown.
    pub fn remove(&mut self, group: GroupId) -> Option<Placement> {
        let placement = self.partitions.remove(&group)?;
        self.incarnations.remove(&placement.partition);
        Some(placement)
    }

    /// Also route broker traffic to the logs `runtime` names on this
    /// table's shards.
    #[must_use]
    pub fn with_runtime(mut self, runtime: super::RuntimeRoutes) -> Self {
        self.runtime = Some(runtime);
        self
    }

    /// Whether broker traffic for `group` has a destination here.
    pub(super) fn serves_brokers(&self, group: GroupId) -> bool {
        self.placement(group, Kind::Broker).is_ok()
    }

    /// The placement of `group`: a partition of this table, or for a broker
    /// a runtime log on one of this table's shards.
    fn placement(&self, group: GroupId, kind: Kind) -> Result<Placement, RoutingError> {
        if let Some(placement) = self.partitions.get(&group) {
            return Ok(*placement);
        }
        self.runtime
            .as_ref()
            .filter(|_| kind == Kind::Broker)
            .and_then(|runtime| runtime.get(group))
            .map(|route| route.placement)
            .filter(|placement| self.shards.contains(&placement.shard))
            .ok_or(RoutingError::Partition)
    }

    /// Inspect the ordinary PEER routing frame and three native frames without
    /// copying or scanning record payloads. Link negotiation runs before this
    /// established-session path. The original message remains with its caller.
    pub fn route(&self, message: &Message, binding: Binding) -> Result<Routed, RoutingError> {
        if let Some(route) = self.compact(message, binding)? {
            return Ok(route);
        }
        let Some((_, frames)) = message
            .routed_packet()
            .filter(|(route, _)| *route == binding.peer.as_bytes())
        else {
            return Err(RoutingError::Peer);
        };
        let packet = decode_packet(&frames, self.limits)?;
        if packet.envelope.sender != binding.peer
            || if packet.envelope.opcode == Opcode::PreparePub && binding.kind == Kind::Broker {
                packet.envelope.session.is_some()
            } else {
                packet.envelope.session != Some(binding.session)
            }
        {
            return Err(RoutingError::Session);
        }
        let Target {
            group,
            partition,
            class,
            writer,
        } = match binding.kind {
            Kind::Broker => self.broker_target(packet)?,
            Kind::Client => self.client_target(packet)?,
        };
        let placement = self.placement(group, binding.kind)?;
        if partition.is_some_and(|id| id != placement.partition) {
            return Err(RoutingError::Partition);
        }
        Ok(Routed {
            placement,
            class,
            writer,
        })
    }
    fn broker_target(&self, packet: ozzy_proto::Packet<'_>) -> Result<Target, RoutingError> {
        // Normal replication uses PUB; addressed repair uses PrepareFlow.
        if packet.envelope.opcode == Opcode::Prepare {
            return Err(RoutingError::Command);
        }
        let scope = wire::route(packet, self.limits)?;
        let class = if matches!(
            packet.envelope.opcode,
            Opcode::PrepareFlow | Opcode::PreparePub | Opcode::Ops | Opcode::SnapshotChunk
        ) {
            Class::Data
        } else {
            Class::Control
        };
        Ok(Target {
            group: scope.group_id,
            partition: None,
            class,
            writer: None,
        })
    }

    fn client_target(&self, packet: ozzy_proto::Packet<'_>) -> Result<Target, RoutingError> {
        let limits = self.limits;
        Ok(match packet.envelope.opcode {
            Opcode::Append => {
                let target = append::route(packet, limits)?;
                Target {
                    group: target.authority.group_id,
                    partition: Some(target.partition),
                    class: Class::Data,
                    writer: Some(target.key.producer_id),
                }
            }
            Opcode::OpenProducer => {
                let target = producer::decode_open(packet, limits)?;
                Target::control(target.authority.group_id, target.partition)
            }
            Opcode::ProgressCommit => {
                let target = progress::decode_request(packet, limits)?;
                Target::control(target.authority.group_id, target.assignment.partition)
            }
            Opcode::GroupAssign => {
                let target = group::decode_assign(packet, limits)?;
                Target::control(target.authority.group_id, target.partition)
            }
            Opcode::GroupJoin => {
                let target = group::decode_join(packet, limits)?;
                Target::control(target.authority.group_id, target.coordinator)
            }
            Opcode::GroupInspect => {
                let target = group::decode_inspect(packet, limits)?;
                Target::control(target.authority.group_id, target.coordinator)
            }
            Opcode::GroupDelete => {
                let target = group::decode_delete(packet, limits)?;
                Target::control(target.authority.group_id, target.coordinator)
            }
            Opcode::Subscribe | Opcode::Ack | Opcode::Unsubscribe if !packet.envelope.response => {
                let reader::Source::Group {
                    authority,
                    partition,
                    ..
                } = reader::route(packet, limits)?
                else {
                    return Err(RoutingError::Command);
                };
                Target::control(authority.group_id, partition)
            }
            _ => return Err(RoutingError::Command),
        })
    }

    fn compact(&self, message: &Message, binding: Binding) -> Result<Option<Routed>, RoutingError> {
        if message.len() == 3
            && binding.kind == Kind::Broker
            && message.part_slice(0) == Some(binding.peer.as_bytes().as_slice())
        {
            let group = GroupId::from_bytes(
                message
                    .part_slice(1)
                    .and_then(|p| p.try_into().ok())
                    .ok_or(RoutingError::Partition)?,
            );
            wire::CompactState::decode(message.part_slice(2).unwrap_or_default())?;
            let placement = self.placement(group, Kind::Broker)?;
            return Ok(Some(Routed {
                placement,
                class: Class::Control,
                writer: None,
            }));
        }
        Ok(None)
    }
}

/// Routing rejected before reaching an application actor.
#[derive(Debug, thiserror::Error)]
pub enum RoutingError {
    /// Invalid deployment route table or configured framing limits.
    #[error("invalid frontend routing configuration")]
    Configuration,
    /// Routing metadata does not name the supplied trusted peer binding.
    #[error("frontend peer binding mismatch")]
    Peer,
    /// Claimed sender or link session is obsolete or belongs to another peer.
    #[error("frontend link session mismatch")]
    Session,
    /// Command is not supported for this connection role/direction.
    #[error("unsupported frontend command")]
    Command,
    /// Unknown group or another partition incarnation.
    #[error("unknown frontend partition")]
    Partition,
    /// Invalid or excessive native framing.
    #[error(transparent)]
    Envelope(#[from] ozzy_proto::EnvelopeError),
    /// Invalid fixed SDK routing metadata.
    #[error(transparent)]
    Client(#[from] ozzy_proto::data::CodecError),
    /// Invalid fixed broker routing metadata.
    #[error(transparent)]
    Broker(#[from] wire::WireError),
}

#[cfg(test)]
mod tests;
