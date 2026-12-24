//! Static broker facts of a Broker reply.

use super::fields::{count, flag, list, read_text, text};
use crate::{GroupId, NodeId, data::CodecError, layout::Reader};

/// Static facts about the answering broker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Broker {
    /// Configured name.
    pub name: String,
    /// Persistent broker ID.
    pub id: NodeId,
    /// Operating system process ID.
    pub pid: u32,
    /// Milliseconds since the broker started.
    pub uptime_ms: u64,
    /// `limits.max_clients`.
    pub max_clients: u32,
    /// Application shard threads.
    pub shards: u32,
    /// Whether clients need keys. Without keys there are no principals.
    pub keys: bool,
    /// Configured brokers in persistent order.
    pub brokers: Vec<(String, NodeId)>,
    /// Partitions this broker stores.
    pub partitions: Vec<PartitionName>,
}

/// Where one partition lives and what it is called.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionName {
    /// Replication group, the key of [`PartitionStatus`](super::PartitionStatus).
    pub group: GroupId,
    /// Topic name.
    pub topic: String,
    /// Partition number within the topic.
    pub partition: u32,
    /// Local application shard.
    pub shard: u32,
}

pub(super) fn encode(out: &mut Vec<u8>, broker: &Broker) -> Result<(), CodecError> {
    text(out, &broker.name)?;
    out.extend_from_slice(broker.id.as_bytes());
    out.extend_from_slice(&broker.pid.to_be_bytes());
    out.extend_from_slice(&broker.uptime_ms.to_be_bytes());
    out.extend_from_slice(&broker.max_clients.to_be_bytes());
    out.extend_from_slice(&broker.shards.to_be_bytes());
    out.push(u8::from(broker.keys));
    count(out, broker.brokers.len())?;
    for (name, id) in &broker.brokers {
        text(out, name)?;
        out.extend_from_slice(id.as_bytes());
    }
    count(out, broker.partitions.len())?;
    for partition in &broker.partitions {
        out.extend_from_slice(partition.group.as_bytes());
        text(out, &partition.topic)?;
        out.extend_from_slice(&partition.partition.to_be_bytes());
        out.extend_from_slice(&partition.shard.to_be_bytes());
    }
    Ok(())
}

pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Broker, CodecError> {
    Ok(Broker {
        name: read_text(reader)?,
        id: NodeId::from_bytes(reader.array()?),
        pid: reader.u32()?,
        uptime_ms: reader.u64()?,
        max_clients: reader.u32()?,
        shards: reader.u32()?,
        keys: flag(reader)?,
        brokers: list(reader, |reader| {
            Ok((read_text(reader)?, NodeId::from_bytes(reader.array()?)))
        })?,
        partitions: list(reader, |reader| {
            Ok(PartitionName {
                group: GroupId::from_bytes(reader.array()?),
                topic: read_text(reader)?,
                partition: reader.u32()?,
                shard: reader.u32()?,
            })
        })?,
    })
}
