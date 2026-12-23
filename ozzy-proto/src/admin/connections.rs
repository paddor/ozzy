//! Established links of a Connections reply.

use super::fields::{count, flag, list};
use crate::{NodeId, data::CodecError, layout::Reader};

/// Established links of the answering broker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Connections {
    /// Every other configured broker and whether a session is established.
    pub brokers: Vec<(NodeId, bool)>,
    /// Clients with an established session.
    pub clients: u32,
    /// Delayed release, age retention, and idle expiry wait for the clocks to
    /// agree. Always false on a single broker.
    pub clock_paused: bool,
    /// Each peer's fresh clock offset in milliseconds, peer minus local.
    pub clock_offsets: Vec<(NodeId, i64)>,
}

pub(super) fn encode(out: &mut Vec<u8>, connections: &Connections) -> Result<(), CodecError> {
    count(out, connections.brokers.len())?;
    for (id, up) in &connections.brokers {
        out.extend_from_slice(id.as_bytes());
        out.push(u8::from(*up));
    }
    out.extend_from_slice(&connections.clients.to_be_bytes());
    out.push(u8::from(connections.clock_paused));
    count(out, connections.clock_offsets.len())?;
    for (id, offset) in &connections.clock_offsets {
        out.extend_from_slice(id.as_bytes());
        out.extend_from_slice(&offset.to_be_bytes());
    }
    Ok(())
}

pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Connections, CodecError> {
    Ok(Connections {
        brokers: list(reader, |reader| {
            let id = NodeId::from_bytes(reader.array()?);
            Ok((id, flag(reader)?))
        })?,
        clients: reader.u32()?,
        clock_paused: flag(reader)?,
        clock_offsets: list(reader, |reader| {
            let id = NodeId::from_bytes(reader.array()?);
            Ok((id, i64::from_be_bytes(reader.array()?)))
        })?,
    })
}
