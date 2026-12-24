//! The connected clients of a Clients reply.

use super::fields::{count, flag, list, read_text, text};
use crate::{NodeId, data::CodecError, layout::Reader};
use std::net::IpAddr;

/// One client with an established session. A process can hold several.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientRow {
    /// The client's own ID, made anew for each connection owner of its SDK.
    pub node: NodeId,
    /// Whose key it holds, such as `principal billing`. `None` in a
    /// deployment without keys.
    pub holder: Option<String>,
    /// Where it connects from. `None` for one on the broker's host that came
    /// over `ipc://`.
    pub address: Option<IpAddr>,
    /// Milliseconds since it connected.
    pub connected_ms: u64,
    /// It may write records.
    pub produces: bool,
    /// It may read records.
    pub consumes: bool,
}

/// A value that may be missing, as text that may be empty.
fn optional(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

pub(super) fn encode(out: &mut Vec<u8>, rows: &[ClientRow]) -> Result<(), CodecError> {
    count(out, rows.len())?;
    for row in rows {
        out.extend_from_slice(row.node.as_bytes());
        text(out, row.holder.as_deref().unwrap_or_default())?;
        let address = row.address.map(|address| address.to_string());
        text(out, &address.unwrap_or_default())?;
        out.extend_from_slice(&row.connected_ms.to_be_bytes());
        out.push(u8::from(row.produces));
        out.push(u8::from(row.consumes));
    }
    Ok(())
}

pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Vec<ClientRow>, CodecError> {
    list(reader, |reader| {
        Ok(ClientRow {
            node: NodeId::from_bytes(reader.array()?),
            holder: optional(read_text(reader)?),
            address: optional(read_text(reader)?)
                .map(|address| address.parse().map_err(|_| CodecError::Profile))
                .transpose()?,
            connected_ms: reader.u64()?,
            produces: flag(reader)?,
            consumes: flag(reader)?,
        })
    })
}
