//! One shared PREPARE on the group topic; receiver admission remains local.

use super::{
    PeerBinding, PrepareBatch, ReadFields, Reader, WireError, WireLimits, WriteFields, Writer,
    prepare::{self, Template},
};
use crate::{Prefix, Scope};
use ozzy_proto::{GroupId, NodeId, Opcode};

/// One group ID is the complete subscription prefix.
pub const PUBLICATION_TOPIC_BYTES: usize = 16;
/// Publication prefix size; no recipient masks or per-follower credit fields.
pub const PUBLICATION_BYTES: usize = PUBLICATION_TOPIC_BYTES;

/// Common topic for every follower of this group.
pub fn publication_topic(group: GroupId) -> [u8; PUBLICATION_TOPIC_BYTES] {
    *group.as_bytes()
}

/// Reframe `template`, the metadata of one PREPARE of this leader and the length
/// of its payload, for every follower. The payload stays as it is.
pub fn encode_publication(
    sender: NodeId,
    (template, payload_bytes): (&[u8], usize),
    committed: Prefix,
    metadata: &mut [u8],
    limits: WireLimits,
) -> Result<super::Encoded, WireError> {
    super::validate_prefix(committed)?;
    let fields = Template::split(template)?;
    if fields.scope.get(32..48) != Some(sender.as_bytes()) {
        return Err(WireError::Peer);
    }
    // A publication has no receive epoch.
    let metadata_bytes = template.len().checked_sub(16).ok_or(WireError::Length)?;
    let header = ozzy_proto::Envelope {
        opcode: Opcode::PreparePub,
        response: false,
        request_id: None,
        sender,
        session: None,
    }
    .encode_header(metadata_bytes, payload_bytes, limits.envelope)?;
    let mut writer = Writer::with_len(metadata, metadata_bytes)?;
    writer.bytes(fields.scope)?;
    writer.bytes(fields.predecessor)?;
    writer.prefix(committed)?;
    writer.bytes(fields.operations)?;
    Ok(super::Encoded {
        header,
        metadata_bytes,
        payload_bytes,
    })
}

/// Decode only from a separately bound publisher socket. Reject wrong leader,
/// scope or group before hashing any payload. PUB receipt is
/// neither admission nor a vote; ordinary receive and core checks still apply.
pub fn decode_publication<'a>(
    frames: &[&'a [u8]],
    binding: PeerBinding,
    local: NodeId,
    scope: Scope,
    limits: WireLimits,
) -> Result<PrepareBatch<'a>, WireError> {
    let [topic, frames @ ..] = frames else {
        return Err(WireError::Peer);
    };
    if frames.len() != 3
        || topic.len() != PUBLICATION_BYTES
        || binding.peer != binding.configuration.primary(scope.view)
        || binding.peer == local
        || *topic != scope.group_id.as_bytes()
    {
        return Err(WireError::Peer);
    }
    let packet = ozzy_proto::decode_packet(frames, limits.envelope)?;
    if packet.envelope.sender != binding.peer
        || packet.envelope.session.is_some()
        || packet.envelope.opcode != Opcode::PreparePub
        || packet.envelope.response
        || packet.envelope.request_id.is_some()
    {
        return Err(WireError::Peer);
    }
    let mut reader = Reader::new(packet.metadata);
    if reader.scope(binding)? != scope {
        return Err(WireError::Peer);
    }
    prepare::decode_prepare(scope, reader, packet.payload, limits)
}
