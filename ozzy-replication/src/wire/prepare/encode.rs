//! PREPARE encoding. A leader encodes its descriptors once, as a template, and
//! binds each follower's link and receive epoch before it sends them.

use super::{
    BATCH_BYTES, Chain, Prepare, Reader, WireError, WireLimits, Writer, metadata_length,
    validate_batch, validate_prefix, write_batch,
};
use crate::flow::ReceiveEpoch;
use crate::wire::{COMMON_BYTES, EncodeContext, Encoded, WriteFields, validate_scope};
use crate::{OpNumber, Prefix};
use ozzy_proto::{ENVELOPE_BYTES, Envelope, LinkSessionId, NodeId, Opcode};

/// What stays the same in PREPARE metadata, whichever follower gets it and when.
/// The receive epoch and the commit position differ.
pub(in crate::wire) struct Template<'a> {
    pub scope: &'a [u8],
    pub predecessor: &'a [u8],
    /// Operation count and descriptors.
    pub operations: &'a [u8],
}

impl<'a> Template<'a> {
    pub(in crate::wire) fn split(metadata: &'a [u8]) -> Result<Self, WireError> {
        let mut fields = Reader::new(metadata);
        let scope = fields.take(COMMON_BYTES)?;
        fields.take(16)?;
        let predecessor = fields.take(40)?;
        fields.take(40)?;
        Ok(Self {
            scope,
            predecessor,
            operations: fields.rest(),
        })
    }
}

/// The link that a template is bound to, and the commit it carries there.
#[derive(Debug, Clone, Copy)]
pub struct PrepareBinding {
    /// This broker, the leader.
    pub sender: NodeId,
    /// The follower's current link session.
    pub session: LinkSessionId,
    /// The receive epoch the follower issued.
    pub epoch: ReceiveEpoch,
    /// Commit position, at most the end of the operations.
    pub committed: Prefix,
}

/// Encode bounded canonical descriptors without a link or receive epoch, and
/// return their length. The epoch is zero, which no follower accepts, until
/// [`bind_prepare`] sets it. Invalid fields or capacity leave the output unchanged.
///
/// The payload of a PREPARE is the concatenation of its canonical bodies and is
/// the same for every follower.
pub fn encode_prepare_template(
    sender: NodeId,
    prepare: Prepare<'_>,
    metadata: &mut [u8],
    limits: WireLimits,
) -> Result<usize, WireError> {
    let planned = Planned::new(sender, prepare, limits)?;
    planned.write(0, metadata, None)?;
    Ok(planned.metadata_bytes)
}

/// Bind `template`, the metadata of one PREPARE and the length of its payload,
/// to a follower. Rejection leaves the output unchanged.
pub fn bind_prepare(
    (template, payload_bytes): (&[u8], usize),
    binding: PrepareBinding,
    metadata: &mut [u8],
    limits: WireLimits,
) -> Result<[u8; ENVELOPE_BYTES], WireError> {
    validate_prefix(binding.committed)?;
    let fields = Template::split(template)?;
    let header = header(
        binding.sender,
        binding.session,
        (template.len(), payload_bytes),
        limits,
    )?;
    let mut writer = Writer::with_len(metadata, template.len())?;
    writer.bytes(fields.scope)?;
    writer.bytes(&binding.epoch.get().to_be_bytes())?;
    writer.bytes(fields.predecessor)?;
    writer.prefix(binding.committed)?;
    writer.bytes(fields.operations)?;
    Ok(header)
}

/// Encode one PREPARE for one follower, bodies included, preserving both
/// buffers on rejection.
///
/// Reuses the supplied body and envelope digests; it does not rehash payloads.
pub fn encode_flow_prepare(
    context: EncodeContext,
    epoch: ReceiveEpoch,
    prepare: Prepare<'_>,
    metadata: &mut [u8],
    payload: &mut [u8],
) -> Result<Encoded, WireError> {
    let planned = Planned::new(context.sender, prepare, context.limits)?;
    let header = header(
        context.sender,
        context.session,
        (planned.metadata_bytes, planned.payload_bytes),
        context.limits,
    )?;
    planned.write(epoch.get(), metadata, Some(payload))?;
    Ok(Encoded {
        header,
        metadata_bytes: planned.metadata_bytes,
        payload_bytes: planned.payload_bytes,
    })
}

fn header(
    sender: NodeId,
    session: LinkSessionId,
    (metadata_bytes, payload_bytes): (usize, usize),
    limits: WireLimits,
) -> Result<[u8; ENVELOPE_BYTES], WireError> {
    Ok(Envelope {
        opcode: Opcode::PrepareFlow,
        response: false,
        request_id: None,
        sender,
        session: Some(session),
    }
    .encode_header(metadata_bytes, payload_bytes, limits.envelope)?)
}

/// A checked prepare whose sizes are known before any byte is written.
struct Planned<'a> {
    sender: NodeId,
    prepare: Prepare<'a>,
    first: u64,
    predecessor: Prefix,
    metadata_bytes: usize,
    payload_bytes: usize,
}

impl<'a> Planned<'a> {
    fn new(sender: NodeId, prepare: Prepare<'a>, limits: WireLimits) -> Result<Self, WireError> {
        if sender.as_bytes() == &[0; 16] {
            return Err(ozzy_proto::EnvelopeError::ZeroIdentity.into());
        }
        validate_scope(prepare.scope)?;
        validate_prefix(prepare.committed)?;
        let metadata_bytes = metadata_length(prepare.operations.len(), BATCH_BYTES, limits)?;
        let Some(first) = prepare.operations.first().map(|op| op.canonical) else {
            return Err(WireError::Limit);
        };
        let predecessor = Prefix {
            op: OpNumber(first.op_number.checked_sub(1).ok_or(WireError::Chain)?),
            digest: first.previous_digest,
        };
        let chain = Chain {
            scope: prepare.scope,
            predecessor,
            committed: Some(prepare.committed),
        };
        let payload_bytes = validate_batch(chain, prepare.operations, limits)?;
        u32::try_from(metadata_bytes).map_err(|_| WireError::Limit)?;
        u32::try_from(payload_bytes).map_err(|_| WireError::Limit)?;
        Ok(Self {
            sender,
            prepare,
            first: first.op_number,
            predecessor,
            metadata_bytes,
            payload_bytes,
        })
    }

    fn write(
        &self,
        epoch: u128,
        metadata: &mut [u8],
        payload: Option<&mut [u8]>,
    ) -> Result<(), WireError> {
        if metadata.len() < self.metadata_bytes
            || payload
                .as_ref()
                .is_some_and(|payload| payload.len() < self.payload_bytes)
        {
            return Err(WireError::Capacity);
        }
        let mut writer = Writer::with_len(metadata, self.metadata_bytes)?;
        writer.scope(self.prepare.scope, self.sender)?;
        writer.bytes(&epoch.to_be_bytes())?;
        writer.u64(self.first)?;
        writer.bytes(self.predecessor.digest.as_bytes())?;
        writer.prefix(self.prepare.committed)?;
        write_batch(&mut writer, payload, self.prepare.operations)
    }
}
