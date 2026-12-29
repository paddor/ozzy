//! Cancellation of one subscription generation, or of its replay stream.

use super::{
    Cancel, CodecError, ENVELOPE_BYTES, Envelope, EnvelopeLimits, Opcode, Packet, SOURCE_BYTES,
    Source, Subscribed, Subscription, Unsubscribe, control, end, prepare,
};

fn encode_close(
    envelope: Envelope,
    unsubscribe: Unsubscribe,
    response: bool,
    output: &mut Vec<u8>,
    limits: EnvelopeLimits,
) -> Result<[u8; ENVELOPE_BYTES], CodecError> {
    let selected = unsubscribe.selected;
    selected.subscription.validate()?;
    selected.source.validate()?;
    let opcode = if response {
        Opcode::Unsubscribed
    } else {
        Opcode::Unsubscribe
    };
    let header = prepare(envelope, opcode, 49 + SOURCE_BYTES, output, limits)?;
    selected.subscription.encode(output);
    selected.source.encode(output);
    output.extend_from_slice(&selected.resolved_offset.to_be_bytes());
    output.extend_from_slice(&selected.confirmed_end.to_be_bytes());
    output.push(unsubscribe.cancel as u8);
    Ok(header)
}

fn decode_close(
    packet: Packet<'_>,
    response: bool,
    limits: EnvelopeLimits,
) -> Result<Unsubscribe, CodecError> {
    let opcode = if response {
        Opcode::Unsubscribed
    } else {
        Opcode::Unsubscribe
    };
    let mut cursor = control(packet, opcode, limits)?;
    let selected = Subscribed {
        subscription: Subscription::decode(&mut cursor)?,
        source: Source::decode(&mut cursor)?,
        resolved_offset: cursor.u64()?,
        confirmed_end: cursor.u64()?,
    };
    let cancel = match cursor.u8()? {
        0 => Cancel::Subscription,
        1 => Cancel::Replay,
        _ => return Err(CodecError::Profile),
    };
    end(cursor)?;
    Ok(Unsubscribe { selected, cancel })
}

/// Encode explicit cancellation of one subscription generation, or of only
/// its replay stream.
pub fn encode_unsubscribe(
    envelope: Envelope,
    unsubscribe: Unsubscribe,
    output: &mut Vec<u8>,
    limits: EnvelopeLimits,
) -> Result<[u8; ENVELOPE_BYTES], CodecError> {
    encode_close(envelope, unsubscribe, false, output, limits)
}

/// Decode explicit cancellation of one subscription generation, or of only
/// its replay stream.
pub fn decode_unsubscribe(
    packet: Packet<'_>,
    limits: EnvelopeLimits,
) -> Result<Unsubscribe, CodecError> {
    decode_close(packet, false, limits)
}

/// Encode confirmation of a cancellation, echoing it.
pub fn encode_unsubscribed(
    envelope: Envelope,
    unsubscribe: Unsubscribe,
    output: &mut Vec<u8>,
    limits: EnvelopeLimits,
) -> Result<[u8; ENVELOPE_BYTES], CodecError> {
    encode_close(envelope, unsubscribe, true, output, limits)
}

/// Decode confirmation of a cancellation.
pub fn decode_unsubscribed(
    packet: Packet<'_>,
    limits: EnvelopeLimits,
) -> Result<Unsubscribe, CodecError> {
    decode_close(packet, true, limits)
}
