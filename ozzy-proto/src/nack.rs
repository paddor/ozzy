//! Bounded negative responses. A timeout is not a negative response.

use super::append::Authority;
use super::{ENVELOPE_BYTES, Envelope, EnvelopeError, EnvelopeLimits, Opcode, Packet};
use crate::{
    GroupId, NodeId,
    layout::{Fixed, LayoutError, Reader},
};

/// NACK codes, by `doc/PROTOCOL.md`. `Nack::code` stays a raw `u16`, so a
/// client still reads codes it does not know.
pub mod code {
    /// Malformed or oversized command.
    pub const MALFORMED: u16 = 1;
    /// Unsupported command or policy.
    pub const UNSUPPORTED: u16 = 2;
    /// Source or producer identity not authorized.
    pub const UNAUTHORIZED: u16 = 3;
    /// Stale or foreign group, configuration, or view.
    pub const STALE_AUTHORITY: u16 = 5;
    /// Unknown partition, or fenced owner, producer, or consumer assignment.
    pub const FENCED: u16 = 6;
    /// Invalid sequence, processing cursor, or group start.
    pub const INVALID_POSITION: u16 = 7;
    /// Retry identity conflicts with retained records.
    pub const RETRY_CONFLICT: u16 = 8;
    /// Retry or processing history expired.
    pub const HISTORY_EXPIRED: u16 = 9;
    /// Capacity unavailable.
    pub const CAPACITY: u16 = 10;
    /// Storage or validation uncertainty.
    pub const UNCERTAIN: u16 = 11;
    /// Writer not admitted by the current primary, or reader broker unavailable.
    pub const NOT_ADMITTED: u16 = 12;
    /// Authority changed after admission.
    pub const AUTHORITY_CHANGED: u16 = 13;
    /// Reader offset or retention gap.
    pub const RETENTION_GAP: u16 = 14;
    /// Unknown or replaced subscription generation.
    pub const UNKNOWN_SUBSCRIPTION: u16 = 15;
    /// Requested offset beyond the local confirmed end.
    pub const BEYOND_END: u16 = 16;
    /// Next indivisible record exceeds the read bounds.
    pub const READ_BOUNDS: u16 = 17;
    /// Unknown topic, metadata partition, or routing-watch group.
    pub const UNKNOWN_TOPIC: u16 = 18;
    /// Record ID missing.
    pub const RECORD_MISSING: u16 = 19;
    /// Record ID ambiguous.
    pub const RECORD_AMBIGUOUS: u16 = 20;
    /// Due time past the partition's maximum delay.
    pub const DUE_TOO_LATE: u16 = 21;

    /// What `code` means, for people.
    #[must_use]
    pub const fn meaning(code: u16) -> &'static str {
        match code {
            MALFORMED => "malformed or oversized command",
            UNSUPPORTED => "unsupported command or policy",
            UNAUTHORIZED => "not authorized",
            STALE_AUTHORITY => "outdated group, configuration, or view",
            FENCED => "unknown partition, or another owner took over",
            INVALID_POSITION => "invalid sequence, cursor, or group start",
            RETRY_CONFLICT => "a retry differs from what was stored",
            HISTORY_EXPIRED => "the history of retries or processing expired",
            CAPACITY => "no capacity left",
            UNCERTAIN => "storage or validation left the outcome open",
            NOT_ADMITTED => "the broker does not lead the partition",
            AUTHORITY_CHANGED => "the leader changed meanwhile",
            RETENTION_GAP => "retention removed the records",
            UNKNOWN_SUBSCRIPTION => "unknown or replaced subscription",
            BEYOND_END => "the offset is past the end",
            READ_BOUNDS => "the next record is larger than the reader takes",
            UNKNOWN_TOPIC => "unknown topic or partition",
            RECORD_MISSING => "no record with this ID",
            RECORD_AMBIGUOUS => "several records with this ID",
            DUE_TOO_LATE => "due later than the topic allows",
            _ => "unknown reason",
        }
    }

    /// Whether a NACK with `code` carries an `AuthorityHint` as its detail,
    /// on links that negotiated owner routing.
    #[must_use]
    pub const fn carries_hint(code: u16) -> bool {
        matches!(code, STALE_AUTHORITY | NOT_ADMITTED | AUTHORITY_CHANGED)
    }
}

/// Routing information, never evidence of primary activation or quorum commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthorityHint {
    /// Group/configuration and observed proposed view.
    pub authority: Authority,
    /// Configured primary for that view; clients verify against fixed membership.
    pub primary: NodeId,
}

impl AuthorityHint {
    /// Encode the 48-byte detail carried by authority-related native NACKs.
    pub fn encode(self) -> Result<[u8; 48], NackError> {
        self.validate()?;
        let mut bytes = [0; 48];
        bytes[..16].copy_from_slice(self.authority.group_id.as_bytes());
        bytes[16..24].copy_from_slice(&self.authority.config_epoch.to_be_bytes());
        bytes[24..32].copy_from_slice(&self.authority.view.to_be_bytes());
        bytes[32..].copy_from_slice(self.primary.as_bytes());
        Ok(bytes)
    }

    /// Decode structural fields only. Membership and monotonic-view checks remain
    /// client responsibilities, after verifying the response's session/correlation.
    pub fn decode(bytes: &[u8]) -> Result<Self, NackError> {
        let bytes: &[u8; 48] = bytes.try_into().map_err(|_| NackError::Length)?;
        let hint = Self {
            authority: Authority {
                group_id: GroupId::from_bytes(bytes.array::<0, 16>()),
                config_epoch: bytes.u64_at::<16>(),
                view: bytes.u64_at::<24>(),
            },
            primary: NodeId::from_bytes(bytes.array::<32, 16>()),
        };
        hint.validate()?;
        Ok(hint)
    }

    fn validate(self) -> Result<(), NackError> {
        if self.authority.group_id.as_bytes() == &[0; 16]
            || self.authority.config_epoch == 0
            || self.primary.as_bytes() == &[0; 16]
        {
            return Err(NackError::Authority);
        }
        Ok(())
    }
}

/// Machine-readable next action. Does not describe the outcome of prior attempts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum RetryClass {
    /// Correct the request; repeating unchanged bytes cannot resolve this rejection.
    Permanent = 1,
    /// Retry after local/remote capacity becomes available.
    AfterBackoff = 2,
    /// Refresh group/owner authority without changing append identity.
    AfterAuthorityRefresh = 4,
    /// An admitted attempt may have committed. Reconcile the same identity.
    UnknownOutcome = 5,
}

/// Typed rejection with opaque code-specific detail; unknown codes remain readable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Nack<'a> {
    /// Stable error code, independent of diagnostic text.
    pub code: u16,
    /// Protocol retry classification, never parsed from text.
    pub retry: RetryClass,
    /// Bounded code-specific detail bytes.
    pub detail: &'a [u8],
    /// Optional human-readable UTF-8; never used for decisions.
    pub diagnostic: &'a str,
}

/// Encode a correlated NACK into reserved metadata; payload must be empty.
pub fn encode(
    envelope: Envelope,
    nack: Nack<'_>,
    metadata: &mut Vec<u8>,
    limits: EnvelopeLimits,
) -> Result<[u8; ENVELOPE_BYTES], NackError> {
    command(envelope)?;
    let size = 11_usize
        .checked_add(nack.detail.len())
        .and_then(|n| n.checked_add(nack.diagnostic.len()))
        .ok_or(NackError::Length)?;
    let header = envelope.encode_header(size, 0, limits)?;
    let detail = u32::try_from(nack.detail.len()).map_err(|_| NackError::Length)?;
    let diagnostic = u32::try_from(nack.diagnostic.len()).map_err(|_| NackError::Length)?;
    if metadata.capacity() < size {
        return Err(NackError::Capacity);
    }
    metadata.clear();
    metadata.extend_from_slice(&nack.code.to_be_bytes());
    metadata.push(nack.retry as u8);
    metadata.extend_from_slice(&detail.to_be_bytes());
    metadata.extend_from_slice(nack.detail);
    metadata.extend_from_slice(&diagnostic.to_be_bytes());
    metadata.extend_from_slice(nack.diagnostic.as_bytes());
    Ok(header)
}

/// Decode exact frame lengths without allocating, retaining unknown codes/detail.
pub fn decode(packet: Packet<'_>, limits: EnvelopeLimits) -> Result<Nack<'_>, NackError> {
    command(packet.envelope)?;
    packet
        .envelope
        .validate_frames(packet.metadata.len(), packet.payload.len(), limits)?;
    if !packet.payload.is_empty() {
        return Err(NackError::Command);
    }
    let mut reader = Reader::new(packet.metadata);
    let code = reader.u16()?;
    let retry = match reader.u8()? {
        1 => RetryClass::Permanent,
        2 => RetryClass::AfterBackoff,
        4 => RetryClass::AfterAuthorityRefresh,
        5 => RetryClass::UnknownOutcome,
        _ => return Err(NackError::Command),
    };
    let size = reader.u32()? as usize;
    let detail = reader.take(size)?;
    let size = reader.u32()? as usize;
    let diagnostic = std::str::from_utf8(reader.take(size)?).map_err(|_| NackError::Length)?;
    reader.finish()?;
    Ok(Nack {
        code,
        retry,
        detail,
        diagnostic,
    })
}

fn command(envelope: Envelope) -> Result<(), NackError> {
    if envelope.opcode != Opcode::Nack || !envelope.response || envelope.request_id.is_none() {
        return Err(NackError::Command);
    }
    Ok(())
}

/// Malformed or unencodable negative response.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum NackError {
    /// Zero group, configuration epoch, or primary identity in a routing hint.
    #[error("invalid NACK authority hint")]
    Authority,
    /// Invalid outer command/session/limits.
    #[error(transparent)]
    Envelope(#[from] EnvelopeError),
    /// Wrong direction, opcode, payload, or retry class.
    #[error("invalid NACK command")]
    Command,
    /// Truncated, trailing, oversized, or invalid text bytes.
    #[error("invalid NACK field length")]
    Length,
    /// Caller must reserve sufficient metadata capacity.
    #[error("NACK encode buffer capacity exhausted")]
    Capacity,
}

impl From<LayoutError> for NackError {
    fn from(_: LayoutError) -> Self {
        Self::Length
    }
}
