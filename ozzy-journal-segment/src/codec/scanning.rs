//! Shared scan state for synchronous tooling and cooperative shard recovery.

use super::{
    CodecError, DecodeLimits, DecodedGroup, DecodedOperation, ENTRY_HEADER_BYTES, ENTRY_MAGIC,
    GroupStart, GroupWalk, SEGMENT_DIGEST_RANGE, SEGMENT_HEADER_BYTES, SegmentHeader, all_zero,
    decode::decode_standalone_operation, decode_group, decode_segment_header,
    encode_segment_header, enforce_limit, entry::parse_entry, shared, validate_decode_limits,
};
use crate::cooperative::Budget;
use ozzy_journal::integrity::IntegrityHasher as Hasher;
use ozzy_journal::operation::{ChainPosition, Digest};
use ozzy_proto::layout::Fixed;
use std::borrow::Cow;
use std::ops::{ControlFlow, Range};

#[cfg(test)]
use crate::cooperative::TURN_BYTES;

const ZERO_CHUNK_BYTES: u64 = 64 * 1024;

pub(crate) fn scan(
    input: &[u8],
    first_group_number: u64,
    initial_chain: ChainPosition,
    limits: DecodeLimits,
    damaged_tail: bool,
) -> Result<SegmentScan<'_>, CodecError> {
    let window = Window::whole(input);
    let mut scanner = Scanner::new(
        window,
        window.end(),
        (first_group_number, initial_chain),
        limits,
        damaged_tail,
    )?;
    let mut groups = Vec::new();
    loop {
        match scanner.step(window)? {
            Step::Group(group, _) => groups.push(group),
            Step::Zeros(_) => {}
            Step::Tail(tail) => return Ok(scanner.finish(groups, tail)),
            Step::Need(range) => return Err(beyond(window, range)),
        }
    }
}

/// Yield between bounded scan units, including long unused zero-filled tails.
/// One physical group remains indivisible and is bounded by decoder limits.
/// Encoded and decoded sizes both consume the byte allowance. Cancellation
/// releases private scan state and grants no recovery or repair authority.
pub(crate) async fn scan_segment_async(
    input: &[u8],
    first_group_number: u64,
    initial_chain: ChainPosition,
    limits: DecodeLimits,
) -> Result<SegmentScan<'_>, CodecError> {
    let window = Window::whole(input);
    let mut scanner = Scanner::new(
        window,
        window.end(),
        (first_group_number, initial_chain),
        limits,
        false,
    )?;
    let mut groups = Vec::new();
    let mut budget = Budget::default();
    loop {
        let work = match scanner.step(window)? {
            Step::Group(group, work) => {
                groups.push(group);
                work
            }
            Step::Zeros(work) => work,
            Step::Tail(tail) => return Ok(scanner.finish(groups, tail)),
            Step::Need(range) => return Err(beyond(window, range)),
        };
        budget.charge(work).await;
    }
}

/// A whole segment holds every range a scan of it needs.
fn beyond(window: Window<'_>, range: Range<u64>) -> CodecError {
    CodecError::Truncated {
        object: "segment",
        needed: usize::try_from(range.end).unwrap_or(usize::MAX),
        available: window.bytes.len(),
    }
}

/// Segment bytes a reader holds: `bytes` start at file offset `base`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Window<'a> {
    pub(crate) bytes: &'a [u8],
    pub(crate) base: u64,
}

impl<'a> Window<'a> {
    /// Every byte of a segment.
    pub(crate) const fn whole(bytes: &'a [u8]) -> Self {
        Self { bytes, base: 0 }
    }

    /// The file offset after the last held byte.
    pub(crate) fn end(self) -> u64 {
        self.base + self.bytes.len() as u64
    }

    /// The bytes in `range`, if all of them are held.
    pub(crate) fn get(self, range: Range<u64>) -> Option<&'a [u8]> {
        let start = usize::try_from(range.start.checked_sub(self.base)?).ok()?;
        let end = usize::try_from(range.end.checked_sub(self.base)?).ok()?;
        self.bytes.get(start..end)
    }

    /// The held bytes from `offset` on, if it is held or ends the window.
    fn from(self, offset: u64) -> Option<&'a [u8]> {
        let start = usize::try_from(offset.checked_sub(self.base)?).ok()?;
        self.bytes.get(start..)
    }
}

/// One pass over the groups of a segment file whose bytes arrive in windows,
/// so a scan of a long file need not hold all of it.
pub(crate) struct Scanner {
    header: SegmentHeader,
    limits: DecodeLimits,
    damaged_tail: bool,
    /// Bytes in the file.
    length: u64,
    walk: GroupWalk,
    zero_probe: u64,
    /// Work of a zero probe that found nonzero bytes. The group at the walk
    /// decodes next.
    probed: Option<usize>,
}

/// What one scan step found.
pub(crate) enum Step<'a> {
    /// The window must hold these bytes of the file first.
    Need(Range<u64>),
    /// Zero bytes after the groups so far, and the scan work.
    Zeros(usize),
    /// The next complete group, and the scan work.
    Group(DecodedGroup<'a>, usize),
    /// The bytes after the valid prefix.
    Tail(TailState),
}

impl Scanner {
    /// A scan of a `length`-byte file. `window` holds its header.
    pub(crate) fn new(
        window: Window<'_>,
        length: u64,
        (first_group_number, initial_chain): (u64, ChainPosition),
        limits: DecodeLimits,
        damaged_tail: bool,
    ) -> Result<Self, CodecError> {
        validate_decode_limits(limits)?;
        let header = decode_segment_header(window.from(0).unwrap_or_default())?;
        if length > header.capacity {
            return Err(CodecError::SegmentExceedsCapacity);
        }
        if first_group_number == 0 {
            return Err(CodecError::InvalidGroupNumber);
        }
        let walk = GroupWalk::new(&header, first_group_number, initial_chain);
        Ok(Self {
            header,
            limits,
            damaged_tail,
            length,
            walk,
            zero_probe: SEGMENT_HEADER_BYTES as u64,
            probed: None,
        })
    }

    /// One group or one zero-tail chunk. No header or logical chain is skipped.
    pub(crate) fn step<'a>(&mut self, window: Window<'a>) -> Result<Step<'a>, CodecError> {
        let offset = self.walk.offset;
        if offset == self.length {
            return Ok(Step::Tail(TailState::Clean));
        }
        let remaining = self
            .length
            .checked_sub(offset)
            .and_then(|bytes| usize::try_from(bytes).ok())
            .ok_or(CodecError::LengthOverflow)?;
        let probed = self.probed.take().map_or_else(
            || self.probe_zeros(window, remaining),
            ControlFlow::Continue,
        );
        let checked = match probed {
            ControlFlow::Continue(checked) => checked,
            ControlFlow::Break(step) => return Ok(step),
        };
        let start = self.walk.next_start(self.limits)?;
        let Some(input) = window.from(offset) else {
            self.probed = Some(checked);
            return Ok(Step::Need(
                offset..(offset + ZERO_CHUNK_BYTES).min(self.length),
            ));
        };
        match self.decode(start, input) {
            Ok(group) => {
                let before = self.walk.decoded_body_bytes;
                self.walk.advance(&group, self.limits)?;
                let decoded = self.walk.decoded_body_bytes - before;
                self.zero_probe = self.walk.offset;
                let work = group.consumed_bytes().max(decoded);
                Ok(Step::Group(group, checked.saturating_add(work)))
            }
            // A prefix of a group decodes only as truncated; read more of it.
            Err(CodecError::Truncated { .. }) if window.end() < self.length => {
                self.probed = Some(checked);
                let more = (2 * input.len() as u64).max(ZERO_CHUNK_BYTES);
                Ok(Step::Need(offset..(offset + more).min(self.length)))
            }
            Err(cause @ CodecError::Truncated { .. }) => Ok(Step::Tail(TailState::Truncated {
                bytes: remaining,
                cause,
            })),
            Err(
                cause @ (CodecError::CompressionScratchAllocation(_)
                | CodecError::LimitExceeded { .. }),
            ) => Err(cause),
            // Bytes after the log may hold anything, such as groups from an
            // earlier use of a reused file.
            Err(cause) if self.damaged_tail => Ok(Step::Tail(TailState::Damaged {
                bytes: remaining,
                cause,
            })),
            Err(error) => Err(error),
        }
    }

    /// Decode the group at the walk. The configuration may have lowered the
    /// limits since it was written, which is no reason to end the log there. So
    /// `LimitExceeded` means a valid group of this log. Other bytes above a
    /// limit fail as what they are.
    fn decode<'a>(
        &self,
        start: GroupStart,
        input: &'a [u8],
    ) -> Result<DecodedGroup<'a>, CodecError> {
        let group = decode_group(&self.header, start, input, self.limits);
        if let Err(cause @ CodecError::LimitExceeded { .. }) = group {
            let widest = DecodeLimits::of_segment(self.header.capacity);
            return match decode_group(&self.header, start, input, widest) {
                Err(CodecError::LimitExceeded { .. }) => Err(CodecError::InvalidEntryLength),
                Err(other) => Err(other),
                Ok(_) => Err(cause),
            };
        }
        group
    }

    /// Check the next chunk of a zero run. Nonzero bytes continue with the
    /// work done, and the group at the walk decodes next.
    fn probe_zeros(
        &mut self,
        window: Window<'_>,
        remaining: usize,
    ) -> ControlFlow<Step<'static>, usize> {
        let end = (self.zero_probe + ZERO_CHUNK_BYTES).min(self.length);
        let Some(chunk) = window.get(self.zero_probe..end) else {
            return ControlFlow::Break(Step::Need(self.zero_probe..end));
        };
        if chunk.first() != Some(&0) {
            return ControlFlow::Continue(0);
        }
        if !all_zero(chunk) {
            return ControlFlow::Continue(chunk.len());
        }
        self.zero_probe = end;
        ControlFlow::Break(if end == self.length {
            Step::Tail(TailState::ZeroFilled { bytes: remaining })
        } else {
            Step::Zeros(chunk.len())
        })
    }

    /// The structural digest builder over the header and groups so far.
    pub(crate) fn segment_digest(&self) -> SegmentDigestBuilder {
        self.walk.digest.clone()
    }

    /// The scan result, with `groups` if the caller kept them.
    pub(crate) fn finish(self, groups: Vec<DecodedGroup<'_>>, tail: TailState) -> SegmentScan<'_> {
        SegmentScan {
            header: self.header,
            digest: self.walk.digest.finish(),
            groups,
            decoded_body_bytes: self.walk.decoded_body_bytes,
            valid_bytes: self.walk.offset,
            next_group_number: self.walk.group_number,
            next_chain: self.walk.chain,
            tail,
        }
    }
}

#[cfg(test)]
mod tests;

const SEGMENT_HASH_CONTEXT: &str = "ozzy journal structural segment v2";

/// Complete groups and the first unusable byte found during segment recovery.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentScan<'a> {
    /// Validated physical segment or canonical operation header.
    pub header: SegmentHeader,
    /// Integrity digest bound to this exact object or canonical prefix.
    pub digest: Digest,
    /// Validated complete physical groups in segment order.
    pub groups: Vec<DecodedGroup<'a>>,
    /// Combined canonical body bytes after physical decoding.
    pub decoded_body_bytes: usize,
    /// Physical bytes covered by the exact validated segment prefix.
    pub valid_bytes: u64,
    /// Next consecutive physical write-group number.
    pub next_group_number: u64,
    /// Next canonical operation number and predecessor digest.
    pub next_chain: ChainPosition,
    /// Classification of bytes after the validated physical prefix.
    pub tail: TailState,
}

/// Classification of bytes after the last complete physical group.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TailState {
    /// File ends exactly at a complete group boundary.
    Clean,
    /// Preallocated or otherwise unused zero bytes follow the valid prefix.
    ZeroFilled {
        #[doc = "Physical bytes in the unvalidated segment tail."]
        bytes: usize,
    },
    /// A sequential append ended before its complete seal was present.
    Truncated {
        #[doc = "Physical bytes in the unvalidated segment tail."]
        bytes: usize,
        #[doc = "Physical format or integrity error classifying this tail."]
        cause: CodecError,
    },
    /// Only from recovery of an active segment: a group after the valid prefix
    /// failed to decode, such as an unfinished write or bytes from an earlier
    /// use of the file. `bytes` runs to the end of the input.
    Damaged {
        #[doc = "Physical bytes in the unvalidated segment tail."]
        bytes: usize,
        #[doc = "Physical format or integrity error classifying this tail."]
        cause: CodecError,
    },
}

/// Nonvoting repair only. Discover independently valid entries after damaged
/// framing without granting them authority. The installer must verify exact
/// manifest-anchored canonical history before publishing any recovered bytes.
pub(crate) fn salvage_entries(
    segment: &SegmentHeader,
    input: &[u8],
    first: u64,
    last: u64,
    limits: DecodeLimits,
) -> Result<Vec<DecodedOperation<'static>>, CodecError> {
    validate_decode_limits(limits)?;
    let mut salvaged = Salvaged {
        entries: Vec::new(),
        decoded_bytes: 0,
        limit: limits.max_segment_decoded_body_bytes,
    };
    let mut cursor = SEGMENT_HEADER_BYTES;
    while cursor.saturating_add(ENTRY_HEADER_BYTES) <= input.len() {
        let rest = input.get(cursor..).unwrap_or_default();
        if shared::is_shared(rest)
            && let Ok((_, body)) = shared::parse(rest, limits)
            && let Some(entry) = rest.get(..body.entry_bytes)
            && let Ok(operations) = shared::decode(segment, cursor as u64, entry, limits)
        {
            cursor += body.entry_bytes;
            for operation in operations
                .into_iter()
                .filter(|op| (first..=last).contains(&op.op_number))
            {
                salvaged.keep(operation)?;
            }
            continue;
        }
        if input.get(cursor..cursor + ENTRY_MAGIC.len()) != Some(ENTRY_MAGIC) {
            cursor += 8;
            continue;
        }
        let Ok(parsed) = parse_entry(input, cursor, limits) else {
            cursor += 8;
            continue;
        };
        let start = cursor;
        cursor = parsed.end;
        if parsed.op_number < first || parsed.op_number > last {
            continue;
        }
        let Some(Ok(operation)) = input
            .get(start..cursor)
            .map(|entry| decode_standalone_operation(segment, start as u64, entry, limits))
        else {
            continue;
        };
        salvaged.keep(operation)?;
    }
    Ok(salvaged.entries)
}

/// Salvaged operations with owned bodies, bounded by combined decoded bytes.
struct Salvaged {
    entries: Vec<DecodedOperation<'static>>,
    decoded_bytes: usize,
    limit: usize,
}

impl Salvaged {
    fn keep(&mut self, operation: DecodedOperation<'_>) -> Result<(), CodecError> {
        self.decoded_bytes = self
            .decoded_bytes
            .checked_add(operation.body.len())
            .ok_or(CodecError::LengthOverflow)?;
        enforce_limit(
            "salvaged decoded body bytes",
            self.decoded_bytes,
            self.limit,
        )?;
        self.entries.push(DecodedOperation {
            body: Cow::Owned(operation.body.into_owned()),
            ..operation
        });
        Ok(())
    }
}

/// Scan a segment without skipping an invalid physical group.
///
/// Only an end-of-file truncation is classified as a repairable crash tail.
/// Digest, padding, chain, and other structural failures remain corruption.
pub fn scan_segment(
    input: &[u8],
    first_group_number: u64,
    initial_chain: ChainPosition,
    limits: DecodeLimits,
) -> Result<SegmentScan<'_>, CodecError> {
    scan(input, first_group_number, initial_chain, limits, false)
}

#[derive(Clone)]
pub(crate) struct SegmentDigestBuilder {
    hasher: Hasher,
}

impl std::fmt::Debug for SegmentDigestBuilder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SegmentDigestBuilder")
            .field("digest", &self.finish())
            .finish()
    }
}

impl SegmentDigestBuilder {
    pub(crate) fn new(header: &SegmentHeader) -> Self {
        let header_bytes = encode_segment_header(header);
        let header_digest =
            Digest::from_bytes(header_bytes.array::<{ SEGMENT_DIGEST_RANGE.start }, 32>());
        let mut hasher = Hasher::new(SEGMENT_HASH_CONTEXT);
        hasher.update(header_digest.as_bytes());
        Self { hasher }
    }

    pub(crate) fn push(&mut self, group_digest: Digest) {
        self.hasher.update(group_digest.as_bytes());
    }

    pub(crate) fn finish(&self) -> Digest {
        self.hasher.finish()
    }
}
