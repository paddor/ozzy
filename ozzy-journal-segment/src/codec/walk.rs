//! One walk over a segment's physical groups. Every reader of segment bytes
//! advances through it, so all of them check the same group count, decoded
//! body bytes, group numbers and chain.

use super::{
    CodecError, DecodeLimits, DecodedGroup, GroupStart, SEGMENT_HEADER_BYTES, SegmentDigestBuilder,
    SegmentHeader, SegmentScan,
};
use ozzy_journal::operation::ChainPosition;

/// Where a walk over one segment's groups stands, and what it read so far.
#[derive(Debug, Clone)]
pub(crate) struct GroupWalk {
    /// First byte of the next group.
    pub(crate) offset: u64,
    /// Number of the next group.
    pub(crate) group_number: u64,
    /// Chain position before the next group's first operation.
    pub(crate) chain: ChainPosition,
    /// Groups read so far.
    pub(crate) groups: usize,
    /// Decoded body bytes read so far.
    pub(crate) decoded_body_bytes: usize,
    /// Structural digest of the header and the groups read so far.
    pub(crate) digest: SegmentDigestBuilder,
}

impl GroupWalk {
    /// A walk from the first group of the segment with `header`.
    pub(crate) fn new(
        header: &SegmentHeader,
        first_group_number: u64,
        first_chain: ChainPosition,
    ) -> Self {
        Self {
            offset: SEGMENT_HEADER_BYTES as u64,
            group_number: first_group_number,
            chain: first_chain,
            groups: 0,
            decoded_body_bytes: 0,
            digest: SegmentDigestBuilder::new(header),
        }
    }

    /// The walk at the end of `scan`, to read groups appended after it.
    pub(crate) fn after(scan: &SegmentScan<'_>) -> Self {
        let mut digest = SegmentDigestBuilder::new(&scan.header);
        for group in &scan.groups {
            digest.push(group.digest);
        }
        Self {
            offset: scan.valid_bytes,
            group_number: scan.next_group_number,
            chain: scan.next_chain,
            groups: scan.groups.len(),
            decoded_body_bytes: scan.decoded_body_bytes,
            digest,
        }
    }

    /// Where the next group starts, unless the segment already holds its
    /// limit of groups. Decode the group from there with `decode_group`.
    pub(crate) fn next_start(&self, limits: DecodeLimits) -> Result<GroupStart, CodecError> {
        if self.groups >= limits.max_groups {
            return Err(CodecError::LimitExceeded {
                kind: "physical group count",
                actual: self.groups + 1,
                limit: limits.max_groups,
            });
        }
        Ok(GroupStart::new(self.group_number, self.offset, self.chain))
    }

    /// Take `group`, decoded at `next_start`: charge its bodies to the
    /// segment's decoded body limit and move past it.
    pub(crate) fn advance(
        &mut self,
        group: &DecodedGroup<'_>,
        limits: DecodeLimits,
    ) -> Result<(), CodecError> {
        let decoded = group
            .operations
            .iter()
            .try_fold(self.decoded_body_bytes, |total, operation| {
                total.checked_add(operation.body.len())
            })
            .ok_or(CodecError::LengthOverflow)?;
        if decoded > limits.max_segment_decoded_body_bytes {
            return Err(CodecError::SegmentDecodedBodyLimit {
                actual: decoded,
                limit: limits.max_segment_decoded_body_bytes,
            });
        }
        self.group_number = self
            .group_number
            .checked_add(1)
            .ok_or(CodecError::InvalidGroupNumber)?;
        self.offset = group.end_offset;
        self.chain = group.next_chain;
        self.groups += 1;
        self.decoded_body_bytes = decoded;
        self.digest.push(group.digest);
        Ok(())
    }
}
