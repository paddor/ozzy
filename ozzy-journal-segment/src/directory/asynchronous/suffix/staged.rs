//! How a staged log fills its segments. Each write group is padded to the write
//! alignment, and transfer chunks are smaller than the groups their source
//! wrote. So small chunks share a group, and a chunk that does not fit the rest
//! of a segment is split there. Otherwise a staged log could need more segments
//! than its source, and more than a store may select.

use super::{Error, Installer, streaming::Chunk};
use crate::codec::{aligned_group_bytes, encoded_entry_len};
use crate::metadata::position_before;
use crate::suffix::OwnedOperation;
use crate::{CanonicalOperation, ChainPosition, Digest, SEGMENT_HEADER_BYTES, SuffixStreamLimits};

/// Body bytes from which the padding of a group no longer counts.
const FULL_GROUP_BYTES: usize = 128 * 1024;

/// Validated operations at the end of the staged log that no file holds yet.
#[derive(Debug, Default)]
pub(super) struct Gathered {
    operations: Vec<OwnedOperation>,
    digests: Vec<Digest>,
    body_bytes: usize,
    end: Option<ChainPosition>,
}

impl Gathered {
    fn add(&mut self, operations: &[CanonicalOperation<'_>], digests: &[Digest]) {
        let copies = operations.iter().map(OwnedOperation::copied);
        self.operations.extend(copies);
        self.digests.extend_from_slice(digests);
        self.body_bytes += body_bytes(operations);
    }
}

fn body_bytes(operations: &[CanonicalOperation<'_>]) -> usize {
    operations
        .iter()
        .map(|operation| operation.body.len())
        .sum()
}

/// Whether `count` operations with `body_bytes` make a group that is worth
/// writing before the log ends.
fn is_full(count: usize, body_bytes: usize, limits: SuffixStreamLimits) -> bool {
    count >= limits.max_group_operations
        || body_bytes >= limits.max_group_body_bytes.min(FULL_GROUP_BYTES)
}

impl Installer {
    /// The end of the staged log, with what is not written yet.
    pub(super) fn staged_end(&self) -> ChainPosition {
        let written = self.writer.written_position().next_chain();
        self.gathered.end.unwrap_or(written)
    }

    /// Take the chunk that `body_digests` belongs to. What makes no full group
    /// with all that waits already stays in memory until the log ends.
    pub(super) async fn stage(
        &mut self,
        operations: &[CanonicalOperation<'_>],
        chunk: &Chunk,
    ) -> Result<(), Error> {
        let limits = self.request.limits;
        let count = self.gathered.operations.len() + operations.len();
        let bytes = self.gathered.body_bytes + chunk.body_bytes;
        let last = position_before(chunk.end)? == self.request.accepted;
        if last || is_full(count, bytes, limits) {
            let digests = std::mem::take(&mut self.body_digests);
            let written = self.write_with(operations, &digests, last).await;
            self.body_digests = digests;
            written?;
        } else {
            self.gathered.add(operations, &self.body_digests);
        }
        self.gathered.end = Some(chunk.end);
        Ok(())
    }

    /// Write what waits in memory and then `operations`.
    async fn write_with(
        &mut self,
        operations: &[CanonicalOperation<'_>],
        digests: &[Digest],
        all: bool,
    ) -> Result<(), Error> {
        let gathered = std::mem::take(&mut self.gathered);
        if gathered.operations.is_empty() {
            return self.write(operations, digests, all).await;
        }
        let waiting = gathered.operations.iter().map(OwnedOperation::borrowed);
        let operations: Vec<_> = waiting.chain(operations.iter().copied()).collect();
        let digests = [&gathered.digests, digests].concat();
        self.write(&operations, &digests, all).await
    }

    /// Write `operations` in groups as large as the limits and the segments
    /// allow. Unless `all` must go, the rest that makes no full group waits.
    async fn write(
        &mut self,
        mut operations: &[CanonicalOperation<'_>],
        mut digests: &[Digest],
        all: bool,
    ) -> Result<(), Error> {
        while !operations.is_empty() {
            let limits = self.request.limits;
            if !all && !is_full(operations.len(), body_bytes(operations), limits) {
                self.gathered.add(operations, digests);
                break;
            }
            let fitting = self.fitting(operations)?;
            if fitting == 0 && self.writer.written_position().end_offset() > EMPTY {
                self.roll().await?;
                continue;
            }
            // Compressed, the operation may still fit an empty segment.
            let (group, rest) = operations.split_at(fitting.max(1));
            let (group_digests, rest_digests) = digests.split_at(group.len());
            self.writer
                .append_with_limits_and_digests(
                    group,
                    group_digests,
                    self.request.replacement.body_encoding,
                    Some(self.journal.limits.decode),
                )
                .await?;
            (operations, digests) = (rest, rest_digests);
        }
        Ok(())
    }

    /// How many of `operations` one group may hold in the rest of the segment.
    fn fitting(&self, operations: &[CanonicalOperation<'_>]) -> Result<usize, Error> {
        let limits = self.request.limits;
        let decode = self.journal.limits.decode;
        let written = self.writer.written_position();
        let first = super::super::active_segment(&self.segments)?.first_group_number;
        if written.group_number() - (first - 1) >= decode.max_groups as u64 {
            return Ok(0);
        }
        let capacity = self.writer.header().capacity() - written.end_offset();
        let decoded = decode
            .max_segment_decoded_body_bytes
            .saturating_sub(written.decoded_body_bytes());
        let bodies = decoded.min(limits.max_group_body_bytes);
        let (mut entry_bytes, mut body_bytes) = (0, 0);
        let operations = operations.iter().take(limits.max_group_operations);
        for (count, operation) in operations.clone().enumerate() {
            entry_bytes += encoded_entry_len(operation.body.len())?;
            body_bytes += operation.body.len();
            if body_bytes > bodies || aligned_group_bytes(entry_bytes)? as u64 > capacity {
                return Ok(count);
            }
        }
        Ok(operations.len())
    }
}

/// The end of a segment without a group.
const EMPTY: u64 = SEGMENT_HEADER_BYTES as u64;
