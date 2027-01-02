//! Detached reads of operations at the extents their writes returned, with no
//! index snapshot.

use super::{Journal, Scope, Source, sources::extent_reader};
use crate::JournalIndexError as Error;
use crate::retention::PreparedSegmentLease;
use crate::{DecodedOperation, DirectoryError, OperationLocation};
use ozzy_journal::progress::JournalGeneration;

/// Where one operation was written: the writer incarnation, the segment
/// file, and the extent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WrittenOperation {
    /// Writer incarnation that wrote it.
    pub generation: JournalGeneration,
    /// File generation of its segment then.
    pub file_generation: u64,
    /// Its extent and identity.
    pub location: OperationLocation,
}

/// Bytes that one read spans at most, unless its one operation is larger.
const SPAN_BYTES: u64 = 256 * 1024;

/// Bytes between two operations that one read takes along. To copy these costs
/// less than another read.
const GAP_BYTES: u64 = 32 * 1024;

/// One captured read of an operation and others close behind it. Their segment
/// stays protected until it settles; execution borrows no journal owner.
#[derive(Debug)]
pub struct OperationRead {
    scope: Scope,
    source: Source,
    generation: JournalGeneration,
    /// In file order.
    locations: Vec<OperationLocation>,
    _lease: PreparedSegmentLease,
}

impl Journal {
    /// The active segment's operations at `locations`, as just written.
    pub fn written_operations<'a>(
        &self,
        locations: &'a [OperationLocation],
    ) -> impl Iterator<Item = WrittenOperation> + 'a {
        let generation = self.writer.written_position().generation();
        let file_generation = self
            .manifest
            .segments
            .last()
            .map_or(0, |reference| reference.file_generation);
        locations.iter().map(move |&location| WrittenOperation {
            generation,
            file_generation,
            location,
        })
    }

    /// Capture a read of `written`, or `None` once another writer, file, or
    /// retirement replaced it.
    pub fn prepare_operation_read(
        &self,
        written: WrittenOperation,
    ) -> Result<Option<OperationRead>, Error> {
        self.healthy()?;
        let id = written.location.segment_id;
        if written.generation != self.writer.written_position().generation() {
            return Ok(None);
        }
        let Ok(at) = self
            .manifest
            .segments
            .binary_search_by_key(&id, |reference| reference.segment_id)
        else {
            return Ok(None);
        };
        let reference = self.manifest.segments[at];
        if reference.file_generation != written.file_generation {
            return Ok(None);
        }
        let source = if reference.sealed.is_none() {
            // A roll in progress moves the active source.
            let Ok(Some(source)) = self.record_source() else {
                return Ok(None);
            };
            source
        } else {
            self.sealed_record_source(id)?
        };
        let lease = self
            .run
            .pins
            .protect_prepared_segment(id)
            .map_err(DirectoryError::from)?;
        Ok(Some(OperationRead {
            scope: self.read_scope(),
            source,
            generation: written.generation,
            locations: vec![written.location],
            _lease: lease,
        }))
    }
}

impl OperationRead {
    /// Read `next` along with the operations before it. `false` if it is
    /// elsewhere or too far behind them, so it needs a read of its own.
    pub fn join(&mut self, next: WrittenOperation) -> bool {
        let (Some(first), Some(last)) = (self.locations.first(), self.locations.last()) else {
            return false;
        };
        let reference = self.source.reference;
        let at = next.location;
        let extent = |it: &OperationLocation| (it.entry_offset, it.entry_bytes);
        let end = last.entry_offset + last.entry_bytes;
        let gap = at.entry_offset.checked_sub(end);
        let close = extent(last) == extent(&at) || gap.is_some_and(|gap| gap <= GAP_BYTES);
        let joins = next.generation == self.generation
            && at.segment_id == reference.segment_id
            && next.file_generation == reference.file_generation
            && at.op_number > last.op_number
            && close
            && at.entry_bytes <= SPAN_BYTES
            && at.entry_offset + at.entry_bytes - first.entry_offset <= SPAN_BYTES;
        if joins {
            self.locations.push(at);
        }
        joins
    }

    /// Read the operations and verify their framing, numbers, and digests.
    pub async fn read(self) -> Result<Vec<DecodedOperation<'static>>, Error> {
        let scope = &self.scope;
        Ok(
            extent_reader(&scope.access, &scope.root, self.source, scope.limits)
                .operations(&self.locations)
                .await?,
        )
    }
}
