//! Detached reads of operations at the extents their writes returned, with no
//! index snapshot.

use super::{Journal, Scope, Source, sources::extent_reader};
use crate::JournalIndexError as Error;
use crate::reader::asynchronous::ExtentReader;
use crate::retention::PreparedSegmentLease;
use crate::{DecodedOperation, DirectoryError, OperationLocation, SegmentHeader};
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

/// Captured reads of operations in one segment. The segment stays protected
/// until they settle; execution borrows no journal owner.
#[derive(Debug)]
pub struct OperationRead {
    scope: Scope,
    source: Source,
    generation: JournalGeneration,
    /// In file order. One read takes each span.
    spans: Vec<Vec<OperationLocation>>,
    _lease: PreparedSegmentLease,
}

/// Reads of operations in one segment whose header was read and checked.
#[derive(Debug)]
pub struct OpenOperationRead {
    read: OperationRead,
    header: SegmentHeader,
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
            spans: vec![vec![written.location]],
            _lease: lease,
        }))
    }
}

impl OperationRead {
    /// Read `next` too, along with the operations before it if it lies close
    /// behind them. `false` if it is in another file or not behind them.
    pub fn join(&mut self, next: WrittenOperation) -> bool {
        let Some(span) = self.spans.last_mut() else {
            return false;
        };
        let (Some(first), Some(last)) = (span.first(), span.last()) else {
            return false;
        };
        let reference = self.source.reference;
        let at = next.location;
        let extent = |it: &OperationLocation| (it.entry_offset, it.entry_bytes);
        let shared = extent(last) == extent(&at);
        let gap = at
            .entry_offset
            .checked_sub(last.entry_offset + last.entry_bytes);
        if next.generation != self.generation
            || at.segment_id != reference.segment_id
            || next.file_generation != reference.file_generation
            || at.op_number <= last.op_number
            || (gap.is_none() && !shared)
        {
            return false;
        }
        let close = gap.is_some_and(|gap| gap <= GAP_BYTES)
            && at.entry_offset + at.entry_bytes - first.entry_offset <= SPAN_BYTES;
        if shared || close {
            span.push(at);
        } else {
            self.spans.push(vec![at]);
        }
        true
    }

    /// Read the header of the segment and check it.
    pub async fn open(self) -> Result<OpenOperationRead, Error> {
        let header = self.reader().header().await?;
        Ok(OpenOperationRead { read: self, header })
    }

    fn reader(&self) -> ExtentReader<'_> {
        let scope = &self.scope;
        extent_reader(&scope.access, &scope.root, self.source, scope.limits)
    }
}

impl OpenOperationRead {
    /// Read the operations and verify their framing, numbers, and digests.
    /// Each item is one read, of those that lie close together.
    pub fn reads(
        &self,
    ) -> impl Iterator<Item = impl Future<Output = Result<Vec<DecodedOperation<'static>>, Error>>>
    {
        self.read.spans.iter().map(async |span| {
            let reader = self.read.reader();
            Ok(reader.span_operations(&self.header, span).await?)
        })
    }
}
