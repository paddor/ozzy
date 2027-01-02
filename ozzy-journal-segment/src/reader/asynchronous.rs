use super::{
    Bytes, DecodeLimits, IndexSource, IndexedReadError, IndexedRecord, OffsetIndexEntry,
    OperationLimits, SEGMENT_HEADER_BYTES, decode_body, decode_segment_header, validate_location,
    validate_operation_location, validate_source_header,
};
use crate::async_files::Access;
use crate::{
    DecodedOperation, OperationIndexEntry, OperationLocation, SegmentHeader,
    decode_indexed_operation,
};
use ozzy_journal::operation::{OperationKind, decode_operation_body};
use std::{collections::VecDeque, path::PathBuf};

/// Bytes read at once to serve several operations. A partition with room for
/// the most reads that far, one of many with little memory the least.
const RUN_BYTES: std::ops::RangeInclusive<u64> = 64 * 1024..=256 * 1024;

/// Loads the operations of one selection, in file order. Those near each
/// other come from one file read, not two for each: its own and the header's.
pub(crate) struct Extents<'a> {
    reader: ExtentReader<'a>,
    /// Operations the selection may still ask for.
    ahead: VecDeque<OperationLocation>,
    run: Option<Run>,
    /// Where the last operation loaded from `run` ends.
    loaded: u64,
    /// Most bytes one read may cover to serve several operations.
    run_bytes: u64,
}

/// One file read: the segment's header and the operations from `start` on.
#[derive(Debug)]
pub(crate) struct Run {
    segment: u64,
    header: SegmentHeader,
    start: u64,
    bytes: Bytes,
}

impl Run {
    pub(crate) const fn segment(&self) -> u64 {
        self.segment
    }

    /// The bytes at `location`, if this run holds them. Part of a run is
    /// copied, so an operation that outlives the run does not keep all of it.
    fn held(&self, location: OperationLocation) -> Option<Bytes> {
        if location.segment_id != self.segment {
            return None;
        }
        let from = usize::try_from(location.entry_offset.checked_sub(self.start)?).ok()?;
        let to = from.checked_add(usize::try_from(location.entry_bytes).ok()?)?;
        let extent = self.bytes.get(from..to)?;
        Some(if extent.len() == self.bytes.len() {
            self.bytes.clone()
        } else {
            Bytes::copy_from_slice(extent)
        })
    }

    fn end(&self) -> u64 {
        self.start.saturating_add(self.bytes.len() as u64)
    }
}

impl<'a> Extents<'a> {
    /// Load from `run` first, which an earlier selection left. `memory` is
    /// what the caller may keep between selections.
    pub(crate) fn new(
        reader: ExtentReader<'a>,
        ahead: impl Iterator<Item = OperationLocation>,
        run: Option<Run>,
        memory: usize,
    ) -> Self {
        Self {
            reader,
            ahead: ahead.collect(),
            run,
            loaded: 0,
            run_bytes: (memory as u64).clamp(*RUN_BYTES.start(), *RUN_BYTES.end()),
        }
    }

    /// The last read, with its bytes if it holds more than was loaded from it.
    /// Selections of compressed batches may end after each, so the next one goes
    /// on here.
    pub(crate) fn rest(self) -> Option<Run> {
        let loaded = self.loaded;
        self.run.map(|run| {
            if loaded < run.end() {
                return run;
            }
            Run {
                bytes: Bytes::new(),
                ..run
            }
        })
    }

    /// Load the operation holding `entry`.
    pub(crate) async fn load(
        &mut self,
        entry: OffsetIndexEntry,
    ) -> Result<super::CachedOperation, IndexedReadError> {
        let location = validate_location(self.reader.source, entry, self.reader.decode)?;
        while (self.ahead.front()).is_some_and(|next| next.entry_offset <= location.entry_offset) {
            self.ahead.pop_front();
        }
        // The digest in `location` proves the bytes. Those of an earlier
        // selection that do not match are read again, not taken for damage.
        let (kind, body) = if let Some(Ok(operation)) = self.decode(location) {
            operation
        } else {
            self.fill(location).await?;
            self.decode(location)
                .ok_or(IndexedReadError::InvalidLocation)??
        };
        self.loaded = location.entry_offset.saturating_add(location.entry_bytes);
        super::CachedOperation::from_body(entry, kind, body, self.reader.operations)
    }

    fn decode(
        &self,
        location: OperationLocation,
    ) -> Option<Result<(OperationKind, Bytes), IndexedReadError>> {
        let run = self.run.as_ref()?;
        let extent = run.held(location)?;
        Some(decode_body(
            &run.header,
            location,
            &extent,
            self.reader.decode,
        ))
    }

    /// Read `first` and the operations close behind it. One larger than a
    /// quarter of a read is read alone: joining it would save little.
    async fn fill(&mut self, first: OperationLocation) -> Result<(), IndexedReadError> {
        let mut end = first.entry_offset + first.entry_bytes;
        for next in &self.ahead {
            let next = validate_operation_location(self.reader.source, *next, self.reader.decode)?;
            let next_end = next.entry_offset + next.entry_bytes;
            if next.entry_bytes > self.run_bytes / 4
                || next_end - first.entry_offset > self.run_bytes
            {
                break;
            }
            end = end.max(next_end);
        }
        let count = usize::try_from(end - first.entry_offset)
            .map_err(|_| IndexedReadError::InvalidLocation)?;
        // A segment never changes its header, and digests prove what is read.
        let known = (self.run.take())
            .filter(|run| run.segment == first.segment_id)
            .map(|run| run.header);
        let (header, bytes) = match known {
            Some(header) => (header, self.reader.bytes(first.entry_offset, count).await?),
            None => self.reader.span(first.entry_offset, count).await?,
        };
        self.run = Some(Run {
            segment: first.segment_id,
            header,
            start: first.entry_offset,
            bytes: Bytes::from(bytes),
        });
        Ok(())
    }
}

/// One protected segment file and the bounds for decoding its extents.
pub(crate) struct ExtentReader<'a> {
    pub(crate) access: &'a Access,
    pub(crate) path: PathBuf,
    pub(crate) source: IndexSource,
    pub(crate) decode: DecodeLimits,
    pub(crate) operations: OperationLimits,
    pub(crate) chunk: usize,
}

impl ExtentReader<'_> {
    /// Revalidate a control-operation retry from exact indexed bytes. Returned body
    /// owns only its bounded decoded operation, not the surrounding file extent.
    pub(crate) async fn control(
        self,
        entry: OperationIndexEntry,
    ) -> Result<DecodedOperation<'static>, IndexedReadError> {
        let operations = self.operations;
        let operation = self.operation(entry.location).await?;
        if decode_operation_body(operation.kind, operation.body.as_ref(), operations)?
            .operation_id()
            != Some(entry.operation_id)
        {
            return Err(IndexedReadError::LocationMismatch);
        }
        Ok(operation)
    }

    /// Verify one numeric selector against authoritative framing and logical digest.
    /// The caller validates the returned operation body for its own purpose.
    pub(crate) async fn operation(
        self,
        location: OperationLocation,
    ) -> Result<DecodedOperation<'static>, IndexedReadError> {
        let location = validate_operation_location(self.source, location, self.decode)?;
        let (header, bytes) = self.extent(location).await?;
        self.verified(&header, location, &bytes)
    }

    /// Verify several operations of this segment, in file order, from one
    /// read of the span that holds them. Operations of one shared extent
    /// repeat its location.
    pub(crate) async fn operations(
        self,
        locations: &[OperationLocation],
    ) -> Result<Vec<DecodedOperation<'static>>, IndexedReadError> {
        let header = self.header().await?;
        self.span_operations(&header, locations).await
    }

    /// `operations` once the header is known, which a segment never changes.
    pub(crate) async fn span_operations(
        &self,
        header: &SegmentHeader,
        locations: &[OperationLocation],
    ) -> Result<Vec<DecodedOperation<'static>>, IndexedReadError> {
        let mut previous: Option<OperationLocation> = None;
        let mut end = 0;
        for location in locations {
            let location = validate_operation_location(self.source, *location, self.decode)?;
            let shared = previous.is_some_and(|previous| {
                (previous.entry_offset, previous.entry_bytes)
                    == (location.entry_offset, location.entry_bytes)
            });
            if location.entry_offset < end && !shared {
                return Err(IndexedReadError::InvalidLocation);
            }
            end = location.entry_offset + location.entry_bytes;
            previous = Some(location);
        }
        let start = locations
            .first()
            .ok_or(IndexedReadError::InvalidSelector)?
            .entry_offset;
        let length = usize::try_from(end - start).map_err(|_| IndexedReadError::InvalidLocation)?;
        let bytes = self.bytes(start, length).await?;
        locations
            .iter()
            .map(|location| {
                let at = usize::try_from(location.entry_offset - start)
                    .map_err(|_| IndexedReadError::InvalidLocation)?;
                let count = usize::try_from(location.entry_bytes)
                    .map_err(|_| IndexedReadError::InvalidLocation)?;
                self.verified(header, *location, &bytes[at..at + count])
            })
            .collect()
    }

    /// Decode one validated extent and check it against its location.
    fn verified(
        &self,
        header: &SegmentHeader,
        location: OperationLocation,
        extent: &[u8],
    ) -> Result<DecodedOperation<'static>, IndexedReadError> {
        let operation = decode_indexed_operation(
            header,
            location.entry_offset,
            extent,
            location.op_number,
            self.decode,
        )?;
        if operation.entry_bytes != location.entry_bytes
            || operation.op_number != location.op_number
            || operation.digest != location.operation_digest
        {
            return Err(IndexedReadError::LocationMismatch);
        }
        Ok(DecodedOperation {
            body: std::borrow::Cow::Owned(operation.body.into_owned()),
            ..operation
        })
    }

    pub(crate) async fn load(
        &self,
        entry: OffsetIndexEntry,
    ) -> Result<super::CachedOperation, IndexedReadError> {
        let location = validate_location(self.source, entry, self.decode)?;
        let (header, bytes) = self.extent(location).await?;
        let (kind, body) = decode_body(&header, location, &Bytes::from(bytes), self.decode)?;
        super::CachedOperation::from_body(entry, kind, body, self.operations)
    }

    /// Read an enclosing operation once for all requested selectors. Returned
    /// parts own only their payload bytes, even when a byte-limited caller trims
    /// this result to a small prefix.
    pub(crate) async fn records(
        &self,
        entries: &[OffsetIndexEntry],
    ) -> Result<Vec<IndexedRecord>, IndexedReadError> {
        let entry = *entries.first().ok_or(IndexedReadError::InvalidSelector)?;
        if entries
            .iter()
            .any(|other| other.location.operation != entry.location.operation)
        {
            return Err(IndexedReadError::InvalidLocation);
        }
        self.load(entry).await?.materialize(entries, true)
    }

    /// Load one exact indexed extent after its caller validated the location.
    async fn extent(
        &self,
        location: OperationLocation,
    ) -> Result<(SegmentHeader, Vec<u8>), IndexedReadError> {
        let count =
            usize::try_from(location.entry_bytes).map_err(|_| IndexedReadError::InvalidLocation)?;
        self.span(location.entry_offset, count).await
    }

    /// Load the segment header and a span of validated extents.
    async fn span(
        &self,
        offset: u64,
        count: usize,
    ) -> Result<(SegmentHeader, Vec<u8>), IndexedReadError> {
        let header = self.header().await?;
        Ok((header, self.bytes(offset, count).await?))
    }

    /// Load the segment header and check that the file is the expected one.
    pub(crate) async fn header(&self) -> Result<SegmentHeader, IndexedReadError> {
        let file = self
            .access
            .read_handle(self.path.clone(), self.source)
            .await?;
        let length = self.access.length(&file).await?;
        let header_bytes = self
            .access
            .read_range(&file, 0, SEGMENT_HEADER_BYTES, self.chunk)
            .await?;
        let header = decode_segment_header(&header_bytes)?;
        validate_source_header(&header, self.source, length)?;
        Ok(header)
    }

    /// Load a span of validated extents of a segment whose header is known.
    async fn bytes(&self, offset: u64, count: usize) -> Result<Vec<u8>, IndexedReadError> {
        let file = self
            .access
            .read_handle(self.path.clone(), self.source)
            .await?;
        Ok(self
            .access
            .read_range(&file, offset, count, self.chunk)
            .await?)
    }
}
