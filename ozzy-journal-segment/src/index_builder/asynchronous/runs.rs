use super::{
    Access, IndexBuildError, IndexFileError, OrderedRun, PendingRuns, RowBase, RunKind,
    SectionRuns, Workspace,
};
use crate::index_file::{
    compare_operation_entries, compare_schedule_entries, encode_batch_entry,
    encode_operation_entry, encode_operation_location, encode_schedule_entry,
};
use crate::{
    BATCH_INDEX_ENTRY_BYTES, BatchIndexEntry, OPERATION_INDEX_ENTRY_BYTES,
    OPERATION_LOCATION_BYTES, OperationIndexEntry, OperationLocation, SCHEDULE_INDEX_ENTRY_BYTES,
    ScheduleIndexEntry,
};
use ozzy_io::{Handle, OpenMode, Operation};
use ozzy_journal::integrity::IntegrityHasher;
use std::{cmp::Ordering, path::PathBuf};

/// Rows written to a file in chunks.
pub(super) struct Output<'a> {
    access: &'a Access,
    file: &'a Handle,
    chunk: usize,
    buffer: Vec<u8>,
    /// Leading `buffer` bytes already written. Only a kept image has any.
    written: usize,
    offset: u64,
    /// Hash of the written bytes, which `buffer` keeps, for a complete
    /// index file.
    image: Option<IntegrityHasher>,
    /// End of the bytes whose writeback has started. Runs write behind too:
    /// an active segment's runs live for minutes, and under even load every
    /// partition writes and merges them at once, so the kernel would flush
    /// hundreds of megabytes together and hold every append sync behind it.
    started: u64,
}

/// Bytes of an index file or run written between write-behinds. Each build
/// then keeps at most two such ranges in flight on the device.
const WRITE_BEHIND_BYTES: u64 = 256 * 1024;

impl<'a> Output<'a> {
    pub(super) fn new(access: &'a Access, file: &'a Handle, chunk: usize) -> Self {
        Self::at(access, file, chunk, 0)
    }
    fn at(access: &'a Access, file: &'a Handle, chunk: usize, offset: u64) -> Self {
        Self {
            access,
            file,
            chunk,
            buffer: Vec::with_capacity(chunk),
            written: 0,
            offset,
            image: None,
            started: 0,
        }
    }
    /// An output that also keeps and hashes its `bytes` bytes, so the
    /// complete file needs no reading back.
    pub(super) fn image(access: &'a Access, file: &'a Handle, chunk: usize, bytes: usize) -> Self {
        Self {
            buffer: Vec::with_capacity(bytes),
            image: Some(IntegrityHasher::new(super::INDEX_HASH_CONTEXT)),
            ..Self::at(access, file, chunk, 0)
        }
    }
    pub(super) const fn position(&self) -> u64 {
        self.offset
    }
    /// Bytes pushed so far, written or not.
    pub(super) fn pushed(&self) -> u64 {
        self.offset + (self.buffer.len() - self.written) as u64
    }
    /// Append `row` without awaiting when it fits before the chunk fills.
    /// `false` leaves the output unchanged; `push` then flushes.
    fn buffer_row(&mut self, row: &[u8]) -> bool {
        if self.buffer.len() - self.written + row.len() >= self.chunk {
            return false;
        }
        self.buffer.extend_from_slice(row);
        true
    }
    /// Append one row, flushing a full chunk.
    async fn push_row(&mut self, row: &[u8]) -> Result<(), IndexBuildError> {
        if self.buffer_row(row) {
            return Ok(());
        }
        self.push(row).await
    }
    pub(super) async fn push(&mut self, mut bytes: &[u8]) -> Result<(), IndexBuildError> {
        while !bytes.is_empty() {
            let pending = self.buffer.len() - self.written;
            let count = bytes.len().min(self.chunk - pending);
            self.buffer.extend_from_slice(&bytes[..count]);
            bytes = &bytes[count..];
            if pending + count == self.chunk {
                self.flush().await?;
            }
        }
        Ok(())
    }
    pub(super) async fn flush(&mut self) -> Result<(), IndexBuildError> {
        let pending = &self.buffer[self.written..];
        if pending.is_empty() {
            return Ok(());
        }
        self.access
            .write_all(self.file, self.offset, pending)
            .await?;
        self.offset = self
            .offset
            .checked_add(pending.len() as u64)
            .ok_or(IndexFileError::LengthOverflow)?;
        match &mut self.image {
            Some(hasher) => {
                hasher.update(pending);
                self.written = self.buffer.len();
            }
            None => self.buffer.clear(),
        }
        if self.offset - self.started >= WRITE_BEHIND_BYTES {
            self.write_behind().await?;
        }
        Ok(())
    }
    /// Start writing back the bytes written since the last call, and wait
    /// for the ones before. The kernel would otherwise flush the whole file
    /// at once, about 30 s later, and queue appends behind it.
    pub(super) async fn write_behind(&mut self) -> Result<(), IndexBuildError> {
        let length = self.offset - self.started;
        self.access
            .write_behind(self.file, self.started, length)
            .await?;
        self.started = self.offset;
        Ok(())
    }
    /// The kept bytes and their hash, once flushed.
    pub(super) fn into_image(
        self,
    ) -> Result<(Vec<u8>, ozzy_journal::operation::Digest), IndexBuildError> {
        match self.image {
            Some(hasher) if self.written == self.buffer.len() => Ok((self.buffer, hasher.finish())),
            _ => Err(IndexBuildError::InvalidRun),
        }
    }
}

/// One staged section's kind and fixed-width encoding.
struct RowFormat<T, const W: usize> {
    kind: RunKind,
    encode: fn(&T, RowBase, &mut [u8; W]),
}

/// A sorted section's format and entry order.
struct RunFormat<T, const W: usize> {
    rows: RowFormat<T, W>,
    compare: fn(&T, &T) -> Ordering,
}

const BATCHES: RowFormat<BatchIndexEntry, BATCH_INDEX_ENTRY_BYTES> = RowFormat {
    kind: RunKind::Batch,
    encode: encode_batch_entry,
};
const LOCATIONS: RowFormat<OperationLocation, OPERATION_LOCATION_BYTES> = RowFormat {
    kind: RunKind::Location,
    encode: |entry, _, row| encode_operation_location(entry, row),
};
const OPERATIONS: RunFormat<OperationIndexEntry, OPERATION_INDEX_ENTRY_BYTES> = RunFormat {
    rows: RowFormat {
        kind: RunKind::Operation,
        encode: |entry, _, row| encode_operation_entry(entry, row),
    },
    compare: compare_operation_entries,
};
const SCHEDULES: RunFormat<ScheduleIndexEntry, SCHEDULE_INDEX_ENTRY_BYTES> = RunFormat {
    rows: RowFormat {
        kind: RunKind::Schedule,
        encode: |entry, _, row| encode_schedule_entry(entry, row),
    },
    compare: compare_schedule_entries,
};

#[derive(Clone, Copy)]
struct RunBounds {
    max_runs: usize,
    fan_in: usize,
    base: RowBase,
}

impl PendingRuns {
    /// Write all buffered rows to the staging files and empty the buffer.
    pub(super) async fn flush_async(
        &mut self,
        workspace: &mut Workspace,
    ) -> Result<(), IndexBuildError> {
        let bounds = RunBounds {
            max_runs: self.max_runs,
            fan_in: self.fan_in,
            base: self.base,
        };
        self.batch_run
            .extend(&mut self.staged.batches, BATCHES, self.base, workspace)
            .await?;
        self.filter_run
            .extend_bytes(&mut self.staged.filters, workspace)
            .await?;
        write_typed_run(
            &mut self.staged.operations,
            OPERATIONS,
            workspace,
            &mut self.operation_runs,
            bounds,
        )
        .await?;
        self.location_run
            .extend(&mut self.staged.locations, LOCATIONS, self.base, workspace)
            .await?;
        write_typed_run(
            &mut self.staged.schedules,
            SCHEDULES,
            workspace,
            &mut self.schedule_runs,
            bounds,
        )
        .await?;
        self.staged.bytes.clear();
        Ok(())
    }
}

impl OrderedRun {
    /// Append `entries`, which continue this section's order.
    async fn extend<T, const W: usize>(
        &mut self,
        entries: &mut Vec<T>,
        format: RowFormat<T, W>,
        base: RowBase,
        workspace: &mut Workspace,
    ) -> Result<(), IndexBuildError> {
        let RowFormat { kind, encode } = format;
        if entries.is_empty() {
            return Ok(());
        }
        self.create(kind, workspace).await?;
        let mut output = self.output(workspace)?;
        debug_assert_eq!(kind.width(), W);
        let mut last_key = self.last_key.clone();
        let mut buffer = [0; W];
        let mut budget = crate::cooperative::Budget::default();
        for entry in entries.iter() {
            buffer.fill(0);
            encode(entry, base, &mut buffer);
            let key = &buffer[..kind.key_bytes()];
            if !last_key.is_empty() && last_key.as_slice() >= key {
                return Err(IndexFileError::UnsortedOrDuplicate(kind.name()).into());
            }
            last_key.clear();
            last_key.extend_from_slice(key);
            output.push_row(&buffer).await?;
            if budget.count_row(W) {
                budget.end_turn().await;
            }
        }
        output.flush().await?;
        self.written = output.position();
        self.last_key = last_key;
        entries.clear();
        Ok(())
    }

    /// Append `bytes`, which continue a section without rows.
    async fn extend_bytes(
        &mut self,
        bytes: &mut Vec<u8>,
        workspace: &mut Workspace,
    ) -> Result<(), IndexBuildError> {
        if bytes.is_empty() {
            return Ok(());
        }
        self.create(RunKind::Filter, workspace).await?;
        let mut output = self.output(workspace)?;
        output.push(bytes).await?;
        output.flush().await?;
        self.written = output.position();
        bytes.clear();
        Ok(())
    }

    /// Create the section's file before its first bytes.
    async fn create(
        &mut self,
        kind: RunKind,
        workspace: &mut Workspace,
    ) -> Result<(), IndexBuildError> {
        if self.file.is_none() {
            let path = workspace.next_run(kind)?;
            let access = &workspace.access;
            let file = access.open(path.clone(), OpenMode::CreateNew, false, false);
            self.file = Some(file.await?);
            self.path = Some(path);
        }
        Ok(())
    }

    /// Continue the section's file.
    fn output<'a>(&'a self, workspace: &'a Workspace) -> Result<Output<'a>, IndexBuildError> {
        let file = self.file.as_ref().ok_or(IndexBuildError::InvalidRun)?;
        let chunk = workspace.limits.chunk_bytes;
        Ok(Output::at(&workspace.access, file, chunk, self.written))
    }

    /// Close the section's file. `None` when it had no rows.
    pub(super) async fn finish(self, access: &Access) -> Result<Option<PathBuf>, IndexBuildError> {
        if let Some(handle) = self.file {
            access.done(Operation::Close { handle }).await?;
        }
        Ok(self.path)
    }
}

/// Sort `entries`, write them as the next run of `runs`, and empty them.
async fn write_typed_run<T, const W: usize>(
    entries: &mut Vec<T>,
    format: RunFormat<T, W>,
    workspace: &mut Workspace,
    runs: &mut SectionRuns,
    bounds: RunBounds,
) -> Result<(), IndexBuildError> {
    let RunFormat {
        rows: RowFormat { kind, encode },
        compare,
    } = format;
    if entries.is_empty() {
        return Ok(());
    }
    if runs.paths.len() >= bounds.max_runs {
        return Err(IndexBuildError::RunLimitExceeded(bounds.max_runs));
    }
    let path = workspace.next_run(kind)?;
    let file = workspace
        .access
        .open(path.clone(), OpenMode::CreateNew, false, false)
        .await?;
    let mut output = Output::new(&workspace.access, &file, workspace.limits.chunk_bytes);
    debug_assert_eq!(kind.width(), W);
    let mut buffer = [0; W];
    let mut budget = crate::cooperative::Budget::default();
    let mut previous = None;
    for entry in crate::cooperative::sort_chunks(entries, compare).await {
        if previous.is_some_and(|previous| compare(previous, entry) != Ordering::Less) {
            return Err(IndexFileError::UnsortedOrDuplicate(kind.name()).into());
        }
        previous = Some(entry);
        buffer.fill(0);
        encode(entry, bounds.base, &mut buffer);
        output.push_row(&buffer).await?;
        if budget.count_row(W) {
            budget.end_turn().await;
        }
    }
    output.flush().await?;
    workspace
        .access
        .done(Operation::Close { handle: file })
        .await?;
    entries.clear();
    runs.add(path, kind, bounds.fan_in, workspace).await
}

impl SectionRuns {
    /// Keep a written run and merge each tier that fills, like carrying digits
    /// in base `fan_in`. A section then holds a few runs per tier, so a dense
    /// segment stays within the workspace bound.
    async fn add(
        &mut self,
        path: PathBuf,
        kind: RunKind,
        fan_in: usize,
        workspace: &mut Workspace,
    ) -> Result<(), IndexBuildError> {
        self.paths.push(path);
        self.written += 1;
        let mut carry = self.written;
        while carry.is_multiple_of(fan_in as u64) {
            let tier = self.paths.split_off(self.paths.len() - fan_in);
            self.paths
                .extend(merge_all(tier, kind, fan_in, workspace).await?);
            carry /= fan_in as u64;
        }
        Ok(())
    }
}

pub(super) async fn merge_all(
    runs: Vec<PathBuf>,
    kind: RunKind,
    fan_in: usize,
    workspace: &mut Workspace,
) -> Result<Option<PathBuf>, IndexBuildError> {
    Ok(reduce(runs, kind, fan_in, 1, workspace).await?.pop())
}

/// Merge `runs` `fan_in` at a time until at most `most` remain.
pub(super) async fn reduce(
    mut runs: Vec<PathBuf>,
    kind: RunKind,
    fan_in: usize,
    most: usize,
    workspace: &mut Workspace,
) -> Result<Vec<PathBuf>, IndexBuildError> {
    while runs.len() > most.max(1) {
        let mut next = Vec::with_capacity(runs.len().div_ceil(fan_in));
        for chunk in runs.chunks(fan_in) {
            if chunk.len() == 1 {
                next.push(chunk[0].clone());
            } else {
                let path = workspace.next_run(kind)?;
                merge_runs(chunk, path.clone(), kind, workspace).await?;
                for input in chunk {
                    workspace.remove(input).await?;
                }
                next.push(path);
            }
        }
        runs = next;
    }
    Ok(runs)
}

async fn merge_runs(
    inputs: &[PathBuf],
    path: PathBuf,
    kind: RunKind,
    workspace: &Workspace,
) -> Result<(), IndexBuildError> {
    let file = workspace
        .access
        .open(path, OpenMode::CreateNew, false, false)
        .await?;
    let mut output = Output::new(&workspace.access, &file, workspace.limits.chunk_bytes);
    merge_into(inputs, kind, workspace, &mut output).await?;
    output.flush().await?;
    workspace
        .access
        .done(Operation::Close { handle: file })
        .await?;
    Ok(())
}

/// Push the rows of sorted runs `inputs` to `output` in key order, refusing
/// a duplicate or misordered key.
pub(super) async fn merge_into(
    inputs: &[PathBuf],
    kind: RunKind,
    workspace: &Workspace,
    output: &mut Output<'_>,
) -> Result<(), IndexBuildError> {
    let mut readers = open_readers(inputs, kind, workspace).await?;
    let key_bytes = kind.key_bytes();
    // Readers by head key, a min-heap. Every opened run has a row.
    let mut heap: Vec<usize> = (0..readers.len()).collect();
    for root in (0..heap.len() / 2).rev() {
        sift_readers(&mut heap, root, &readers, key_bytes);
    }
    let mut previous = Vec::new();
    let mut budget = crate::cooperative::Budget::default();
    while let Some(&selected) = heap.first() {
        let entry = readers[selected]
            .head()
            .ok_or(IndexBuildError::InvalidRun)?;
        let key = &entry[..key_bytes];
        if !previous.is_empty() && previous.as_slice() >= key {
            return Err(IndexFileError::UnsortedOrDuplicate(kind.name()).into());
        }
        output.push_row(entry).await?;
        previous.clear();
        previous.extend_from_slice(key);
        if readers[selected].step() {
            readers[selected].refill(&workspace.access).await?;
        }
        if readers[selected].head().is_none() {
            heap.swap_remove(0);
        }
        sift_readers(&mut heap, 0, &readers, key_bytes);
        if budget.count_row(kind.width()) {
            budget.end_turn().await;
        }
    }
    for reader in readers {
        workspace
            .access
            .done(Operation::Close {
                handle: reader.file,
            })
            .await?;
    }
    Ok(())
}

async fn open_readers(
    inputs: &[PathBuf],
    kind: RunKind,
    workspace: &Workspace,
) -> Result<Vec<Reader>, IndexBuildError> {
    let mut readers = Vec::with_capacity(inputs.len());
    for input in inputs {
        let chunk = workspace.limits.chunk_bytes;
        readers.push(Reader::open(&workspace.access, input.clone(), kind.width(), chunk).await?);
    }
    Ok(readers)
}

/// Restore the order of a heap of `readers` indexes by head key.
fn sift_readers(heap: &mut [usize], root: usize, readers: &[Reader], key_bytes: usize) {
    let key = |reader: usize| {
        readers[reader]
            .head()
            .map_or(&[][..], |row| &row[..key_bytes])
    };
    crate::cooperative::sift_down(heap, root, |left, right| key(*left) < key(*right));
}

/// Reads one run a chunk of rows at a time, for a merge.
struct Reader {
    file: Handle,
    length: usize,
    /// File bytes read so far.
    offset: usize,
    chunk: usize,
    width: usize,
    buffer: Vec<u8>,
    /// Start of the head row in `buffer`.
    at: usize,
}

impl Reader {
    async fn open(
        access: &Access,
        path: PathBuf,
        width: usize,
        chunk: usize,
    ) -> Result<Self, IndexBuildError> {
        let file = access.open(path, OpenMode::Read, false, false).await?;
        let length = usize::try_from(access.length(&file).await?)
            .map_err(|_| IndexFileError::LengthOverflow)?;
        if length == 0 || !length.is_multiple_of(width) {
            return Err(IndexBuildError::InvalidRun);
        }
        let mut reader = Self {
            file,
            length,
            offset: 0,
            chunk: (chunk / width) * width,
            width,
            buffer: Vec::new(),
            at: 0,
        };
        reader.refill(access).await?;
        Ok(reader)
    }
    fn head(&self) -> Option<&[u8]> {
        self.buffer.get(self.at..self.at + self.width)
    }
    /// Move past the head row. `true` when the buffer is spent and the next
    /// chunk must be read with `refill`.
    fn step(&mut self) -> bool {
        self.at += self.width;
        self.at == self.buffer.len()
    }
    /// Read the next chunk into the same buffer.
    async fn refill(&mut self, access: &Access) -> Result<(), IndexBuildError> {
        let count = (self.length - self.offset).min(self.chunk);
        self.buffer.clear();
        let span = crate::async_files::Span {
            offset: self.offset as u64,
            length: count,
        };
        access
            .read_append(&self.file, span, self.chunk, &mut self.buffer)
            .await?;
        self.offset += count;
        self.at = 0;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
