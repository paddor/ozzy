use crate::room::StepError;
use ozzy_io::{
    Class, Completed, Handle, Local, OpenMode, Operation, Outcome, SyncMode, WriteBuffer,
};
use std::{
    cell::RefCell, collections::VecDeque, ffi::OsString, io, ops::Range, path::PathBuf, rc::Rc,
};

/// Runs the file operations of one store on its shard's I/O lane. Clones share
/// `readers`.
#[derive(Debug, Clone)]
pub(crate) struct Access {
    pub(crate) io: Local,
    /// The group lock. Each job holds it until it ends, canceled or not.
    pub(crate) protection: Option<Handle>,
    pub(crate) readers: ReadHandles,
    /// Class of chunked reads and writes. Barriers, metadata, opens and
    /// closes always run in the progress class.
    pub(crate) transfers: Class,
    /// Chunked reads come from the device, not from the page cache.
    pub(crate) stored: bool,
}

/// `length` bytes of one file, starting at `offset`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Span {
    pub(crate) offset: u64,
    pub(crate) length: usize,
}

/// Open segment files for indexed reads, the one used last at the end.
pub(crate) type ReadHandles = Rc<RefCell<VecDeque<(PathBuf, crate::IndexSource, Handle)>>>;

impl Access {
    pub(crate) fn new(io: Local, protection: Option<Handle>) -> Self {
        Self {
            io,
            protection,
            readers: ReadHandles::default(),
            transfers: Class::Progress,
            stored: false,
        }
    }

    /// This access with chunked reads and writes in the data class, for bulk
    /// work on derived files. Rolls, metadata and barriers then never queue
    /// behind it on the progress workers.
    pub(crate) fn bulk(&self) -> Self {
        Self {
            transfers: Class::Data,
            ..self.clone()
        }
    }

    /// This access for checking what the device stores: `bulk`, and past the
    /// page cache. For handles that serve no other reads.
    pub(crate) fn stored(&self) -> Self {
        Self {
            stored: true,
            ..self.bulk()
        }
    }

    /// The segment file at `path`, run on this backend under this lock.
    pub(crate) fn segment_file(&self, path: PathBuf) -> crate::SegmentFile {
        crate::SegmentFile {
            path,
            io: self.io.clone(),
            protection: self.protection.clone(),
        }
    }

    /// Four exact indexed sources. Handles are opaque backend leases; eviction
    /// drops only this cache's lease, never closes a concurrent physical read.
    pub(crate) async fn read_handle(
        &self,
        path: PathBuf,
        source: crate::IndexSource,
    ) -> io::Result<Handle> {
        {
            let mut cache = self.readers.borrow_mut();
            if let Some(entry) = cache
                .iter()
                .position(|(old, selected, _)| old == &path && *selected == source)
                .and_then(|index| cache.remove(index))
            {
                let handle = entry.2.clone();
                cache.push_back(entry);
                return Ok(handle);
            }
            if cache.len() == 4 {
                cache.pop_front();
            }
        }
        let handle = self
            .open(path.clone(), OpenMode::Read, false, false)
            .await?;
        let mut cache = self.readers.borrow_mut();
        // Another local read may have opened the same source while we awaited.
        if let Some((_, _, old)) = cache
            .iter()
            .find(|(old, selected, _)| old == &path && *selected == source)
        {
            return Ok(old.clone());
        }
        if cache.len() == 4 {
            cache.pop_front();
        }
        cache.push_back((path, source, handle.clone()));
        Ok(handle)
    }

    /// Drop cached leases of files the manifest no longer selects, also of one
    /// that a pack or repair replaced under the same segment ID. A cached lease
    /// would keep a removed file's space allocated; reads in flight hold their
    /// own.
    pub(crate) fn retain_read_handles(&self, selected: &[crate::SegmentReference]) {
        self.readers.borrow_mut().retain(|(path, source, _)| {
            selected.iter().any(|reference| {
                reference.segment_id == source.segment_id && path.ends_with(reference.file_name())
            })
        });
    }

    fn protect(&self, operation: Operation) -> Operation {
        match &self.protection {
            Some(handle) => Operation::Protected {
                operation: Box::new(operation),
                handles: vec![handle.clone()],
            },
            None => operation,
        }
    }

    pub(crate) fn check_data(&self, operation: &Operation) -> io::Result<()> {
        let extra = if self.protection.is_some() {
            size_of::<Operation>() + size_of::<Handle>()
        } else {
            0
        };
        let charge = operation
            .retained_bytes()?
            .checked_add(extra)
            .ok_or(io::ErrorKind::InvalidInput)?;
        if charge
            > self
                .io
                .admission()
                .limits()
                .share(self.io.shard(), Class::Data)?
                .bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "segment append exceeds I/O byte share",
            ));
        }
        Ok(())
    }

    pub(crate) async fn execute(
        &self,
        class: Class,
        operation: Operation,
    ) -> io::Result<Completed> {
        self.io.execute(class, self.protect(operation)).await
    }

    pub(crate) async fn done(&self, operation: Operation) -> io::Result<()> {
        match *self.execute(Class::Progress, operation).await? {
            Outcome::Done => Ok(()),
            _ => Err(unexpected()),
        }
    }

    /// Bytes that files on the device holding `path` can still claim.
    pub(crate) async fn free_space(&self, path: PathBuf) -> io::Result<u64> {
        let query = Operation::FreeSpace { path };
        match *self.execute(Class::Progress, query).await? {
            Outcome::FreeSpace(bytes) => Ok(bytes),
            _ => Err(unexpected()),
        }
    }

    /// Remove a file nothing selects, if there is one at `path`. A failure is
    /// a fault, never lack of room: that would promise the file is gone.
    pub(crate) async fn remove_staged(&self, path: PathBuf) -> io::Result<()> {
        match self.done(Operation::RemoveFile { path }).await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            removed => removed.map_err(io::Error::other),
        }
    }

    /// As `done`, in this access's transfer class: on a `bulk` access, slow
    /// work that rolls, metadata, and barriers must not queue behind.
    pub(crate) async fn done_transfer(&self, operation: Operation) -> io::Result<()> {
        match *self.execute(self.transfers, operation).await? {
            Outcome::Done => Ok(()),
            _ => Err(unexpected()),
        }
    }

    pub(crate) async fn open(
        &self,
        path: PathBuf,
        mode: OpenMode,
        direct: bool,
        data_sync: bool,
    ) -> io::Result<Handle> {
        let result = self
            .execute(
                Class::Progress,
                Operation::Open {
                    path,
                    mode,
                    direct,
                    data_sync,
                },
            )
            .await?;
        match &*result {
            Outcome::Opened(handle) => Ok(handle.clone()),
            _ => Err(unexpected()),
        }
    }

    pub(crate) async fn sync(&self, handle: &Handle) -> io::Result<()> {
        self.done(Operation::Sync {
            handle: handle.clone(),
            mode: SyncMode::Data,
        })
        .await
    }

    /// Start writing back `length` bytes at `offset`, then wait for the
    /// writeback of the bytes below it. Runs with the transfers it paces.
    pub(crate) async fn write_behind(
        &self,
        handle: &Handle,
        offset: u64,
        length: u64,
    ) -> io::Result<()> {
        let operation = Operation::WriteBehind {
            handle: handle.clone(),
            offset,
            length,
        };
        match *self.execute(self.transfers, operation).await? {
            Outcome::Done => Ok(()),
            _ => Err(unexpected()),
        }
    }

    pub(crate) async fn open_directory(&self, path: PathBuf) -> io::Result<Handle> {
        let result = self
            .execute(Class::Progress, Operation::OpenDirectory { path })
            .await?;
        match &*result {
            Outcome::Opened(handle) => Ok(handle.clone()),
            _ => Err(unexpected()),
        }
    }

    pub(crate) async fn sync_directory(&self, path: PathBuf) -> io::Result<()> {
        let handle = self.open_directory(path).await?;
        self.done(Operation::Sync {
            handle: handle.clone(),
            mode: SyncMode::All,
        })
        .await?;
        self.done(Operation::Close { handle }).await
    }

    /// Make removals of files nothing selects durable. Without room for that
    /// they can be back after a power loss, for a later pass to remove.
    pub(crate) async fn sync_removals(&self, directory: PathBuf) -> io::Result<()> {
        match self.sync_directory(directory).await {
            Err(error) if error.no_room().is_some() => Ok(()),
            synced => synced,
        }
    }

    pub(crate) async fn length(&self, handle: &Handle) -> io::Result<u64> {
        match *self
            .execute(
                Class::Progress,
                Operation::Metadata {
                    handle: handle.clone(),
                },
            )
            .await?
        {
            Outcome::Metadata(metadata) => Ok(metadata.length),
            _ => Err(unexpected()),
        }
    }

    pub(crate) async fn read_range(
        &self,
        handle: &Handle,
        offset: u64,
        length: usize,
        chunk: usize,
    ) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.read_append(handle, Span { offset, length }, chunk, &mut bytes)
            .await?;
        Ok(bytes)
    }

    /// Append bounded transfers into caller-owned storage. Completed backend
    /// buffers stay charged until copied; cancellation exposes no success.
    pub(crate) async fn read_append(
        &self,
        handle: &Handle,
        span: Span,
        chunk: usize,
        bytes: &mut Vec<u8>,
    ) -> io::Result<()> {
        let Span { offset, length } = span;
        if chunk == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        offset
            .checked_add(length as u64)
            .ok_or(io::ErrorKind::InvalidInput)?;
        let start = bytes.len();
        let end = start
            .checked_add(length)
            .ok_or(io::ErrorKind::InvalidInput)?;
        bytes
            .try_reserve_exact(length)
            .map_err(|_| io::Error::from(io::ErrorKind::OutOfMemory))?;
        while bytes.len() < end {
            let handle = handle.clone();
            let offset = offset + (bytes.len() - start) as u64;
            let length = (end - bytes.len()).min(chunk);
            let read = if self.stored {
                Operation::ReadStored {
                    handle,
                    offset,
                    length,
                }
            } else {
                Operation::Read {
                    handle,
                    offset,
                    length,
                }
            };
            let result = self.execute(self.transfers, read).await?;
            let Outcome::Read(buffer) = &*result else {
                return Err(unexpected());
            };
            if buffer.as_slice().is_empty() {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            if buffer.as_slice().len() > (end - bytes.len()).min(chunk) {
                return Err(unexpected());
            }
            bytes.extend_from_slice(buffer.as_slice());
        }
        Ok(())
    }

    /// The whole file at `path`. Fails if it is longer than `limit`.
    pub(crate) async fn read_file(
        &self,
        path: PathBuf,
        limit: usize,
        chunk: usize,
    ) -> io::Result<Vec<u8>> {
        self.read_leading(path, chunk, |length| {
            if length > limit as u64 {
                return Err(too_long());
            }
            Ok(length)
        })
        .await
    }

    /// The first `limit` bytes of the file at `path`, or all of a shorter one.
    pub(crate) async fn read_head(&self, path: PathBuf, limit: usize) -> io::Result<Vec<u8>> {
        self.read_leading(path, limit, |length| Ok(length.min(limit as u64)))
            .await
    }

    /// The first `prefix` bytes of a segment file no longer than `capacity`.
    /// Later bytes are unused capacity, possibly left by an earlier use of
    /// the file, and are not read.
    pub(crate) async fn read_prefix(
        &self,
        path: PathBuf,
        prefix: u64,
        capacity: u64,
        chunk: usize,
    ) -> io::Result<Vec<u8>> {
        self.read_leading(path, chunk, |length| {
            prefix_within(length, prefix, capacity)
        })
        .await
    }

    /// Check that the file at `handle` holds `prefix` bytes and no more than
    /// `capacity`.
    pub(crate) async fn check_prefix(
        &self,
        handle: &Handle,
        prefix: u64,
        capacity: u64,
    ) -> io::Result<()> {
        prefix_within(self.length(handle).await?, prefix, capacity).map(drop)
    }

    /// Read the leading bytes of the file at `path`; `count` picks how many
    /// from the file length.
    async fn read_leading(
        &self,
        path: PathBuf,
        chunk: usize,
        count: impl FnOnce(u64) -> io::Result<u64>,
    ) -> io::Result<Vec<u8>> {
        let handle = self.open(path, OpenMode::Read, false, false).await?;
        let result = async {
            let length = self.length(&handle).await?;
            let count = usize::try_from(count(length)?).map_err(|_| too_long())?;
            self.read_range(&handle, 0, count, chunk).await
        }
        .await;
        let closed = self.done(Operation::Close { handle }).await;
        let bytes = result?;
        closed?;
        Ok(bytes)
    }

    pub(crate) async fn list(
        &self,
        path: PathBuf,
        entries: usize,
        name_bytes: usize,
    ) -> io::Result<Vec<ozzy_io::Entry>> {
        let directory = self.open_directory(path.clone()).await?;
        let mut result = self
            .execute(
                Class::Progress,
                Operation::ReadDirectory {
                    path,
                    max_entries: entries,
                    max_name_bytes: name_bytes,
                },
            )
            .await?;
        // Metadata leaves the backend charge only after the caller has bounded
        // the complete listing above. It becomes caller-owned pending state.
        let entries = result.take_directory().ok_or_else(unexpected)?;
        drop(result);
        self.done(Operation::Close { handle: directory }).await?;
        Ok(entries)
    }

    /// The entries of the directory `path` right after `after` in name order,
    /// as many as the bounds admit.
    pub(crate) async fn list_page(
        &self,
        path: PathBuf,
        after: Option<OsString>,
        (max_entries, max_name_bytes): (usize, usize),
    ) -> io::Result<Vec<ozzy_io::Entry>> {
        let directory = self.open_directory(path.clone()).await?;
        let page = Operation::ReadDirectoryPage {
            path,
            after,
            max_entries,
            max_name_bytes,
        };
        let entries = self
            .execute(Class::Progress, page)
            .await?
            .take_directory()
            .ok_or_else(unexpected)?;
        self.done(Operation::Close { handle: directory }).await?;
        Ok(entries)
    }

    pub(crate) async fn write(
        &self,
        class: Class,
        operation: Operation,
        length: usize,
    ) -> io::Result<()> {
        match *self.execute(class, operation).await? {
            Outcome::Written(count) if count == length => Ok(()),
            Outcome::Written(count) if count < length => Err(io::ErrorKind::WriteZero.into()),
            _ => Err(unexpected()),
        }
    }

    pub(crate) async fn write_all(
        &self,
        handle: &Handle,
        mut offset: u64,
        mut bytes: &[u8],
    ) -> io::Result<()> {
        while !bytes.is_empty() {
            let result = self
                .execute(
                    self.transfers,
                    Operation::Write {
                        handle: handle.clone(),
                        offset,
                        data: WriteBuffer::from_vec(bytes.to_vec()),
                    },
                )
                .await?;
            let count = match *result {
                Outcome::Written(count) if count != 0 && count <= bytes.len() => count,
                Outcome::Written(0) => return Err(io::ErrorKind::WriteZero.into()),
                _ => return Err(unexpected()),
            };
            offset += count as u64;
            bytes = &bytes[count..];
        }
        Ok(())
    }

    pub(crate) async fn zero(
        &self,
        handle: &Handle,
        range: Range<u64>,
        chunk: usize,
    ) -> io::Result<()> {
        if range.is_empty() {
            return Ok(());
        }
        let zeros =
            vec![0; chunk.min(usize::try_from(range.end - range.start).unwrap_or(usize::MAX))];
        let mut offset = range.start;
        while offset < range.end {
            let count = zeros
                .len()
                .min(usize::try_from(range.end - offset).unwrap_or(usize::MAX));
            self.write_all(handle, offset, &zeros[..count]).await?;
            offset += count as u64;
        }
        Ok(())
    }
}

/// `prefix`, if a file of `length` bytes holds it within `capacity`.
fn prefix_within(length: u64, prefix: u64, capacity: u64) -> io::Result<u64> {
    if length > capacity {
        return Err(too_long());
    }
    if length < prefix {
        return Err(io::ErrorKind::UnexpectedEof.into());
    }
    Ok(prefix)
}

fn too_long() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "file exceeds read limit")
}

fn unexpected() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "unexpected segment I/O result")
}
