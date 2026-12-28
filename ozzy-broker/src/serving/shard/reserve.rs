//! Space that a shard keeps on its device for its next start. Opening a store
//! after a crash writes a little, also on a device that filled up meanwhile.
//! Most partitions have a spare segment to give up for that. One that rolled
//! into its spare and found no room for the next has none, nor has a small
//! topic created at run time. For those the shard gives up its reserve, and also
//! while it serves, for a copy that has no room to go on.

use crate::{StartupError, io_error};
use ozzy_io::{Class, Handle, Local, OpenMode, Operation, Outcome, SyncMode};
use ozzy_runtime::profiling;
use std::{
    future::Future,
    io,
    path::PathBuf,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

/// Wait before the shard tries again to make its reserve.
const AGAIN: Duration = Duration::from_secs(60);
/// How often the shard looks whether a partition needs the reserve.
const LOOK: Duration = Duration::from_secs(1);
/// The reserve is this part of the largest segment: what opening writes most
/// of are the indexes of segments.
const PART: u64 = 8;
/// Segments that must stay free beside a new reserve. It may not take the room
/// that a partition needs to go on.
const FREE: u64 = 2;

/// The reserve on disk.
#[derive(Clone)]
pub(super) struct File {
    io: Local,
    root: PathBuf,
    path: PathBuf,
    /// The largest segment size in the deployment.
    segment_bytes: u64,
}

impl File {
    pub(super) fn new(io: Local, root: PathBuf, shard: u32, segment_bytes: u64) -> Self {
        let path = root.join(format!("shard-{shard}.reserve"));
        Self {
            io,
            root,
            path,
            segment_bytes,
        }
    }

    pub(super) const fn io(&self) -> &Local {
        &self.io
    }

    /// Run `open`, which leaves a store it finds no room for as it was. Without
    /// room, give up the reserve and run it once more. Another store that opens
    /// beside this one may have given it up already.
    pub(super) async fn for_opening<T>(
        &self,
        open: impl AsyncFn() -> Result<T, StartupError>,
    ) -> Result<T, StartupError> {
        match open().await {
            Err(error) if error.lacks_room() => {}
            opened => return opened,
        }
        let given_up = self.give_up().await;
        given_up.map_err(|error| io_error(&self.path, error))?;
        open().await
    }

    /// Remove the reserve if it is there. Its space is free once that is on
    /// disk.
    async fn give_up(&self) -> io::Result<()> {
        let path = self.path.clone();
        match self.run(Operation::RemoveFile { path }).await {
            Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
            _ => self.sync_root().await,
        }
    }

    async fn run(&self, operation: Operation) -> io::Result<Option<Handle>> {
        let done = self.io.execute(Class::Progress, operation).await?;
        Ok(match &*done {
            Outcome::Opened(handle) => Some(handle.clone()),
            _ => None,
        })
    }

    async fn open(&self, mode: OpenMode) -> io::Result<Handle> {
        let path = self.path.clone();
        let (direct, data_sync) = (false, false);
        let opened = self.run(Operation::Open {
            path,
            mode,
            direct,
            data_sync,
        });
        opened
            .await?
            .ok_or_else(|| io::ErrorKind::InvalidData.into())
    }

    async fn free(&self) -> io::Result<u64> {
        let path = self.root.clone();
        let asked = Operation::FreeSpace { path };
        let done = self.io.execute(Class::Progress, asked).await?;
        match &*done {
            Outcome::FreeSpace(bytes) => Ok(*bytes),
            _ => Err(io::ErrorKind::InvalidData.into()),
        }
    }

    /// Make sure the reserve is there. `StorageFull` without room for it.
    async fn make(self) -> io::Result<()> {
        let length = self.segment_bytes / PART;
        let handle = match self.open(OpenMode::ReadWrite).await {
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                let needed = length.saturating_add(self.segment_bytes.saturating_mul(FREE));
                if self.free().await? < needed {
                    return Err(io::ErrorKind::StorageFull.into());
                }
                self.open(OpenMode::CreateNew).await?
            }
            opened => opened?,
        };
        let filled = self.fill(&handle, length).await;
        self.run(Operation::Close { handle }).await?;
        if filled.is_err() {
            self.give_up().await?;
        }
        filled
    }

    /// Reserve `length` bytes for the file, also if a stop came in between
    /// before, and have it outlast a power loss.
    async fn fill(&self, handle: &Handle, length: u64) -> io::Result<()> {
        let allocate = Operation::Allocate {
            handle: handle.clone(),
            offset: 0,
            length,
        };
        self.run(allocate).await?;
        let sync = Operation::Sync {
            handle: handle.clone(),
            mode: SyncMode::All,
        };
        self.run(sync).await?;
        self.sync_root().await
    }

    fn missing(&self, error: Option<io::Error>) -> String {
        let why = match error {
            Some(error) => format!("cannot be made: {error}"),
            None => "went to a partition that found no room".into(),
        };
        format!(
            "the reserve {} {why}. Until there is more room, a crash or a new leader can find \
             none for what it has to write",
            self.path.display()
        )
    }

    async fn sync_root(&self) -> io::Result<()> {
        let path = self.root.clone();
        let root = self.run(Operation::OpenDirectory { path }).await?;
        let Some(handle) = root else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        let sync = Operation::Sync {
            handle: handle.clone(),
            mode: SyncMode::All,
        };
        let synced = self.run(sync).await;
        self.run(Operation::Close { handle }).await?;
        synced.map(drop)
    }
}

/// What the shard does with its reserve while it serves.
pub(super) struct Reserve {
    file: File,
    job: Option<Job>,
    /// Whether it is there.
    held: bool,
    /// When to make it, or to look whether a partition needs it.
    due: Duration,
    /// Whether the log says already that it is missing.
    missing: bool,
}

/// A running change of the reserve, and whether it is there after it.
type Job = (Pin<Box<dyn Future<Output = io::Result<()>>>>, bool);

impl Reserve {
    pub(super) const fn new(file: File) -> Self {
        Self {
            file,
            job: None,
            held: false,
            due: Duration::ZERO,
            missing: false,
        }
    }

    /// Make the reserve if it is due, and give it up once a copy `waits` for
    /// room: without a few bytes for the next view, a group whose devices are
    /// all full has no leader, and nobody could delete a topic. Call it only
    /// once every store is open: before that it is for them.
    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        now: Duration,
        waits: impl FnOnce() -> bool,
    ) {
        if self.job.is_none() && now >= self.due {
            if !self.held {
                self.job = Some((Box::pin(self.file.clone().make()), true));
            } else if waits() {
                let file = self.file.clone();
                self.job = Some((Box::pin(async move { file.give_up().await }), false));
            } else {
                self.due = now.saturating_add(LOOK);
            }
        }
        let Some((job, holds)) = &mut self.job else {
            return;
        };
        let Poll::Ready(done) = job.as_mut().poll(cx) else {
            return;
        };
        self.held = *holds && done.is_ok();
        self.job = None;
        self.due = now.saturating_add(if self.held { LOOK } else { AGAIN });
        let missing = !self.held;
        if missing && !self.missing {
            let message = self.file.missing(done.err());
            profiling::log(profiling::Level::Warn, &message);
        }
        self.missing = missing;
    }

    /// When it has to be polled again without a wakeup.
    pub(super) fn next_deadline(&self) -> Option<Duration> {
        self.job.is_none().then_some(self.due)
    }
}
