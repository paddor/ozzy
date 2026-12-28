//! Durable records of runtime logs, one small file per log beside the log
//! directories of a device. Every step runs on a shard's device lane.

use crate::{StartupError, io_error};
use ozzy_config::{LogRecord, LogState};
use ozzy_io::{Class, FileKind, Local, OpenMode, Operation, Outcome, SyncMode, WriteBuffer};
use std::{
    collections::BTreeSet,
    io,
    path::{Path, PathBuf},
};

/// Encoded bytes one record may take.
pub(crate) const RECORD_BYTES: usize = 4096;
const RECORD: &str = "record";
const STAGED: &str = "staged";
const TRASH: &str = "trash";

/// The record file of log `label` in `directory`.
fn record_path(directory: &Path, label: &str) -> PathBuf {
    directory.join(format!("{label}.{RECORD}"))
}

/// The store of log `label` in `directory` once its deletion started. Its
/// name alone says so: a rename needs no room, which a new record does.
pub(crate) fn trash_path(directory: &Path, label: &str) -> PathBuf {
    directory.join(format!("{label}.{TRASH}"))
}

async fn run(
    io: &Local,
    path: &Path,
    operation: Operation,
) -> Result<ozzy_io::Completed, StartupError> {
    io.execute(Class::Progress, operation)
        .await
        .map_err(|error| io_error(path, error))
}

async fn open(
    io: &Local,
    path: &Path,
    operation: Operation,
) -> Result<ozzy_io::Handle, StartupError> {
    match &*run(io, path, operation).await? {
        Outcome::Opened(handle) => Ok(handle.clone()),
        _ => Err(io_error(path, io::ErrorKind::InvalidData.into())),
    }
}

/// Open the lock file at `path`, creating it if needed, and lock it. The
/// lock lasts while the handle does.
pub(crate) async fn lock(io: &Local, path: PathBuf) -> Result<ozzy_io::Handle, StartupError> {
    let file = |mode| Operation::Open {
        path: path.clone(),
        mode,
        direct: false,
        data_sync: false,
    };
    let created = io.execute(Class::Progress, file(OpenMode::CreateNew)).await;
    let handle = match created {
        Ok(completed) => match &*completed {
            Outcome::Opened(handle) => handle.clone(),
            _ => return Err(io_error(&path, io::ErrorKind::InvalidData.into())),
        },
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            open(io, &path, file(OpenMode::ReadWrite)).await?
        }
        Err(error) => return Err(io_error(&path, error)),
    };
    let locked = Operation::LockExclusive {
        handle: handle.clone(),
    };
    run(io, &path, locked).await?;
    Ok(handle)
}

/// Persist the directory entry changes made below `directory`.
pub(crate) async fn sync_directory(io: &Local, directory: &Path) -> Result<(), StartupError> {
    let path = directory.to_path_buf();
    let handle = open(io, directory, Operation::OpenDirectory { path }).await?;
    let mode = SyncMode::All;
    let synced = run(
        io,
        directory,
        Operation::Sync {
            handle: handle.clone(),
            mode,
        },
    )
    .await;
    run(io, directory, Operation::Close { handle }).await?;
    synced.map(|_| ())
}

/// Whether a directory is at `path`.
pub(crate) async fn holds_directory(io: &Local, path: &Path) -> Result<bool, StartupError> {
    let operation = Operation::OpenDirectory { path: path.into() };
    let opened = match io.execute(Class::Progress, operation).await {
        Ok(opened) => opened,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(io_error(path, error)),
    };
    let Outcome::Opened(handle) = &*opened else {
        return Err(io_error(path, io::ErrorKind::InvalidData.into()));
    };
    let handle = handle.clone();
    // A lane may run as few as two jobs at once.
    drop(opened);
    run(io, path, Operation::Close { handle }).await?;
    Ok(true)
}

/// Remove `path` if it exists.
pub(super) async fn remove_file(io: &Local, path: &Path) -> Result<(), StartupError> {
    let operation = Operation::RemoveFile { path: path.into() };
    match io.execute(Class::Progress, operation).await {
        Ok(_) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_error(path, error)),
    }
}

/// Put `bytes` at `path` in `directory` whole: `staged` is written, synced,
/// and renamed over it, and the directory synced. A crash leaves the old or
/// the new file whole.
pub(super) async fn write_atomic(
    io: &Local,
    directory: &Path,
    staged: PathBuf,
    path: &Path,
    bytes: Vec<u8>,
) -> Result<(), StartupError> {
    remove_file(io, &staged).await?;
    let create = Operation::Open {
        path: staged.clone(),
        mode: OpenMode::CreateNew,
        direct: false,
        data_sync: false,
    };
    let handle = open(io, &staged, create).await?;
    let length = bytes.len();
    let write = Operation::Write {
        handle: handle.clone(),
        offset: 0,
        data: WriteBuffer::from_vec(bytes),
    };
    // A lane may run as few as two jobs at once: release the write before
    // the sync, or two of these writes on one lane wait for each other.
    let whole = run(io, &staged, write)
        .await
        .map(|completed| matches!(*completed, Outcome::Written(bytes) if bytes == length));
    let written = match whole {
        Ok(true) => {
            let sync = Operation::Sync {
                handle: handle.clone(),
                mode: SyncMode::All,
            };
            run(io, &staged, sync).await.map(|_| ())
        }
        Ok(false) => Err(io_error(&staged, io::ErrorKind::WriteZero.into())),
        Err(error) => Err(error),
    };
    run(io, &staged, Operation::Close { handle }).await?;
    if let Err(error) = written {
        remove_file(io, &staged).await?;
        return Err(error);
    }
    let rename = Operation::Rename {
        source: staged,
        destination: path.to_path_buf(),
    };
    run(io, path, rename).await?;
    sync_directory(io, directory).await
}

/// The first `limit + 1` bytes of the file at `path`, so a caller tells a
/// file within `limit` from a longer one.
pub(super) async fn read_whole(
    io: &Local,
    path: &Path,
    limit: usize,
) -> Result<Vec<u8>, StartupError> {
    let operation = Operation::Open {
        path: path.into(),
        mode: OpenMode::Read,
        direct: false,
        data_sync: false,
    };
    let handle = open(io, path, operation).await?;
    let read = Operation::Read {
        handle: handle.clone(),
        offset: 0,
        length: limit + 1,
    };
    // A lane may run as few as two jobs at once: copy the bytes out and
    // release the read before the close.
    let bytes = run(io, path, read).await.and_then(|read| match &*read {
        Outcome::Read(buffer) => Ok(buffer.as_slice().to_vec()),
        _ => Err(io_error(path, io::ErrorKind::InvalidData.into())),
    });
    run(io, path, Operation::Close { handle }).await?;
    bytes
}

/// Publish `record` in place of the log's previous record. A crash leaves
/// the old or the new record whole.
pub(crate) async fn publish(
    io: &Local,
    directory: &Path,
    record: &LogRecord,
) -> Result<(), StartupError> {
    let label = ozzy_config::log_label(record.log);
    let path = record_path(directory, &label);
    let staged = directory.join(format!("{label}.{STAGED}"));
    let encoded = record.encode()?.into_bytes();
    if encoded.len() > RECORD_BYTES {
        return Err(io_error(path, io::ErrorKind::InvalidInput.into()));
    }
    write_atomic(io, directory, staged, &path, encoded).await
}

/// Read one record file whole.
async fn read(io: &Local, path: &Path) -> Result<LogRecord, StartupError> {
    let bytes = read_whole(io, path, RECORD_BYTES).await?;
    let text = std::str::from_utf8(&bytes)
        .ok()
        .filter(|text| text.len() <= RECORD_BYTES)
        .ok_or_else(|| io_error(path, io::ErrorKind::InvalidData.into()))?;
    Ok(LogRecord::decode(text)?)
}

/// Names and kinds in a directory.
type Entries = Vec<(std::ffi::OsString, FileKind)>;

/// What `listing` yields for `directory`, owned, with the listing job
/// released. `None` for a missing directory.
async fn entries(
    io: &Local,
    directory: &Path,
    listing: Operation,
) -> Result<Option<Entries>, StartupError> {
    let entries = match io.execute(Class::Progress, listing).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error(directory, error)),
    };
    let Outcome::Directory(entries) = &*entries else {
        return Err(io_error(directory, io::ErrorKind::InvalidData.into()));
    };
    Ok(Some(
        entries
            .iter()
            .map(|entry| (entry.name.clone(), entry.kind))
            .collect(),
    ))
}

/// The entries of `directory`, at most `max_entries`. `None` for a missing
/// directory.
pub(super) async fn list(
    io: &Local,
    directory: &Path,
    max_entries: usize,
) -> Result<Option<Entries>, StartupError> {
    let listing = Operation::ReadDirectory {
        path: directory.into(),
        max_entries,
        max_name_bytes: max_entries.saturating_mul(64),
    };
    entries(io, directory, listing).await
}

/// Entries one listing job of [`load`] holds.
const PAGE: usize = 1024;

/// The entries of `directory` right after `after` by name, at most
/// [`PAGE`]. Empty at the end and for a missing directory.
async fn page(
    io: &Local,
    directory: &Path,
    after: Option<std::ffi::OsString>,
) -> Result<Entries, StartupError> {
    let listing = Operation::ReadDirectoryPage {
        path: directory.into(),
        after,
        max_entries: PAGE,
        max_name_bytes: PAGE * 64,
    };
    Ok(entries(io, directory, listing).await?.unwrap_or_default())
}

/// Every record in `directory`, however many it holds, a page at a time. A
/// missing directory holds none. Leftover staged files are removed.
pub(crate) async fn load(io: &Local, directory: &Path) -> Result<Vec<LogRecord>, StartupError> {
    let mut records = Vec::new();
    let mut trash = BTreeSet::new();
    let mut after = None;
    loop {
        let entries = page(io, directory, after).await?;
        let Some((last, _)) = entries.last() else {
            break;
        };
        after = Some(last.clone());
        for (name, kind) in entries {
            let path = directory.join(name);
            let extension = path.extension().and_then(|extension| extension.to_str());
            match (extension, kind) {
                (Some(RECORD), FileKind::File) => records.push(read(io, &path).await?),
                (Some(STAGED), FileKind::File) => remove_file(io, &path).await?,
                (Some(TRASH), FileKind::Directory) => drop(trash.insert(path)),
                _ => {}
            }
        }
    }
    for record in &mut records {
        let path = trash_path(directory, &ozzy_config::log_label(record.log));
        // A creation that never finished is discarded as one.
        if record.state != LogState::Deleted
            && trash.remove(&path)
            && record.state != LogState::Creating
        {
            record.state = LogState::Deleting;
        }
    }
    // The rest belongs to deletions that are done but for these, and is empty.
    // Whatever else is in there is not this broker's to remove.
    for path in trash {
        let remove = Operation::RemoveDirectory { path: path.clone() };
        match io.execute(Class::Progress, remove).await {
            Err(error) if error.kind() != io::ErrorKind::DirectoryNotEmpty => {
                return Err(io_error(path, error));
            }
            _ => {}
        }
    }
    Ok(records)
}

/// Remove the directory tree at `path`, if any, then persist the removal in
/// `parent`.
pub(crate) async fn remove_tree(
    io: &Local,
    parent: &Path,
    path: &Path,
) -> Result<(), StartupError> {
    if clear(io, path).await? {
        let remove = Operation::RemoveDirectory { path: path.into() };
        run(io, path, remove).await?;
    }
    sync_directory(io, parent).await
}

/// Remove everything in the directory at `path`, a bounded listing at a time,
/// and tell whether there is one. The files of a directory go after the
/// directories in it: a store that a stop left half removed still has the
/// marker of its recovery while it has a segment.
pub(crate) async fn clear(io: &Local, path: &Path) -> Result<bool, StartupError> {
    let mut found = false;
    let mut pending = vec![path.to_path_buf()];
    while let Some(directory) = pending.pop() {
        let Some(entries) = list(io, &directory, 4096).await? else {
            continue;
        };
        found = true;
        let (children, files): (Vec<_>, Vec<_>) = entries
            .into_iter()
            .partition(|(_, kind)| *kind == FileKind::Directory);
        if children.is_empty() {
            for (name, _) in files {
                remove_file(io, &directory.join(name)).await?;
            }
            if directory != path {
                let path = directory.clone();
                run(io, &directory, Operation::RemoveDirectory { path }).await?;
            }
        } else {
            // Come back to this directory once its children are gone.
            let children = children.into_iter().map(|(name, _)| directory.join(name));
            let children: Vec<_> = children.collect();
            pending.push(directory);
            pending.extend(children);
        }
    }
    Ok(found)
}

/// Remove the record of a log that never served, and persist the removal.
pub(crate) async fn discard(
    io: &Local,
    directory: &Path,
    record: &LogRecord,
) -> Result<(), StartupError> {
    let path = record_path(directory, &ozzy_config::log_label(record.log));
    remove_file(io, &path).await?;
    sync_directory(io, directory).await
}
