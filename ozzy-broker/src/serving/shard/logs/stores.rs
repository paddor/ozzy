//! Storage steps of runtime logs: read what is recorded, make a store, and
//! remove one. Each runs on the shard's device lane, off its turns.

use super::super::install::{self, Reopened};
use crate::logs::{LogSetup, registry, stops::Stops};
use crate::{StartupError, replacement::Replacement};
use ozzy_config::{LogRecord, LogState};
use ozzy_io::Local;
use ozzy_runtime::replica_actor::PartitionActor;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

/// The guarded lane, the records, and the clean stops of the last run.
pub(super) type Loaded = (Local, Arc<[LogRecord]>, Arc<Stops>);

/// Lock the device's log directory, then read its records.
pub(super) async fn load(
    io: &Local,
    setup: &LogSetup,
    directory: &Path,
) -> Result<Loaded, StartupError> {
    crate::format::initialize_directory(io, directory).await?;
    let guarded = setup.guarded(io, directory).await?;
    let stops = setup.stops(&guarded, directory).await?;
    let records = setup.records(io, directory).await?;
    Ok((guarded, records, stops))
}

/// The store directory of a log, where its placement puts it, and where
/// it waits for removal.
pub(super) fn stores(directory: &Path, record: &LogRecord) -> (PathBuf, PathBuf) {
    let label = ozzy_config::log_label(record.log);
    (
        directory.join(&label),
        directory.join(format!("{label}.trash")),
    )
}

/// Record, format, and mark ready. The journal comes back open. A broker
/// that replaces a lost one makes a replicated log's store as a nonvoting
/// copy instead: it cannot know that it never voted in the log.
pub(super) async fn create(
    (io, setup, directory): &(Local, Arc<LogSetup>, PathBuf),
    replacement: &Replacement,
    record: &LogRecord,
) -> Result<Reopened, StartupError> {
    crate::format::initialize_directory(io, directory).await?;
    let replaces = replacement.on() && record.members.len() == 3;
    let voter = replaces.then(|| record.voter());
    let record = voter.as_ref().unwrap_or(record);
    registry::publish(io, directory, record).await?;
    let opened = if replaces {
        install::replace(io, setup, record).await?
    } else {
        Box::pin(install::make(io, setup, record)).await?
    };
    let ready = record.with_state(LogState::Ready);
    registry::publish(io, directory, &ready).await?;
    Ok(opened)
}

/// Remove what a log left on disk. An embedder log keeps its record as a
/// tombstone. A topic partition's record goes too: the catalog keeps the
/// topic deleted.
pub(super) async fn erase(
    io: &Local,
    directory: &Path,
    record: &LogRecord,
) -> Result<(), StartupError> {
    let (store, trash) = stores(directory, record);
    let rename = ozzy_io::Operation::Rename {
        source: store.clone(),
        destination: trash.clone(),
    };
    match io.execute(ozzy_io::Class::Progress, rename).await {
        Ok(_) => {}
        // A crash after the rename left only the trash, or nothing.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(crate::io_error(store, error)),
    }
    registry::remove_tree(io, directory, &trash).await?;
    if record.topic.is_some() {
        return registry::discard(io, directory, record).await;
    }
    registry::publish(io, directory, &record.with_state(LogState::Deleted)).await
}

/// Mark deleting, drain the actor, then erase. The actor drains beside the
/// write of the record: one that just started may hold the device jobs
/// the write waits for. There is none anymore when an earlier try failed.
pub(super) async fn delete(
    io: &Local,
    directory: &Path,
    record: &LogRecord,
    actor: Option<PartitionActor>,
) -> Result<(), StartupError> {
    let publish = registry::publish(io, directory, record);
    let drain = async {
        match actor {
            Some(actor) => actor.shutdown().await,
            None => Ok(()),
        }
    };
    // The actor drains whatever happened to the record.
    let (published, drained) = futures::join!(publish, drain);
    published?;
    drained.map_err(super::failure)?;
    erase(io, directory, record).await
}
