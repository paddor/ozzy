//! Storage steps of runtime logs: read what is recorded, make a store, and
//! remove one. Each runs on the shard's device lane, off its turns.

use super::super::install::{self, Reopened};
use crate::logs::{LogSetup, TopicRef, registry, stops::Stops};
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
fn stores(directory: &Path, record: &LogRecord) -> (PathBuf, PathBuf) {
    let label = ozzy_config::log_label(record.log);
    (
        directory.join(&label),
        registry::trash_path(directory, &label),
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

/// Remove what an unfinished creation left on disk, its record last.
pub(super) async fn discard(
    io: &Local,
    directory: &Path,
    record: &LogRecord,
) -> Result<(), StartupError> {
    let (store, _) = stores(directory, record);
    registry::remove_tree(io, directory, &store).await?;
    registry::discard(io, directory, record).await
}

/// Discard the failed creation of `record` if it is the catalog topic, and
/// tell whether nothing is left of it. Without that topic the broker takes no
/// request, so its owner asks again until this broker holds it. The copy never
/// served or voted: nothing depends on it.
pub(super) async fn discard_catalog(io: &Local, directory: &Path, record: &LogRecord) -> bool {
    let topic = record.topic.as_ref().map(TopicRef::of);
    let catalog = topic.is_some_and(|topic| topic.internal());
    catalog && discard(io, directory, record).await.is_ok()
}

/// Remove what a log left on disk. Renaming its store decides it: a start goes
/// on from there. An embedder log keeps its record as a tombstone. A topic
/// partition's record goes too, as the catalog keeps the topic deleted, so
/// that takes no room.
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
    // A lane may run as few as two jobs at once: release this one before the
    // next.
    let renamed = io.execute(ozzy_io::Class::Progress, rename).await.map(drop);
    match renamed {
        Ok(()) => registry::sync_directory(io, directory).await?,
        // A crash after the rename left only the trash, or nothing.
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(crate::io_error(store, error)),
    }
    // The record goes before the last of the store, and not the other way
    // round: a ready record without either would be a lost store.
    registry::clear(io, &trash).await?;
    if record.topic.is_some() {
        registry::discard(io, directory, record).await?;
    } else {
        registry::publish(io, directory, &record.with_state(LogState::Deleted)).await?;
    }
    registry::remove_tree(io, directory, &trash).await
}

/// Mark deleting, drain the actor, then erase. The actor drains beside the
/// write of the record: one that just started may hold the device jobs
/// the write waits for. There is none anymore when an earlier try failed.
/// Without room for the record the renamed store says the same.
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
    match published {
        Err(error) if error.lacks_room() => {}
        published => published?,
    }
    drained.map_err(super::failure)?;
    erase(io, directory, record).await
}
