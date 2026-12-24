//! The catalog topic of a single broker in its expansion. The store becomes
//! the source copy as a configured partition's does, and its record names
//! the three members. Created topics and embedder logs have no expansion:
//! a broker that holds one is refused.

use ozzy_config::{LOG_DIRECTORY, LogRecord, LogState};
use ozzy_proto::access::internal_topic;

use crate::logs::{LogSetup, group, registry};
use crate::{CheckedConfig, JournalPlan, StartupError, failure, io_error, provisioning};

/// Check, before anything changes, that every log record of the source is
/// one that [`expand_catalog`] carries over.
pub(super) fn check(three: &CheckedConfig, plan: &JournalPlan) -> Result<(), StartupError> {
    for device in three.local_broker()?.devices.values() {
        let logs = device.root.join(LOG_DIRECTORY);
        let entries = match std::fs::read_dir(&logs) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(io_error(&logs, error)),
        };
        for entry in entries {
            let path = entry.map_err(|error| io_error(&logs, error))?.path();
            if path
                .extension()
                .is_none_or(|extension| extension != "record")
            {
                continue;
            }
            let text = provisioning::read_bounded(&path, registry::RECORD_BYTES as u64)?;
            LogRecord::decode(&text)
                .map_err(StartupError::from)
                .and_then(|record| carried(plan.logs.as_deref(), &record))
                .map_err(|error| failure(format!("{}: {error}", path.display())))?;
        }
    }
    Ok(())
}

/// What `record` of the single broker becomes on the source of three.
/// `None` for a catalog topic that was never made: the start discards it.
fn carried(
    three: Option<&LogSetup>,
    record: &LogRecord,
) -> Result<Option<LogRecord>, StartupError> {
    let topic = record.topic.as_ref();
    if !topic.is_some_and(|topic| internal_topic(&topic.name)) {
        return Err(failure(
            "runtime logs and created topics cannot be expanded",
        ));
    }
    let three = three
        .filter(|three| three.topics.is_some())
        .ok_or_else(|| {
            failure(
                "the three brokers have no [runtime_topics] or keys, and would drop the catalog",
            )
        })?;
    if record.state == LogState::Creating {
        return Ok(None);
    }
    let creation = three.catalog().creation(0, &three.brokers());
    let copy = three
        .record(&creation, record.store)
        .map_err(|error| failure(error.to_string()))?
        .with_state(LogState::Ready);
    if !copy.alone().same_log(&record.alone()) {
        return Err(failure(
            "an expansion keeps the sizes of [runtime_topics] its catalog was made with",
        ));
    }
    Ok(Some(copy))
}

/// Convert the catalog topic of the stopped single broker, if `shard` holds
/// one, into the source copy of `three`: the store first, then its record.
/// `serve` refuses what a stop in between leaves, and the next call finishes
/// it. A finished conversion stays as it is.
///
/// # Errors
///
/// Fails while another process serves the logs of the device, on a catalog
/// `three` configures otherwise, and on any storage failure.
pub async fn expand_catalog(
    (single, three): (&JournalPlan, &JournalPlan),
    shard: u32,
    io: ozzy_io::Local,
) -> Result<(), StartupError> {
    let (Some(single), Some(three)) = (&single.logs, &three.logs) else {
        return Ok(());
    };
    let id = three.catalog().creation(0, &[]).id;
    let (owner, directory) = three.home(id)?;
    if three.topics.is_none() || owner != shard {
        return Ok(());
    }
    let records = three.records(&io, &directory).await?;
    let Some(record) = records.iter().find(|record| group(record) == id) else {
        return Ok(());
    };
    let Some(copy) = carried(Some(three), record)? else {
        return Ok(());
    };
    let io = three.guarded(&io, &directory).await?;
    let (store, replicated) = (single.journal(&record.alone())?, three.journal(&copy)?);
    Box::pin(store.expand_store(&replicated, io.clone())).await?;
    registry::publish(&io, &directory, &copy).await
}
