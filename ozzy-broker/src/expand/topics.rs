//! The catalog topic and the created topics of a single broker in its
//! expansion. Each store becomes the source copy as a configured partition's
//! does, and its record names the three members. Embedder logs have no
//! expansion: a broker that holds one is refused.

use ozzy_config::{LOG_DIRECTORY, LogRecord, LogState, ShardPlan};
use ozzy_proto::access::internal_topic;
use std::collections::BTreeSet;

use crate::logs::{HeldTopic, LogSetup, group, registry};
use crate::{CheckedConfig, JournalPlan, StartupError, failure, files, io_error};

/// Check, before anything changes, that every log record of the source is
/// one that [`expand_topics`] carries over, and that the three brokers have
/// room for the topics.
pub(super) fn check(three: &CheckedConfig, plan: &JournalPlan) -> Result<(), StartupError> {
    let (mut topics, mut partitions) = (BTreeSet::new(), 0);
    for device in three.local_broker()?.devices.values() {
        let logs = device.root.join(LOG_DIRECTORY);
        let entries = match std::fs::read_dir(&logs) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(io_error(&logs, error)),
        };
        for entry in entries {
            let path = entry.map_err(|error| io_error(&logs, error))?.path();
            // The next start finishes the deletion of a store in the trash.
            let deleted = path.with_extension("trash").exists();
            let record = path
                .extension()
                .is_some_and(|extension| extension == "record");
            if deleted || !record {
                continue;
            }
            let text = files::read_bounded(&path, registry::RECORD_BYTES as u64)?;
            let copy = LogRecord::decode(&text)
                .map_err(StartupError::from)
                .and_then(|record| carried(plan.logs.as_deref(), &record))
                .map_err(|error| failure(format!("{}: {error}", path.display())))?;
            let topic = copy.and_then(|copy| copy.topic);
            if let Some(topic) = topic.filter(|topic| !internal_topic(&topic.name)) {
                topics.insert(topic.id);
                partitions += 1;
            }
        }
    }
    let class = plan.logs.as_ref().and_then(|logs| logs.topics);
    if class
        .is_some_and(|class| topics.len() > class.max_topics || partitions > class.max_partitions)
    {
        return Err(failure(format!(
            "[runtime_topics] of the three brokers has no room for the {} topics with {partitions} \
             partitions of this one",
            topics.len()
        )));
    }
    Ok(())
}

/// What `record` of the single broker becomes on the source of three.
/// `None` for a creation or a deletion that is not finished, which the start
/// discards or finishes.
fn carried(
    three: Option<&LogSetup>,
    record: &LogRecord,
) -> Result<Option<LogRecord>, StartupError> {
    let Some(topic) = &record.topic else {
        return Err(failure("runtime logs cannot be expanded"));
    };
    let three = three
        .filter(|three| three.topics.is_some())
        .ok_or_else(|| {
            failure(
                "the three brokers have no [runtime_topics] or keys, and would drop the catalog",
            )
        })?;
    if record.state != LogState::Ready {
        return Ok(None);
    }
    let held = if internal_topic(&topic.name) {
        three.catalog()
    } else {
        HeldTopic {
            topic: topic.clone(),
            segment_bytes: Some(record.segment_bytes),
            class: record.sizes(),
            sourced: topic.partitions,
        }
    };
    let creation = held.creation(topic.number, &three.brokers());
    let copy = three
        .record(&creation, record.store)
        .map_err(|error| failure(format!("topic {}: {error}", topic.name)))?
        .with_state(LogState::Ready);
    if !copy.alone().same_log(&record.alone()) {
        return Err(failure(format!(
            "topic {} would have other members or sizes on the three brokers",
            topic.name
        )));
    }
    Ok(Some(copy))
}

/// Convert the catalog topic and the created topics that `shard` of the
/// stopped single broker holds into the source copies of `three`: each store
/// first, then its record. `serve` refuses what a stop in between leaves, and
/// the next call finishes it. A finished conversion stays as it is.
///
/// # Errors
///
/// Fails while another process serves the logs of the device, on a topic
/// `three` configures otherwise, and on any storage failure.
pub async fn expand_topics(
    (single, three): (&JournalPlan, &JournalPlan),
    shard: &ShardPlan,
    io: ozzy_io::Local,
) -> Result<(), StartupError> {
    let (Some(single), Some(three)) = (&single.logs, &three.logs) else {
        return Ok(());
    };
    let directory = three.directory(&shard.device)?;
    let records = three.records(&io, &directory).await?;
    let mut copies = Vec::new();
    for record in records.iter() {
        if three.shard(group(record))? == shard.id
            && let Some(copy) = carried(Some(three), record)?
        {
            copies.push((record, copy));
        }
    }
    if copies.is_empty() {
        return Ok(());
    }
    let io = three.guarded(&io, &directory).await?;
    for (record, copy) in copies {
        let (store, replicated) = (single.journal(&record.alone())?, three.journal(&copy)?);
        Box::pin(store.expand_store(&replicated, io.clone())).await?;
        registry::publish(&io, &directory, &copy).await?;
    }
    Ok(())
}
