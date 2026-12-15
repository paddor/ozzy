//! Every runtime log and topic partition of one broker with its state,
//! shared by the broker handle and the shards.

use super::{CreateError, DeleteError, TopicStatus};
use ozzy_config::{LogState, RecordedTopic, TopicClass};
use ozzy_proto::{GroupId, TopicId};
use ozzy_runtime::log::Log;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, PoisonError},
};
use uuid::Uuid;

/// The topic a row is a partition of.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TopicRef {
    id: Uuid,
    name: Arc<str>,
    partitions: u32,
}

impl TopicRef {
    pub(crate) fn of(topic: &RecordedTopic) -> Self {
        Self {
            id: topic.id,
            name: topic.name.as_str().into(),
            partitions: topic.partitions,
        }
    }

    /// Whether the brokers keep this topic for themselves, as the catalog
    /// topic. It takes no room of the class and is not listed.
    fn internal(&self) -> bool {
        self.name.starts_with('_')
    }
}

#[derive(Debug)]
struct Row {
    state: LogState,
    log: Option<Log>,
    /// Absent for a log only the embedder reaches.
    topic: Option<TopicRef>,
}

impl Row {
    fn live(&self) -> bool {
        self.state != LogState::Deleted
    }
}

#[derive(Debug, Default)]
struct Rows {
    rows: BTreeMap<GroupId, Row>,
    /// Shards that have not read their records yet.
    loading: usize,
}

/// Every runtime log and topic partition of this broker and its state.
/// Shards write the rows of what they hold; the broker handle reads them
/// and reserves the rows of a topic it is about to create. Holds are a map
/// operation long.
#[derive(Debug, Clone, Default)]
pub(crate) struct LogTable {
    rows: Arc<Mutex<Rows>>,
}

impl LogTable {
    /// An empty table that `shards` shards still fill from their records.
    pub(crate) fn new(shards: usize) -> Self {
        let rows = Rows {
            rows: BTreeMap::new(),
            loading: shards,
        };
        Self {
            rows: Arc::new(Mutex::new(rows)),
        }
    }

    fn with<T>(&self, run: impl FnOnce(&mut Rows) -> T) -> T {
        run(&mut self.rows.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Add what a shard found recorded at start.
    pub(crate) fn record(&self, id: GroupId, state: LogState, topic: Option<TopicRef>) {
        let row = Row {
            state,
            log: None,
            topic,
        };
        self.with(|table| table.rows.insert(id, row));
    }

    /// One shard has added everything it found recorded.
    pub(crate) fn loaded(&self) {
        self.with(|table| table.loading = table.loading.saturating_sub(1));
    }

    /// Record the state of `id`, and its handle while it serves. A topic
    /// partition stays one.
    pub(crate) fn set(&self, id: GroupId, state: LogState, log: Option<Log>) {
        self.with(|table| {
            let row = table.rows.entry(id).or_insert(Row {
                state,
                log: None,
                topic: None,
            });
            (row.state, row.log) = (state, log);
        });
    }

    /// Forget a log that never served.
    pub(crate) fn forget(&self, id: GroupId) {
        self.with(|table| table.rows.remove(&id));
    }

    /// The handle of a ready log.
    pub(crate) fn log(&self, id: GroupId) -> Option<Log> {
        self.with(|table| table.rows.get(&id).and_then(|row| row.log.clone()))
    }

    /// Whether `id` is a partition of a topic, which only its topic
    /// deletes.
    pub(crate) fn of_topic(&self, id: GroupId) -> bool {
        self.with(|table| table.rows.get(&id).is_some_and(|row| row.topic.is_some()))
    }

    /// Embedder logs that hold or will hold a store: all but the deleted.
    pub(crate) fn live_logs(&self) -> usize {
        self.with(|table| {
            let rows = table.rows.values();
            rows.filter(|row| row.topic.is_none() && row.live()).count()
        })
    }

    /// The embedder logs and their states.
    pub(crate) fn states(&self) -> Vec<(GroupId, LogState)> {
        self.with(|table| {
            let rows = table.rows.iter();
            rows.filter(|(_, row)| row.topic.is_none())
                .map(|(id, row)| (*id, row.state))
                .collect()
        })
    }

    /// Reserve the partitions `groups` of `topic`, all or none. A topic
    /// that is already there with the same name and count keeps its rows
    /// and gets the missing ones. The catalog topic takes no room of the
    /// class.
    pub(crate) fn admit_topic(
        &self,
        class: &TopicClass,
        topic: &TopicRef,
        groups: &[GroupId],
    ) -> Result<(), CreateError> {
        self.with(|table| {
            if table.loading > 0 {
                return Err(CreateError::Busy);
            }
            let mut missing = Vec::new();
            for group in groups {
                match table.rows.get(group) {
                    Some(row) if row.topic.as_ref() != Some(topic) => {
                        return Err(CreateError::Exists);
                    }
                    Some(row) if matches!(row.state, LogState::Deleting | LogState::Deleted) => {
                        return Err(CreateError::Deleted);
                    }
                    Some(_) => {}
                    None => missing.push(*group),
                }
            }
            let class_room = |topic: &TopicRef| !topic.internal();
            let partitions = |row: &&Row| row.live() && row.topic.as_ref().is_some_and(class_room);
            let held = table.rows.values().filter(partitions);
            let topics: BTreeSet<_> = held
                .clone()
                .filter_map(|row| row.topic.as_ref())
                .map(|held| (held.id, &held.name))
                .collect();
            let known = topics.contains(&(topic.id, &topic.name));
            if !known && topics.iter().any(|(_, name)| **name == topic.name) {
                return Err(CreateError::Exists);
            }
            let full = !known && topics.len() >= class.max_topics
                || held.count() + missing.len() > class.max_partitions;
            if full && !topic.internal() {
                return Err(CreateError::Full);
            }
            for group in missing {
                let row = Row {
                    state: LogState::Creating,
                    log: None,
                    topic: Some(topic.clone()),
                };
                table.rows.insert(group, row);
            }
            Ok(())
        })
    }

    /// The partitions this broker holds of topic `id`, deleted ones
    /// included.
    pub(crate) fn topic_groups(&self, id: TopicId) -> Result<Vec<GroupId>, DeleteError> {
        let id = Uuid::from_bytes(*id.as_bytes());
        self.with(|table| {
            if table.loading > 0 {
                return Err(DeleteError::Busy);
            }
            let of_topic = |(_, row): &(&GroupId, &Row)| {
                row.topic.as_ref().is_some_and(|topic| topic.id == id)
            };
            let groups: Vec<_> = table
                .rows
                .iter()
                .filter(of_topic)
                .map(|(id, _)| *id)
                .collect();
            if groups.is_empty() {
                return Err(DeleteError::Unknown);
            }
            Ok(groups)
        })
    }

    /// Every runtime topic this broker records, deleted ones included, by
    /// ID. The catalog topic is not listed.
    pub(crate) fn topics(&self) -> Vec<TopicStatus> {
        self.with(|table| {
            let mut topics = BTreeMap::<Uuid, (TopicRef, Vec<LogState>)>::new();
            for row in table.rows.values() {
                if let Some(topic) = row.topic.as_ref().filter(|topic| !topic.internal()) {
                    let entry = topics.entry(topic.id);
                    entry
                        .or_insert_with(|| (topic.clone(), Vec::new()))
                        .1
                        .push(row.state);
                }
            }
            let status = |(topic, states): (TopicRef, Vec<LogState>)| {
                let all = |state| states.iter().all(|held| *held == state);
                let complete = states.len() == topic.partitions as usize;
                let state = if all(LogState::Deleted) {
                    LogState::Deleted
                } else if states.iter().any(|state| *state >= LogState::Deleting) {
                    LogState::Deleting
                } else if complete && all(LogState::Ready) {
                    LogState::Ready
                } else {
                    LogState::Creating
                };
                TopicStatus {
                    id: TopicId::from_bytes(*topic.id.as_bytes()),
                    name: topic.name.to_string(),
                    partitions: topic.partitions,
                    state,
                }
            };
            topics.into_values().map(status).collect()
        })
    }
}
