//! Every runtime log and topic partition of one broker with its state,
//! shared by the broker handle and the shards.

use super::{CreateError, DeleteError, TopicStatus};
use ozzy_config::{
    LogState, RecordedTopic, TopicClass, TopicDeduplication, TopicDelay, TopicRetention,
};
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
    pub(crate) id: Uuid,
    pub(crate) name: Arc<str>,
    pub(crate) partitions: u32,
    pub(crate) retention: TopicRetention,
    pub(crate) deduplication: Option<TopicDeduplication>,
    pub(crate) delay: Option<TopicDelay>,
}

impl TopicRef {
    pub(crate) fn of(topic: &RecordedTopic) -> Self {
        Self {
            id: topic.id,
            name: topic.name.as_str().into(),
            partitions: topic.partitions,
            retention: topic.retention,
            deduplication: topic.deduplication,
            delay: topic.delay,
        }
    }

    /// Whether `other` is the same topic, whatever its retention targets are
    /// now.
    fn same_topic(&self, other: &Self) -> bool {
        let retention = other.retention;
        *other
            == Self {
                retention,
                ..self.clone()
            }
    }

    /// Whether the brokers keep this topic for themselves, as the catalog
    /// topic. It takes no room of the class and is not listed.
    pub(crate) fn internal(&self) -> bool {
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
struct Content {
    rows: BTreeMap<GroupId, Row>,
    /// Shards that have not read their records yet.
    loading: usize,
    /// Counts the changes of `rows`.
    revision: u64,
}

/// Every runtime log and topic partition of this broker and its state.
/// Shards write the rows of what they hold; the broker handle reads them
/// and reserves the rows of a topic it is about to create. Holds are a map
/// operation long.
#[derive(Debug, Clone, Default)]
pub(crate) struct LogTable {
    rows: Arc<Mutex<Content>>,
}

impl LogTable {
    /// An empty table that `shards` shards still fill from their records.
    pub(crate) fn new(shards: usize) -> Self {
        let rows = Content {
            rows: BTreeMap::new(),
            loading: shards,
            revision: 0,
        };
        Self {
            rows: Arc::new(Mutex::new(rows)),
        }
    }

    fn with<T>(&self, run: impl FnOnce(&mut Content) -> T) -> T {
        run(&mut self.rows.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Run a change of the rows.
    fn change<T>(&self, run: impl FnOnce(&mut Content) -> T) -> T {
        self.with(|table| {
            table.revision += 1;
            run(table)
        })
    }

    /// How often the rows changed: a log or topic partition came, went, or
    /// changed its state.
    pub(crate) fn revision(&self) -> u64 {
        self.with(|table| table.revision)
    }

    /// Add what a shard found recorded at start.
    pub(crate) fn record(&self, id: GroupId, state: LogState, topic: Option<TopicRef>) {
        let row = Row {
            state,
            log: None,
            topic,
        };
        self.change(|table| table.rows.insert(id, row));
    }

    /// One shard has added everything it found recorded.
    pub(crate) fn loaded(&self) {
        self.with(|table| table.loading = table.loading.saturating_sub(1));
    }

    /// Record the state of `id`, and its handle while it serves. A topic
    /// partition stays one.
    pub(crate) fn set(&self, id: GroupId, state: LogState, log: Option<Log>) {
        self.change(|table| {
            let row = table.rows.entry(id).or_insert(Row {
                state,
                log: None,
                topic: None,
            });
            (row.state, row.log) = (state, log);
        });
    }

    /// Partition `id` has other retention targets now.
    pub(crate) fn retain(&self, id: GroupId, retention: TopicRetention) {
        self.change(|table| {
            let topic = table.rows.get_mut(&id).and_then(|row| row.topic.as_mut());
            if let Some(topic) = topic {
                topic.retention = retention;
            }
        });
    }

    /// Forget a log that never served.
    pub(crate) fn forget(&self, id: GroupId) {
        self.change(|table| table.rows.remove(&id));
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
                    Some(row)
                        if !row
                            .topic
                            .as_ref()
                            .is_some_and(|held| held.same_topic(topic)) =>
                    {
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
            table.revision += 1;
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

    /// The partitions this broker holds of topic `id`.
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

    /// Every runtime topic this broker holds a copy or part of, by ID. The
    /// catalog topic is not listed.
    pub(crate) fn topics(&self) -> Vec<TopicStatus> {
        let status = |(topic, state): (TopicRef, LogState)| TopicStatus {
            id: TopicId::from_bytes(*topic.id.as_bytes()),
            name: topic.name.to_string(),
            partitions: topic.partitions,
            state,
        };
        let topics = self.topic_rows().into_iter();
        topics
            .filter(|(topic, _)| !topic.internal())
            .map(status)
            .collect()
    }

    /// Every topic this broker records with what it holds of it, by ID:
    /// `Ready` once every partition serves. The catalog topic is among them.
    pub(crate) fn topic_rows(&self) -> Vec<(TopicRef, LogState)> {
        self.with(|table| {
            let mut topics = BTreeMap::<Uuid, (TopicRef, Vec<LogState>)>::new();
            for row in table.rows.values() {
                if let Some(topic) = &row.topic {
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
                let state = if states.iter().any(|state| *state >= LogState::Deleting) {
                    LogState::Deleting
                } else if complete && all(LogState::Ready) {
                    LogState::Ready
                } else {
                    LogState::Creating
                };
                (topic, state)
            };
            topics.into_values().map(status).collect()
        })
    }
}
