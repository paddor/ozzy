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
    /// and however many partitions it has now.
    fn same_topic(&self, other: &Self) -> bool {
        *other
            == Self {
                partitions: other.partitions,
                retention: other.retention,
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

    /// Add what a shard found recorded at start or is about to create.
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

    /// Record the state of `id`, which is here, and its handle while it
    /// serves.
    pub(crate) fn set(&self, id: GroupId, state: LogState, log: Option<Log>) {
        self.change(|table| {
            if let Some(row) = table.rows.get_mut(&id) {
                (row.state, row.log) = (state, log);
            }
        });
    }

    /// The topic of partition `id` is `topic` now.
    pub(crate) fn change_topic(&self, id: GroupId, topic: TopicRef) {
        self.change(|table| {
            if let Some(row) = table.rows.get_mut(&id) {
                row.topic = Some(topic);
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

    /// Reserve the partitions `groups` of `topic`, all or none, and tell which
    /// of them serve already. A topic that is already there with the same name
    /// keeps its rows and gets the missing ones. The catalog topic takes no
    /// room of the class.
    pub(crate) fn admit_topic(
        &self,
        class: &TopicClass,
        topic: &TopicRef,
        groups: &[GroupId],
    ) -> Result<BTreeSet<GroupId>, CreateError> {
        self.with(|table| {
            if table.loading > 0 {
                return Err(CreateError::Busy);
            }
            let mut missing = Vec::new();
            let mut ready = BTreeSet::new();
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
                    Some(row) if row.state == LogState::Ready => drop(ready.insert(*group)),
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
            Ok(ready)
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
    /// `Ready` once every partition serves. One that gets more partitions is
    /// listed with those it had until all of them serve. The catalog topic is
    /// among them.
    pub(crate) fn topic_rows(&self) -> Vec<(TopicRef, LogState)> {
        self.with(|table| {
            let mut topics = BTreeMap::<Uuid, Vec<(&TopicRef, LogState)>>::new();
            for row in table.rows.values() {
                if let Some(topic) = &row.topic {
                    topics.entry(topic.id).or_default().push((topic, row.state));
                }
            }
            topics.into_values().filter_map(held).collect()
        })
    }
}

/// What a broker holds of the topic with the partitions `rows`. Each names the
/// topic as it was when the partition last changed.
fn held(mut rows: Vec<(&TopicRef, LogState)>) -> Option<(TopicRef, LogState)> {
    rows.sort_by_key(|(topic, _)| topic.partitions);
    let (latest, _) = *rows.last()?;
    if rows.iter().any(|(_, state)| *state >= LogState::Deleting) {
        return Some((latest.clone(), LogState::Deleting));
    }
    let serving = |row: &&(_, LogState)| row.1 == LogState::Ready;
    let ready = rows.iter().take_while(serving).count();
    // Every partition below a count is there once that many rows name it or a
    // smaller one.
    let complete = |index: &usize| rows[*index].0.partitions as usize == index + 1;
    let served = (0..ready).rev().find(complete);
    Some(served.map_or_else(
        || (latest.clone(), LogState::Creating),
        |index| (rows[index].0.clone(), LogState::Ready),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic(partitions: u32) -> TopicRef {
        TopicRef {
            id: Uuid::from_bytes([1; 16]),
            name: "orders".into(),
            partitions,
            retention: TopicRetention::default(),
            deduplication: None,
            delay: None,
        }
    }

    /// Partition counts that rows name, with the state of each row.
    fn listed(rows: &[(u32, LogState)]) -> (u32, LogState) {
        let topics: Vec<_> = rows.iter().map(|(count, _)| topic(*count)).collect();
        let rows = topics.iter().zip(rows).map(|(topic, row)| (topic, row.1));
        let (topic, state) = held(rows.collect()).unwrap();
        (topic.partitions, state)
    }

    #[test]
    fn a_topic_that_gets_partitions_is_ready_with_those_it_had() {
        use LogState::{Creating, Deleting, Ready};
        assert_eq!(listed(&[(2, Ready)]), (2, Creating));
        assert_eq!(listed(&[(2, Ready), (2, Creating)]), (2, Creating));
        assert_eq!(listed(&[(2, Ready), (2, Ready)]), (2, Ready));
        // Two more: they come first, then the others learn of them.
        let (old, new) = ((2, Ready), (4, Creating));
        assert_eq!(listed(&[old, new, old]), (2, Ready));
        assert_eq!(listed(&[old, new, old, new]), (2, Ready));
        assert_eq!(listed(&[old, (4, Ready), old, new]), (2, Ready));
        assert_eq!(listed(&[old, (4, Ready), old, (4, Ready)]), (4, Ready));
        assert_eq!(listed(&[(4, Ready); 4]), (4, Ready));
        assert_eq!(listed(&[old, old, (4, Deleting)]), (4, Deleting));
    }
}
