//! What a shard knows of its runtime logs: the record of each and its row in
//! the table the broker handle reads. Both change together.

use super::super::install::Reopened;
use crate::logs::{CreateError, Creation, LogSetup, LogTable, TopicRef, group};
use ozzy_config::{LogRecord, LogState};
use ozzy_proto::GroupId;
use ozzy_runtime::log::Log;
use std::collections::{BTreeMap, BTreeSet};

pub(in crate::serving::shard) struct Records {
    /// Every log of this broker and its state, for the broker handle.
    table: LogTable,
    /// Every log of this shard, tombstones included.
    logs: BTreeMap<GroupId, LogRecord>,
    /// Those whose creation failed and left something on disk.
    remains: BTreeSet<GroupId>,
}

impl Records {
    pub(super) fn new(table: LogTable) -> Self {
        Self {
            table,
            logs: BTreeMap::new(),
            remains: BTreeSet::new(),
        }
    }

    pub(super) fn get(&self, id: GroupId) -> Option<&LogRecord> {
        self.logs.get(&id)
    }

    /// Whether the creation of log `id` failed and left something on disk.
    pub(super) fn remains(&self, id: GroupId) -> bool {
        self.remains.contains(&id)
    }

    /// Add `record`, found at start or about to be created. The row the
    /// broker handle reserved for it can be gone.
    pub(super) fn add(&mut self, record: LogRecord) {
        let id = group(&record);
        let topic = record.topic.as_ref().map(TopicRef::of);
        self.table.record(id, record.state, topic);
        self.remains.remove(&id);
        self.logs.insert(id, record);
    }

    /// This shard has added everything it found recorded.
    pub(super) fn loaded(&self) {
        self.table.loaded();
    }

    /// Move log `id` to `state`. `log` is its handle while it serves.
    pub(in crate::serving::shard) fn mark(
        &mut self,
        id: GroupId,
        state: LogState,
        log: Option<Log>,
    ) {
        self.table.set(id, state, log);
        if let Some(record) = self.logs.get_mut(&id) {
            record.state = state;
        }
    }

    /// The store is open, with the record that is on disk now. That can have
    /// made this copy a voter for good, which no later record may take back.
    pub(super) fn published(&mut self, (record, opened): (LogRecord, Reopened)) -> Reopened {
        if let Some(known) = self.logs.get_mut(&group(&record)) {
            known.expansion = record.expansion;
        }
        opened
    }

    /// The topic partition of `record` is as that says now.
    pub(super) fn change(&mut self, record: LogRecord) {
        let id = group(&record);
        if let Some(topic) = &record.topic {
            self.table.change_topic(id, TopicRef::of(topic));
        }
        self.logs.insert(id, record);
    }

    /// The record to make for `creation`: that of a new log, or that of a
    /// ready one with its topic as it is now. `Err` holds the answer when
    /// there is nothing to do or the creation is refused.
    pub(super) fn admit(
        &self,
        setup: &LogSetup,
        creation: &Creation,
    ) -> Result<LogRecord, Result<(), CreateError>> {
        let id = creation.id;
        let known = self.logs.get(&id);
        let record = setup.record(creation, uuid::Uuid::now_v7());
        let record = record.map_err(|error| {
            if known.is_none() && creation.topic.is_some() {
                // Give back the row the broker handle reserved.
                self.table.forget(id);
            }
            Err(error)
        })?;
        let Some(known) = known else {
            // The broker handle admitted a topic partition.
            let full = record.topic.is_none()
                && self.table.live_logs() >= setup.logs.map_or(0, |class| class.max_logs);
            return if full {
                Err(Err(CreateError::Full))
            } else {
                Ok(record)
            };
        };
        if !known.same_log(&record) {
            return Err(Err(CreateError::Exists));
        }
        match known.state {
            LogState::Ready => known.with_newer_topic(&record).ok_or(Ok(())),
            LogState::Creating if self.remains(id) => Ok(record),
            LogState::Creating => Err(Err(CreateError::Busy)),
            LogState::Deleting | LogState::Deleted => Err(Err(CreateError::Deleted)),
        }
    }

    /// The creation of `record` failed. It may be asked for again, whether or
    /// not everything it left is `discarded`. A topic partition stays listed.
    pub(super) fn failed(&mut self, record: &LogRecord, discarded: bool) {
        let id = group(record);
        if !discarded {
            self.remains.insert(id);
        } else if record.topic.is_some() {
            self.logs.remove(&id);
        } else {
            self.forget(id);
        }
    }

    /// Forget log `id`, of which nothing is left.
    pub(super) fn forget(&mut self, id: GroupId) {
        self.remains.remove(&id);
        self.logs.remove(&id);
        self.table.forget(id);
    }

    /// Log `id` is off the disk. An embedder log stays as a tombstone; a
    /// topic partition is forgotten.
    pub(super) fn erased(&mut self, id: GroupId) {
        if self.get(id).is_some_and(|record| record.topic.is_some()) {
            self.forget(id);
        } else {
            self.remains.remove(&id);
            self.mark(id, LogState::Deleted, None);
        }
    }
}
