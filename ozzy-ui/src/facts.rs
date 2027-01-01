//! What one broker said last: the replies the screens are derived from.

use ozzy_proto::{
    ConsumerGroupId, GroupId,
    admin::{
        Broker, ClientRow, Connections, Counters, DeviceRow, LogEntry, PartitionState,
        PartitionStatus, Partitions, Request, Topics,
    },
};
use std::collections::BTreeMap;

/// A reply taken at a broker uptime.
pub(crate) trait Sample {
    fn uptime_ms(&self) -> u64;
}

impl Sample for Counters {
    fn uptime_ms(&self) -> u64 {
        self.uptime_ms
    }
}

/// The latest reply and the one before it, for rates.
#[derive(Debug)]
pub(crate) struct Samples<T> {
    pub(crate) current: Option<T>,
    previous: Option<T>,
}

impl<T: Sample> Samples<T> {
    const fn new() -> Self {
        Self {
            current: None,
            previous: None,
        }
    }

    /// Keep `sample`. Returns whether the broker restarted, which drops the
    /// previous sample.
    fn push(&mut self, sample: T) -> bool {
        let restarted = self
            .current
            .as_ref()
            .is_some_and(|current| sample.uptime_ms() < current.uptime_ms());
        self.previous = if restarted { None } else { self.current.take() };
        self.current = Some(sample);
        restarted
    }

    /// The previous sample and the milliseconds since it, when both exist.
    pub(crate) fn previous(&self) -> Option<(&T, u64)> {
        let current = self.current.as_ref()?;
        let previous = self.previous.as_ref()?;
        let elapsed = current.uptime_ms().checked_sub(previous.uptime_ms())?;
        (elapsed > 0).then_some((previous, elapsed))
    }
}

/// A position and how fast it moved between its last two readings. A busy
/// journal answers without its log; the screens show the previous one, which
/// would read as a stall, so only fresh logs count.
#[derive(Clone, Copy, Debug)]
struct Meter {
    uptime_ms: u64,
    position: u64,
    rate: Option<f64>,
}

impl Meter {
    /// Read `position` after `before`. A restarted broker starts over.
    fn read(before: Option<Self>, uptime_ms: u64, position: u64) -> Self {
        let rate = before.and_then(|before| {
            let elapsed = uptime_ms.checked_sub(before.uptime_ms)?;
            per_second(position, before.position, elapsed)
        });
        Self {
            uptime_ms,
            position,
            rate,
        }
    }
}

/// Change per second of a position that grew from `before` to `now`.
pub(crate) fn per_second(now: u64, before: u64, elapsed_ms: u64) -> Option<f64> {
    let grown = now.checked_sub(before)?;
    (elapsed_ms > 0).then_some(grown as f64 * 1000.0 / elapsed_ms as f64)
}

/// The latest replies of one broker, and what they say is out of date.
#[derive(Debug)]
pub(crate) struct Facts {
    /// The Ozzy release it runs, if it told.
    pub(crate) release: Option<String>,
    pub(crate) broker: Option<Broker>,
    pub(crate) counters: Samples<Counters>,
    pub(crate) partitions: Option<Partitions>,
    pub(crate) connections: Option<Connections>,
    pub(crate) devices: Vec<DeviceRow>,
    /// The connected clients, when a screen last asked for them.
    pub(crate) clients: Vec<ClientRow>,
    /// The broker process's recent diagnostics, oldest first.
    pub(crate) logs: Vec<LogEntry>,
    pub(crate) topics: Option<Topics>,
    /// The next record offset of each partition.
    records: BTreeMap<GroupId, Meter>,
    /// The committed operation of each partition.
    operations: BTreeMap<GroupId, Meter>,
    /// The committed offset of each consumer group on each partition.
    progress: BTreeMap<(GroupId, ConsumerGroupId), Meter>,
    /// Ask for the broker and its topics again: at start, after a lost link
    /// or a restart, and when the topics changed. The topics reply, the last
    /// of a refresh, ends it unless they changed again during that refresh.
    stale: bool,
    /// The topics revision of the last partitions reply.
    revision: u64,
    /// The revision changed after the broker was last taken, so what it
    /// said may be older than the change.
    changed: bool,
}

impl Facts {
    pub(crate) const fn new() -> Self {
        Self {
            release: None,
            broker: None,
            counters: Samples::new(),
            partitions: None,
            connections: None,
            devices: Vec::new(),
            clients: Vec::new(),
            logs: Vec::new(),
            topics: None,
            records: BTreeMap::new(),
            operations: BTreeMap::new(),
            progress: BTreeMap::new(),
            stale: true,
            revision: 0,
            changed: false,
        }
    }

    /// What the next refresh asks, in order.
    pub(crate) fn requests(&self) -> Vec<Request> {
        let mut requests = Vec::with_capacity(9);
        if self.stale {
            requests.push(Request::Broker);
        }
        requests.extend([
            Request::Counters,
            Request::Partitions,
            Request::Connections,
            Request::Devices,
            Request::Logs,
        ]);
        if self.stale {
            requests.push(Request::Topics);
        }
        requests
    }

    /// Ask for the broker and its topics again.
    pub(crate) const fn outdate(&mut self) {
        self.stale = true;
    }

    pub(crate) fn take_broker(&mut self, broker: Broker) {
        // Partitions of deleted topics are gone from the directory.
        let named = |group| broker.partitions.iter().any(|name| name.group == group);
        self.records.retain(|group, _| named(*group));
        self.operations.retain(|group, _| named(*group));
        self.progress.retain(|(group, _), _| named(*group));
        self.broker = Some(broker);
        self.changed = false;
    }

    pub(crate) fn take_counters(&mut self, counters: Counters) {
        self.stale |= self.counters.push(counters);
    }

    pub(crate) fn take_partitions(&mut self, mut partitions: Partitions) {
        self.meter(&partitions);
        self.keep_logs(&mut partitions);
        let changed = partitions.topics != self.revision;
        self.revision = partitions.topics;
        self.changed |= changed;
        let uptime_ms = partitions.uptime_ms;
        let before = self.partitions.replace(partitions);
        let restarted = before.is_some_and(|before| uptime_ms < before.uptime_ms);
        self.stale |= changed | restarted;
    }

    pub(crate) fn take_topics(&mut self, topics: Topics) {
        self.topics = Some(topics);
        self.stale = self.changed;
    }

    /// Read the fresh logs of `partitions`.
    fn meter(&mut self, partitions: &Partitions) {
        let now = partitions.uptime_ms;
        for row in &partitions.rows {
            let before = self.operations.get(&row.group).copied();
            let operations = Meter::read(before, now, row.committed);
            self.operations.insert(row.group, operations);
            let Some(log) = &row.log else {
                continue;
            };
            let before = self.records.get(&row.group).copied();
            let records = Meter::read(before, now, log.next_offset);
            self.records.insert(row.group, records);
            for cursor in &log.cursors {
                let Some(offset) = cursor.offset else {
                    continue;
                };
                let key = (row.group, cursor.group);
                let before = self.progress.get(&key).copied();
                self.progress.insert(key, Meter::read(before, now, offset));
            }
        }
    }

    /// The status of every partition whose shard answered last.
    pub(crate) fn statuses(&self) -> impl Iterator<Item = &PartitionStatus> {
        let partitions = self.partitions.iter();
        partitions.flat_map(|partitions| &partitions.rows)
    }

    /// Records per second that partition `group` gets.
    pub(crate) fn records(&self, group: GroupId) -> Option<f64> {
        self.records.get(&group)?.rate
    }

    /// Records per second that consumer group `reader` commits on partition
    /// `group`.
    pub(crate) fn progress(&self, group: GroupId, reader: ConsumerGroupId) -> Option<f64> {
        self.progress.get(&(group, reader))?.rate
    }

    /// Operations per second that partition `group` commits.
    pub(crate) fn operations(&self, group: GroupId) -> Option<f64> {
        self.operations.get(&group)?.rate
    }

    /// Milliseconds since the broker started, at its last answer.
    pub(crate) fn uptime_ms(&self) -> u64 {
        let counters = self.counters.current.as_ref().map(Sample::uptime_ms);
        let broker = || self.broker.as_ref().map(|broker| broker.uptime_ms);
        counters.or_else(broker).unwrap_or(0)
    }

    /// Shards that did not answer the latest partitions request.
    pub(crate) fn missing_shards(&self) -> u32 {
        let partitions = self.partitions.as_ref();
        partitions.map_or(0, |partitions| partitions.missing_shards)
    }

    /// While the broker replaces lost stores: how many of its partitions do
    /// not vote yet, and how many it has.
    pub(crate) fn replacing(&self) -> Option<(usize, usize)> {
        let partitions = self.partitions.as_ref()?;
        let rows = partitions.rows.iter();
        // One without a vote may wait for something it needs to get it.
        let left = rows.filter(|row| {
            let state = row.state;
            matches!(
                state,
                PartitionState::Electing | PartitionState::CatchingUp(_)
            )
        });
        (partitions.replacing).then(|| (left.count(), partitions.rows.len()))
    }

    /// Whether the broker runs without peers.
    pub(crate) fn single(&self) -> bool {
        self.broker
            .as_ref()
            .is_some_and(|broker| broker.brokers.len() == 1)
    }

    /// A busy journal answers without its committed state. Keep the last one
    /// the same process reported, so groups and offsets do not flicker.
    fn keep_logs(&self, partitions: &mut Partitions) {
        let Some(current) = &self.partitions else {
            return;
        };
        if partitions.uptime_ms < current.uptime_ms {
            return;
        }
        for row in partitions.rows.iter_mut().filter(|row| row.log.is_none()) {
            row.log = current
                .rows
                .iter()
                .find(|old| old.group == row.group)
                .and_then(|old| old.log.clone());
        }
    }
}
