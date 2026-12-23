//! What one broker said last: the replies the screens are derived from.

use crate::model::RecordRate;
use ozzy_proto::{
    GroupId,
    admin::{Broker, Connections, Counters, LogEntry, Partitions, Request, Topics},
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

impl Sample for Partitions {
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

/// The latest replies of one broker, and what they say is out of date.
#[derive(Debug)]
pub(crate) struct Facts {
    pub(crate) broker: Option<Broker>,
    pub(crate) counters: Samples<Counters>,
    pub(crate) partitions: Samples<Partitions>,
    pub(crate) connections: Option<Connections>,
    /// The broker process's recent diagnostics, oldest first.
    pub(crate) logs: Vec<LogEntry>,
    pub(crate) topics: Option<Topics>,
    /// Records per second of each partition; see [`RecordRate`].
    pub(crate) record_rates: BTreeMap<GroupId, RecordRate>,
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
            broker: None,
            counters: Samples::new(),
            partitions: Samples::new(),
            connections: None,
            logs: Vec::new(),
            topics: None,
            record_rates: BTreeMap::new(),
            stale: true,
            revision: 0,
            changed: false,
        }
    }

    /// What the next refresh asks, in order.
    pub(crate) fn requests(&self) -> Vec<Request> {
        let mut requests = Vec::with_capacity(7);
        if self.stale {
            requests.push(Request::Broker);
        }
        requests.extend([
            Request::Counters,
            Request::Partitions,
            Request::Connections,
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
        self.broker = Some(broker);
        self.changed = false;
    }

    pub(crate) fn take_counters(&mut self, counters: Counters) {
        self.stale |= self.counters.push(counters);
    }

    pub(crate) fn take_partitions(&mut self, mut partitions: Partitions) {
        self.track_records(&partitions);
        self.keep_logs(&mut partitions);
        let changed = partitions.topics != self.revision;
        self.revision = partitions.topics;
        self.changed |= changed;
        self.stale |= changed | self.partitions.push(partitions);
    }

    pub(crate) fn take_topics(&mut self, topics: Topics) {
        self.topics = Some(topics);
        self.stale = self.changed;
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
        let Some(current) = &self.partitions.current else {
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
