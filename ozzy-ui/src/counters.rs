//! Event counters of one broker: totals, single threads, and rates.

use crate::facts::{Facts, per_second};
use ozzy_proto::admin::{Counters, EventKind};

/// Counters the Overview screen shows, with their labels.
pub(crate) const OVERVIEW: [(&str, &str); 15] = [
    ("native_proposal_committed", "Appends confirmed"),
    ("native_admission_refusal", "Appends refused"),
    ("client_limit_refusal", "Clients over limit"),
    ("client_key_refusal", "Unknown keys refused"),
    ("version_refusal", "Other protocols refused"),
    ("dispatcher_input_paused", "Input paused"),
    ("io_failed", "I/O errors"),
    ("reader_publication", "Reader publications"),
    ("historical_read_delivery", "Historical reads"),
    ("replica_send", "Replica sends"),
    ("replica_receive", "Replica receives"),
    ("replica_publication_gap", "Replica gaps"),
    ("io_write_bytes", "Disk writes"),
    ("io_read_bytes", "Disk reads"),
    ("storage_cleanup_removed", "Files cleaned up"),
];

/// Counters the Replication screen shows: how often followers miss, repair,
/// and refetch operations.
pub(crate) const REPAIRS: [(&str, &str); 8] = [
    ("replica_publication_gap", "Publication gaps"),
    ("replica_receive_gap", "Receive gaps"),
    ("replica_repair", "Repairs sent"),
    ("replica_probe", "Status probes"),
    ("replica_receive_duplicate", "Duplicates"),
    ("replica_receive_window_full", "Window full"),
    ("replay_disk_fetch", "Disk fetches"),
    ("replica_payload_bytes", "Bytes sent"),
];

/// Events that add up microseconds, each with what it counts them for.
pub(crate) const CONFIRM: (&str, &str) = ("append_confirm_us", "append_timed");
pub(crate) const WRITE: (&str, &str) = ("io_write_us", "io_write");
pub(crate) const SYNC: (&str, &str) = ("io_sync_us", "io_sync");

/// One event's value for the selected thread.
#[derive(Debug)]
pub(crate) struct EventRow<'a> {
    pub(crate) name: &'a str,
    pub(crate) kind: EventKind,
    pub(crate) value: u64,
    /// Per second, for counts only.
    pub(crate) rate: Option<f64>,
}

/// The first entry of the Counters screen's list totals every thread.
pub(crate) const ALL_THREADS: &str = "all threads";

impl Facts {
    /// The Counters screen's list: every thread, then each live thread and
    /// `exited`.
    pub(crate) fn thread_names(&self) -> Vec<&str> {
        let threads = self
            .counters
            .current
            .iter()
            .flat_map(|counters| &counters.threads);
        std::iter::once(ALL_THREADS)
            .chain(threads.map(|(name, _)| name.as_str()))
            .collect()
    }

    /// The events of thread `selected` in that list, without zero values
    /// unless `zeros`.
    pub(crate) fn event_rows(&self, selected: usize, zeros: bool) -> Vec<EventRow<'_>> {
        let Some(current) = &self.counters.current else {
            return Vec::new();
        };
        let Some(values) = thread_values(current, selected) else {
            return Vec::new();
        };
        let before = self.counters.previous().and_then(|(previous, elapsed)| {
            let thread = match selected {
                0 => Some(previous.totals.as_slice()),
                index => same_thread(current, previous, index - 1),
            };
            thread
                .filter(|before| before.len() == values.len())
                .map(|before| (before, elapsed))
        });
        current
            .events
            .iter()
            .zip(values)
            .enumerate()
            .filter(|(_, (_, value))| zeros || **value != 0)
            .map(|(index, ((name, kind), &value))| EventRow {
                name,
                kind: *kind,
                value,
                rate: before
                    .filter(|_| *kind == EventKind::Count)
                    .and_then(|(before, elapsed)| per_second(value, before[index], elapsed)),
            })
            .collect()
    }

    /// The total of `event` over every thread, and how fast it grows.
    pub(crate) fn counter(&self, event: &str) -> Option<(u64, Option<f64>)> {
        let current = self.counters.current.as_ref()?;
        let index = current.events.iter().position(|(name, _)| name == event)?;
        let value = *current.totals.get(index)?;
        let before = self.counters.previous();
        let rate = before
            .filter(|_| current.events[index].1 == EventKind::Count)
            .and_then(|(before, elapsed)| per_second(value, *before.totals.get(index)?, elapsed));
        Some((value, rate))
    }

    /// The average microseconds of a time such as [`CONFIRM`] since the reading
    /// before, if there was any.
    pub(crate) fn average(&self, (sum, count): (&str, &str)) -> Option<f64> {
        let rate = |event| self.counter(event)?.1;
        let (sum, count) = (rate(sum)?, rate(count)?);
        (count > 0.0).then_some(sum / count)
    }

    /// The labeled `events`, totaled over every thread, such as
    /// [`OVERVIEW`].
    pub(crate) fn labeled(
        &self,
        events: &[(&'static str, &'static str)],
    ) -> Vec<(&'static str, EventRow<'_>)> {
        let Some(current) = &self.counters.current else {
            return Vec::new();
        };
        let labeled = events.iter().filter_map(|&(event, label)| {
            let (value, rate) = self.counter(event)?;
            let (name, kind) = current.events.iter().find(|(name, _)| name == event)?;
            let row = EventRow {
                name,
                kind: *kind,
                value,
                rate,
            };
            Some((label, row))
        });
        labeled.collect()
    }
}

/// Values of list entry `index`: 0 totals every thread.
fn thread_values(counters: &Counters, index: usize) -> Option<&[u64]> {
    match index {
        0 => Some(&counters.totals),
        index => counters
            .threads
            .get(index - 1)
            .map(|(_, values)| values.as_slice()),
    }
}

/// The previous values of `current.threads[index]`. Names can repeat, so
/// the thread is matched by name and its place among equal names.
fn same_thread<'a>(current: &Counters, previous: &'a Counters, index: usize) -> Option<&'a [u64]> {
    let name = &current.threads.get(index)?.0;
    let place = current.threads[..index]
        .iter()
        .filter(|(other, _)| other == name)
        .count();
    previous
        .threads
        .iter()
        .filter(|(other, _)| other == name)
        .nth(place)
        .map(|(_, values)| values.as_slice())
}
