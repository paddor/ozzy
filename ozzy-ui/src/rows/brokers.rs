//! Problems, brokers, and one broker's counters.

use crate::{
    cluster::{Cluster, Link, Member},
    counters::{CONFIRM, EventRow, SYNC},
    devices::Device,
    facts::Facts,
    format,
    health::{Severity, problems as found},
    model::Copies,
    table::{Column, Line, Value, column},
};
use ozzy_proto::admin::EventKind;
use ratatui::style::Color;

pub(super) const PROBLEMS: [Column; 3] = [
    column("About", 8, true),
    column("Level", 8, true),
    column("Problem", 0, true),
];
const BROKERS: [Column; 16] = [
    column("Broker", 8, true),
    column("Link", 10, true),
    column("Leads", 6, true),
    column("Ready", 11, true),
    column("Clients", 8, true),
    column("Records/s", 9, true),
    column("Writes/s", 9, true),
    column("Reads/s", 9, false),
    column("Confirm", 8, false),
    column("Sync", 8, false),
    column("Free", 5, true),
    column("I/O errors", 10, false),
    column("Pending", 8, false),
    column("Uptime", 12, false),
    column("PID", 8, false),
    column("ID", 36, false),
];
pub(super) const THREADS: [Column; 1] = [column("Thread", 12, true)];
pub(super) const EVENTS: [Column; 3] = [
    column("Event", 24, true),
    column("Value", 16, true),
    column("/s", 10, true),
];

/// A single broker leads everything.
pub(super) fn columns(single: bool) -> Vec<Column> {
    let columns = BROKERS.into_iter();
    columns
        .filter(|column| !single || column.title != "Leads")
        .collect()
}

pub(super) fn problems(cluster: &Cluster) -> Vec<Line> {
    let line = |problem: crate::health::Problem| {
        let level = match problem.severity {
            Severity::Critical => Value::text("critical").color(Color::Red).bold(),
            Severity::Warning => Value::text("warning").color(Color::Yellow),
        };
        let values = vec![
            Value::text(problem.subject.clone()),
            level,
            Value::text(problem.what.clone()),
        ];
        Line::new(problem.key(), values)
    };
    found(cluster).into_iter().map(line).collect()
}

/// One line per watched broker, with its position as the key.
pub(super) fn brokers(cluster: &Cluster) -> Vec<Line> {
    let rows = cluster.partitions();
    let line = |(index, member): (usize, &Member)| {
        let facts = &member.facts;
        let id = facts.broker.as_ref().map(|broker| broker.id);
        // Nothing goes on in a broker that is gone.
        let live = member.link != Link::Lost;
        let broker = facts.broker.as_ref().filter(|_| live);
        let own = broker.map(|_| Copies::of(facts));
        let rate = |event| {
            let counter = facts.counter(event).filter(|_| live);
            counter.and_then(|(_, rate)| rate)
        };
        let average = |time| facts.average(time).filter(|_| live);
        let errors = facts.counter("io_failed").filter(|_| live);
        let errors = errors.map(|(errors, _)| errors);
        let leads = member.id().map(|id| Cluster::leads(&rows, id) as u64);
        let mut values = vec![Value::text(member.name().to_owned()), link(member.link)];
        if !cluster.single() {
            values.push(Value::maybe(leads, Value::count));
        }
        values.extend([
            Value::maybe(own.as_ref(), |own| ready(own.ready, own.partitions)),
            Value::maybe(facts.connections.as_ref().filter(|_| live), |links| {
                Value::count(links.clients.into())
            }),
            Value::maybe(
                member.history.records.latest().filter(|_| live),
                Value::rate,
            ),
            Value::maybe(rate("io_write_bytes"), Value::bytes),
            Value::maybe(rate("io_read_bytes"), Value::bytes),
            Value::maybe(average(CONFIRM), micros),
            Value::maybe(average(SYNC), micros),
            free(facts),
            Value::maybe(errors, |errors| match errors {
                0 => Value::count(0),
                errors => Value::count(errors).color(Color::Red),
            }),
            Value::maybe(own.as_ref(), |own| Value::bytes(own.pending_bytes as f64)),
            Value::maybe(broker, |_| {
                let uptime = facts.uptime_ms();
                Value::number(uptime as f64, format::uptime(uptime))
            }),
            Value::maybe(broker, |broker| Value::text(broker.pid.to_string())),
            Value::maybe(id, |id| Value::text(id.to_string())),
        ]);
        Line::new(index.to_string(), values)
    };
    cluster.members.iter().enumerate().map(line).collect()
}

fn micros(value: f64) -> Value {
    Value::number(value, format::micros(value))
}

fn link(link: Link) -> Value {
    match link {
        Link::Connecting => Value::text("connecting").color(Color::Yellow),
        Link::Up => Value::text("up").color(Color::Green),
        Link::Silent => Value::text("silent").color(Color::Red),
        Link::Lost => Value::text("gone").color(Color::Red),
    }
}

/// The free share of the fullest device.
fn free(facts: &Facts) -> Value {
    let devices = Device::all(facts);
    let known = devices
        .iter()
        .filter_map(|device| Some((device.free()?, device)));
    let fullest = known.min_by(|(a, _), (b, _)| a.total_cmp(b));
    Value::maybe(fullest, |(free, device)| {
        let value = Value::number(free, format!("{:.0}%", free * 100.0));
        match device.severity() {
            Some(Severity::Critical) => value.color(Color::Red),
            Some(Severity::Warning) => value.color(Color::Yellow),
            None => value,
        }
    })
}

/// How many of `all` partitions are ready.
fn ready(ready: usize, all: usize) -> Value {
    let value = Value::number(ready as f64, format!("{ready} of {all}"));
    if ready < all {
        value.color(Color::Yellow)
    } else {
        value
    }
}

/// The threads of the selected broker. Equal names tell apart by a number.
pub(super) fn threads(cluster: &Cluster) -> Vec<Line> {
    let names = cluster.current().map(|member| member.facts.thread_names());
    let names = names.unwrap_or_default();
    let line = |(index, name): (usize, &&str)| {
        let same = names[..index].iter().filter(|other| *other == name);
        let key = match same.count() {
            0 => (*name).to_owned(),
            place => format!("{name} #{}", place + 1),
        };
        let values = vec![Value::text(key.clone())];
        Line::new(key, values)
    };
    names.iter().enumerate().map(line).collect()
}

/// The counters of the thread `chosen` in [`threads`].
pub(super) fn events(cluster: &Cluster, chosen: Option<&str>, zeros: bool) -> Vec<Line> {
    let threads = threads(cluster);
    let mut keys = threads.iter().map(|line| Some(line.key.as_str()));
    let index = keys.position(|key| key == chosen).unwrap_or(0);
    let rows = cluster
        .current()
        .map(|member| member.facts.event_rows(index, zeros));
    let line = |row: EventRow<'_>| {
        let [value, rate] = amounts(&row);
        Line::new(
            row.name,
            vec![Value::text(row.name.to_owned()), value, rate],
        )
    };
    rows.unwrap_or_default().into_iter().map(line).collect()
}

/// An event's value and rate. Names ending in `_bytes` count bytes; gauges
/// can be negative for one thread.
pub(crate) fn amounts(row: &EventRow<'_>) -> [Value; 2] {
    let bytes = row.name.ends_with("_bytes");
    let amount = |value: u64| {
        if bytes {
            format::bytes(value as f64)
        } else {
            format::count(value)
        }
    };
    let signed = row.value.cast_signed();
    let value = if row.kind == EventKind::Gauge && signed < 0 {
        let shown = format!("-{}", amount(signed.unsigned_abs()));
        Value::number(signed as f64, shown)
    } else {
        Value::number(row.value as f64, amount(row.value))
    };
    let rate = Value::maybe(row.rate, if bytes { Value::bytes } else { Value::rate });
    [value, rate]
}
