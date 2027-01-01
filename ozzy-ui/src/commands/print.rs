//! Lists as aligned text, or as JSON.

use crate::{
    cluster::{Cluster, Link, Member},
    counters::{CONFIRM, SYNC},
    devices::Device,
    format,
    health::{Problem, Severity},
    model::{Behind, ClientLinks, Copies, CursorRow, GroupRow, PartitionRow},
    records::{self, Record},
};
use ozzy::{
    Offset,
    admin::{PrincipalRow, TopicOrigin, TopicRow, TopicState, Topics},
};
use serde_json::{Map, Value};
use std::fmt::Display;

/// One value of a list.
#[derive(Clone, Debug)]
pub(super) enum Cell {
    /// Not known, or without a limit.
    None,
    Text(String),
    Count(u64),
    Bytes(u64),
    /// In milliseconds.
    Age(u64),
    /// Time since the start, in milliseconds.
    Uptime(u64),
    /// Per second.
    Rate(f64),
    /// Microseconds.
    Micros(f64),
    Flag(bool),
    List(Vec<String>),
    /// A list with a line for each entry.
    Lines(Vec<String>),
    /// Unix time in milliseconds.
    Time(u64),
    /// A record on a line, and all its parts.
    Record(String, Vec<Value>),
}

impl Cell {
    fn text(text: impl Into<String>) -> Self {
        Self::Text(text.into())
    }

    fn maybe<T>(value: Option<T>, show: impl FnOnce(T) -> Self) -> Self {
        value.map_or(Self::None, show)
    }

    /// A limit that zero turns off.
    fn limit(value: u64, show: impl FnOnce(u64) -> Self) -> Self {
        Self::maybe((value != 0).then_some(value), show)
    }

    fn list(items: &[impl Display]) -> Self {
        Self::List(items.iter().map(ToString::to_string).collect())
    }

    /// What `line` of the cell's row shows.
    fn show(&self, line: usize) -> String {
        if let Self::Lines(lines) = self {
            return match lines.get(line) {
                Some(text) => text.clone(),
                None if line == 0 => "-".into(),
                None => String::new(),
            };
        }
        if line > 0 {
            return String::new();
        }
        match self {
            Self::None | Self::Lines(_) => "-".into(),
            Self::Text(text) => text.clone(),
            Self::Count(count) => count.to_string(),
            Self::Bytes(bytes) => format::bytes(*bytes as f64),
            Self::Age(ms) => format::age(*ms),
            Self::Uptime(ms) => format::uptime(*ms),
            Self::Rate(rate) => format::rate(*rate),
            Self::Micros(time) => format::micros(*time),
            Self::Flag(set) => if *set { "yes" } else { "-" }.into(),
            Self::Time(ms) => ozzy_proto::utc(*ms),
            Self::Record(line, _) => line.clone(),
            Self::List(items) if items.is_empty() => "-".into(),
            Self::List(items) => items.join(","),
        }
    }

    fn json(&self) -> Value {
        match self {
            Self::None => Value::Null,
            Self::Text(text) => text.as_str().into(),
            Self::Count(value)
            | Self::Bytes(value)
            | Self::Age(value)
            | Self::Uptime(value)
            | Self::Time(value) => (*value).into(),
            Self::Record(_, parts) => parts.clone().into(),
            Self::Rate(value) | Self::Micros(value) => (*value).into(),
            Self::Flag(set) => (*set).into(),
            Self::List(items) | Self::Lines(items) => items.clone().into(),
        }
    }
}

/// A list: what its columns are called in text and in JSON, and its rows.
#[derive(Debug)]
pub(super) struct Listing {
    columns: Vec<(String, String)>,
    rows: Vec<Vec<Cell>>,
}

impl Listing {
    fn new<const N: usize>(columns: [(&str, &str); N], rows: Vec<[Cell; N]>) -> Self {
        let columns = columns.map(|(title, key)| (title.to_owned(), key.to_owned()));
        Self {
            columns: columns.into(),
            rows: rows.into_iter().map(Vec::from).collect(),
        }
    }

    /// Rows under a header, each column as wide as its widest cell.
    pub(super) fn text(&self) -> String {
        let titles = self.columns.iter().map(|(title, _)| title.clone());
        let mut lines = vec![titles.collect::<Vec<_>>()];
        for row in &self.rows {
            let tall = row.iter().map(|cell| match cell {
                Cell::Lines(lines) => lines.len(),
                _ => 1,
            });
            for line in 0..tall.max().unwrap_or(1).max(1) {
                lines.push(row.iter().map(|cell| cell.show(line)).collect());
            }
        }
        let width = |index: usize| {
            let cells = lines.iter().filter_map(|line| line.get(index));
            cells.map(|cell| cell.chars().count()).max().unwrap_or(0)
        };
        let widths: Vec<_> = (0..self.columns.len()).map(width).collect();
        let lines = lines.iter().map(|line| {
            let cells = line.iter().zip(&widths);
            let cells = cells.map(|(cell, &width)| format!("{cell:width$}"));
            let line = cells.collect::<Vec<_>>().join("  ");
            line.trim_end().to_owned() + "\n"
        });
        lines.collect()
    }

    /// One object per row.
    pub(super) fn json(&self) -> Value {
        let rows = self.rows.iter().map(|row| {
            let keys = self.columns.iter().map(|(_, key)| key.clone());
            let values = keys.zip(row.iter().map(Cell::json));
            Value::Object(values.collect::<Map<_, _>>())
        });
        Value::Array(rows.collect())
    }
}

pub(super) fn document(value: &Value) -> String {
    format!("{value:#}\n")
}

pub(super) fn done(done: &str) -> String {
    document(&serde_json::json!({ "done": done }))
}

pub(super) fn topics(topics: &Topics) -> Listing {
    let row = |row: &TopicRow| {
        let origin = match row.origin {
            TopicOrigin::Configured => "configured",
            TopicOrigin::Created => "created",
        };
        let state = match row.state {
            TopicState::Creating => "creating",
            TopicState::Ready => "ready",
            TopicState::Deleting => "deleting",
        };
        let policy = row.policy;
        let seconds = |secs: u64| Cell::Age(secs.saturating_mul(1000));
        [
            Cell::text(&row.name),
            Cell::Count(row.partitions.into()),
            Cell::text(origin),
            Cell::text(state),
            Cell::limit(policy.retention_age_secs, seconds),
            Cell::limit(policy.retention_bytes, Cell::Bytes),
            Cell::limit(policy.dedup_window_millis, Cell::Age),
            Cell::limit(policy.delay_secs, seconds),
        ]
    };
    let columns = [
        ("TOPIC", "topic"),
        ("PARTITIONS", "partitions"),
        ("ORIGIN", "origin"),
        ("STATE", "state"),
        ("KEEP AGE", "retention_age_ms"),
        ("KEEP BYTES", "retention_bytes"),
        ("DEDUP", "dedup_window_ms"),
        ("DELAY", "max_delay_ms"),
    ];
    Listing::new(columns, topics.rows.iter().map(row).collect())
}

pub(super) fn groups(groups: &[GroupRow<'_>]) -> Listing {
    let row = |group: &GroupRow<'_>| {
        [
            Cell::text(&group.label),
            Cell::Count(group.members() as u64),
            Cell::Count(group.cursors.len() as u64),
            Cell::Count(group.lag()),
            Cell::Count(group.cursors.iter().map(CursorRow::missed).sum()),
        ]
    };
    let columns = [
        ("GROUP", "group"),
        ("MEMBERS", "members"),
        ("PARTITIONS", "partitions"),
        ("LAG", "lag"),
        ("MISSED", "missed"),
    ];
    Listing::new(columns, groups.iter().map(row).collect())
}

pub(super) fn devices(cluster: &Cluster) -> Listing {
    let row = |(broker, device): (&str, Device<'_>)| {
        let row = device.row;
        let shards = row.shards.iter().map(ToString::to_string);
        [
            Cell::text(broker),
            Cell::text(&row.name),
            Cell::text(&row.root),
            Cell::maybe(row.space, |space| Cell::Bytes(space.total)),
            Cell::maybe(row.space, |space| Cell::Bytes(space.available)),
            Cell::Bytes(device.stored),
            Cell::Bytes(device.growth),
            Cell::List(shards.collect()),
        ]
    };
    let columns = [
        ("BROKER", "broker"),
        ("DEVICE", "device"),
        ("ROOT", "root"),
        ("SIZE", "bytes"),
        ("FREE", "free_bytes"),
        ("STORED", "stored_bytes"),
        ("MAY GROW", "growth_bytes"),
        ("SHARDS", "shards"),
    ];
    let devices = cluster.members.iter().flat_map(|member| {
        let devices = Device::all(&member.facts).into_iter();
        devices.map(|device| (member.name(), device))
    });
    Listing::new(columns, devices.map(row).collect())
}

pub(super) fn clients(cluster: &Cluster) -> Listing {
    let row = |client: &ClientLinks<'_>| {
        let row = client.row;
        [
            Cell::text(row.node.to_string()),
            Cell::maybe(row.holder.as_ref(), Cell::text),
            Cell::maybe(row.address, |address| Cell::text(address.to_string())),
            Cell::Flag(row.produces),
            Cell::Flag(row.consumes),
            Cell::Uptime(row.connected_ms),
            Cell::list(&client.brokers),
        ]
    };
    let columns = [
        ("CLIENT", "client"),
        ("HOLDER", "holder"),
        ("ADDRESS", "address"),
        ("WRITES", "writes"),
        ("READS", "reads"),
        ("CONNECTED", "connected_ms"),
        ("BROKERS", "brokers"),
    ];
    Listing::new(columns, cluster.clients().iter().map(row).collect())
}

/// An offset of each partition of `topic`.
pub(super) fn offsets(topic: &str, offsets: &[(u32, Offset)]) -> Listing {
    let row = |(partition, offset): &(u32, Offset)| {
        let partition = format!("{topic}/{partition}");
        [Cell::Text(partition), Cell::Count(offset.get())]
    };
    let columns = [("PARTITION", "partition"), ("OFFSET", "offset")];
    Listing::new(columns, offsets.iter().map(row).collect())
}

/// Text shows the start of each record. JSON has all of it: every part as a
/// string, or as its bytes in hex if it is not text.
pub(super) fn records(records: &[Record]) -> Listing {
    let part = |part: &[u8]| match records::text(part) {
        Some(text) => Value::from(text),
        None => serde_json::json!({ "hex": records::hex(part) }),
    };
    let row = |record: &Record| {
        let parts = record.payload.iter().map(|bytes| part(bytes));
        [
            Cell::Count(record.offset),
            Cell::maybe(record.made(), Cell::Time),
            Cell::Count(record.bytes()),
            Cell::text(record.id.to_string()),
            Cell::Record(record.line(records::ROOM), parts.collect()),
        ]
    };
    let columns = [
        ("OFFSET", "offset"),
        ("MADE (UTC)", "made_ms"),
        ("BYTES", "bytes"),
        ("ID", "id"),
        ("RECORD", "parts"),
    ];
    Listing::new(columns, records.iter().map(row).collect())
}

/// One row per principal, with a line for each of its keys.
pub(super) fn principals(rows: &[PrincipalRow]) -> Listing {
    let row = |row: &PrincipalRow| {
        let principal = &row.principal;
        let keys = principal.keys.iter().map(ToString::to_string);
        [
            Cell::text(&principal.name),
            Cell::Lines(keys.collect()),
            Cell::Flag(principal.password.is_some()),
            Cell::list(&principal.read),
            Cell::list(&principal.write),
            Cell::list(&principal.manage),
            Cell::list(&principal.groups),
            Cell::Flag(principal.observe),
            Cell::Flag(principal.gateway),
        ]
    };
    let columns = [
        ("PRINCIPAL", "principal"),
        ("KEYS", "keys"),
        ("PASSWORD", "password"),
        ("READ", "read"),
        ("WRITE", "write"),
        ("MANAGE", "manage"),
        ("GROUPS", "groups"),
        ("OBSERVE", "observe"),
        ("GATEWAY", "gateway"),
    ];
    Listing::new(columns, rows.iter().map(row).collect())
}

pub(super) fn partitions(cluster: &Cluster) -> Listing {
    let row = |row: &PartitionRow<'_>| {
        let log = row.log().map(|(log, _)| log);
        let leader = row.leader().map(|leader| {
            let name = cluster.broker_name(leader).map(str::to_owned);
            name.unwrap_or_else(|| leader.to_string())
        });
        let behind =
            cluster
                .brokers()
                .iter()
                .filter_map(|(name, id)| match Cluster::behind(row, *id) {
                    Behind::Ops(behind) => Some(format!("{name}:{behind}")),
                    Behind::Leader => None,
                    Behind::Unknown => Some(format!("{name}:?")),
                });
        [
            Cell::text(row.label()),
            Cell::maybe(leader, Cell::Text),
            Cell::Flag(cluster.serves(row)),
            Cell::maybe(log, |log| Cell::Count(log.first_offset)),
            Cell::maybe(log, |log| Cell::Count(log.next_offset)),
            Cell::maybe(log, |log| Cell::Bytes(log.segment_bytes)),
            Cell::List(behind.collect()),
        ]
    };
    let columns = [
        ("PARTITION", "partition"),
        ("LEADER", "leader"),
        ("SERVES", "serves"),
        ("FIRST", "first_offset"),
        ("NEXT", "next_offset"),
        ("SIZE", "bytes"),
        ("BEHIND", "operations_behind"),
    ];
    Listing::new(columns, cluster.partitions().iter().map(row).collect())
}

pub(super) fn brokers(cluster: &Cluster) -> Listing {
    let rows = cluster.partitions();
    let row = |member: &Member| {
        let facts = &member.facts;
        let known = facts.broker.as_ref();
        let own = Copies::of(facts);
        let link = match member.link {
            Link::Up => "up",
            Link::Silent => "silent",
            Link::Connecting | Link::Lost => "not reached",
        };
        let clients = facts.connections.as_ref().map(|links| links.clients);
        [
            Cell::text(member.name()),
            Cell::text(link),
            Cell::maybe(facts.release.as_deref(), Cell::text),
            Cell::maybe(member.id(), |id| {
                Cell::Count(Cluster::leads(&rows, id) as u64)
            }),
            Cell::maybe(known, |_| Cell::Count(own.ready as u64)),
            Cell::maybe(known, |_| Cell::Count(own.partitions as u64)),
            Cell::maybe(clients, |clients| Cell::Count(clients.into())),
            Cell::maybe(member.history.records.latest(), Cell::Rate),
            Cell::maybe(facts.average(CONFIRM), Cell::Micros),
            Cell::maybe(facts.average(SYNC), Cell::Micros),
            Cell::maybe(known, |_| Cell::Uptime(facts.uptime_ms())),
        ]
    };
    let columns = [
        ("BROKER", "broker"),
        ("LINK", "link"),
        ("RELEASE", "release"),
        ("LEADS", "leads"),
        ("READY", "ready"),
        ("PARTITIONS", "partitions"),
        ("CLIENTS", "clients"),
        ("RECORDS/S", "records_per_second"),
        ("CONFIRM", "confirm_us"),
        ("SYNC", "sync_us"),
        ("UPTIME", "uptime_ms"),
    ];
    Listing::new(columns, cluster.members.iter().map(row).collect())
}

pub(super) fn problems(problems: &[Problem]) -> Listing {
    let row = |problem: &Problem| {
        let level = match problem.severity {
            Severity::Critical => "critical",
            Severity::Warning => "warning",
        };
        [
            Cell::text(level),
            Cell::text(&problem.subject),
            Cell::text(&problem.what),
            Cell::text(problem.hint),
        ]
    };
    let columns = [
        ("LEVEL", "level"),
        ("ABOUT", "about"),
        ("PROBLEM", "problem"),
        ("HINT", "hint"),
    ];
    Listing::new(columns, problems.iter().map(row).collect())
}
