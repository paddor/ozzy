//! Partitions: their records and storage, and where their copies are.

use crate::{
    cluster::Cluster,
    format,
    model::{Behind, PartitionRow},
    table::{Column, Line, Value, column},
};
use ozzy_proto::{
    NodeId,
    admin::{CheckpointWait, PartitionState},
};
use ratatui::style::Color;
use std::borrow::Cow;

const PARTITIONS: [Column; 14] = [
    column("Partition", 9, true),
    column("Leader", 10, true),
    column("State", 9, true),
    column("Next offset", 13, true),
    column("Records/s", 9, true),
    column("Size", 9, true),
    column("First offset", 13, false),
    column("Segs", 5, false),
    column("Producers", 9, false),
    column("Dedup", 6, false),
    column("Ops/s", 7, false),
    column("Pending", 8, true),
    column("Held", 9, false),
    column("Shard", 5, false),
];
/// Before one column per broker.
const REPLICAS: [Column; 6] = [
    column("Partition", 9, true),
    column("Leader", 10, true),
    column("State", 9, true),
    column("View", 6, false),
    column("Committed", 13, true),
    column("Ops/s", 7, false),
];
const COPIES: [Column; 9] = [
    column("Broker", 8, true),
    column("Role", 16, true),
    column("Behind", 9, true),
    column("View", 6, false),
    column("Accepted", 13, true),
    column("Written", 13, false),
    column("Durable", 13, true),
    column("Committed", 13, true),
    column("Applied", 13, false),
];

/// A single broker leads every partition.
pub(super) fn columns(single: bool) -> Vec<Column> {
    let columns = PARTITIONS.into_iter();
    columns
        .filter(|column| !single || column.title != "Leader")
        .collect()
}

pub(super) fn replica_columns(brokers: &[(String, NodeId)]) -> Vec<Column> {
    let broker = |(name, _): &(String, NodeId)| Column {
        title: Cow::Owned(name.clone()),
        width: (name.len() as u16).max(9),
        keep: true,
    };
    let brokers = brokers.iter().map(broker);
    REPLICAS.into_iter().chain(brokers).collect()
}

pub(super) fn lines(cluster: &Cluster) -> Vec<Line> {
    let rows = cluster.partitions();
    rows.iter().map(|row| line(cluster, row)).collect()
}

/// The shard's name alone while none answered.
fn line(cluster: &Cluster, row: &PartitionRow<'_>) -> Line {
    let mut values = vec![Value::text(row.label())];
    if !cluster.single() {
        values.push(leader(cluster, row));
    }
    let log = row.log().map(|(log, _)| log);
    let status = row.best().map(|best| best.status);
    let stored = log.filter(|log| log.segments > 0);
    let dedup = log.and_then(|log| {
        let share = log.dedup_entries as f64 * 100.0 / log.dedup_limit?.get() as f64;
        Some(Value::number(share, format!("{}%", format::rate(share))))
    });
    values.extend([
        state(cluster, row),
        Value::maybe(log, |log| Value::count(log.next_offset)),
        Value::maybe(row.records(), Value::rate),
        Value::maybe(stored, |log| Value::bytes(log.segment_bytes as f64)),
        Value::maybe(log, |log| Value::count(log.first_offset)),
        Value::maybe(stored, |log| Value::count(log.segments.into())),
        Value::maybe(log, |log| Value::count(log.producers.into())),
        dedup.unwrap_or_default(),
        Value::maybe(row.operations(), Value::rate),
        Value::maybe(status, |status| Value::count(status.pending_operations)),
        Value::maybe(status, |status| {
            Value::bytes(status.pending_body_bytes as f64)
        }),
        Value::maybe(row.name, |name| Value::count(name.shard.into())),
    ]);
    Line::new(row.group.to_string(), values)
}

fn leader(cluster: &Cluster, row: &PartitionRow<'_>) -> Value {
    match row.leader() {
        Some(leader) => {
            let name = cluster.broker_name(leader).map(str::to_owned);
            Value::text(name.unwrap_or_else(|| leader.to_string()))
        }
        None if row.replicas.is_empty() => Value::default(),
        None => Value::text("none").color(Color::Red),
    }
}

fn state(cluster: &Cluster, row: &PartitionRow<'_>) -> Value {
    if row.replicas.is_empty() {
        Value::text("no answer").color(Color::Red)
    } else if row.leaderless() {
        Value::text("electing").color(Color::Yellow)
    } else if cluster.serves(row) {
        Value::text("ready").color(Color::Green)
    } else {
        Value::text("not ready").color(Color::Yellow)
    }
}

/// One line per partition with how far each broker is behind.
pub(super) fn replicas(cluster: &Cluster) -> Vec<Line> {
    let rows = cluster.partitions();
    let line = |row: &PartitionRow<'_>| {
        let status = row.best().map(|best| best.status);
        let mut values = vec![
            Value::text(row.label()),
            leader(cluster, row),
            state(cluster, row),
            Value::maybe(status, |status| Value::count(status.view)),
            Value::maybe(status, |status| Value::count(status.committed)),
            Value::maybe(row.operations(), Value::rate),
        ];
        let brokers = cluster.brokers().iter();
        values.extend(brokers.map(|(_, id)| behind(Cluster::behind(row, *id))));
        Line::new(row.group.to_string(), values)
    };
    rows.iter().map(line).collect()
}

fn behind(behind: Behind) -> Value {
    match behind {
        Behind::Leader => Value::text("leader").bold(),
        Behind::Ops(0) => Value::count(0),
        Behind::Ops(ops) => Value::count(ops).color(Color::Yellow),
        Behind::Unknown => Value::text("?").color(Color::DarkGray),
    }
}

/// Each broker's copy of the partition in `row`, as that broker reports it.
pub(crate) fn copies(cluster: &Cluster, row: &PartitionRow<'_>) -> (Vec<Column>, Vec<Line>) {
    let line = |(name, id): &(String, NodeId)| {
        let mut replicas = row.replicas.iter();
        let own = replicas.find(|replica| replica.broker() == Some(*id));
        let role = match own.map(|own| (own.status.state, own.leads())) {
            Some((PartitionState::Electing, _)) => Value::text("electing").color(Color::Yellow),
            Some((PartitionState::CatchingUp(wait), _)) => Value::text(match wait {
                None => "catching up",
                Some(CheckpointWait::Room) => "waits for room",
                Some(CheckpointWait::Memory) => "waits for memory",
                Some(CheckpointWait::Unfit) => "cannot catch up",
            })
            .color(Color::Yellow),
            Some((_, true)) => Value::text("leader").bold(),
            Some((_, false)) => Value::text("follower"),
            None => Value::text("no answer").color(Color::Red),
        };
        let own = own.map(|own| own.status);
        let mut values = vec![
            Value::text(name.clone()),
            role,
            behind(Cluster::behind(row, *id)),
        ];
        if let Some(own) = own {
            let positions = [
                own.view,
                own.accepted,
                own.written,
                own.durable,
                own.committed,
                own.applied,
            ];
            values.extend(positions.map(Value::count));
        }
        Line::new(name.clone(), values)
    };
    let lines = cluster.brokers().iter().map(line).collect();
    (COPIES.to_vec(), lines)
}
