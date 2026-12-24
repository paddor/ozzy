//! Consumer groups, and the cursors of one.

use crate::{
    format,
    model::{CursorRow, GroupRow},
    table::{Column, Line, Value, column},
};
use ratatui::style::Color;

pub(super) const GROUPS: [Column; 7] = [
    column("Group", 12, true),
    column("Members", 7, true),
    column("Lag", 13, true),
    column("Commits/s", 9, true),
    column("Lag/s", 9, true),
    column("Caught up in", 12, false),
    column("Missed", 11, false),
];
pub(super) const CURSORS: [Column; 6] = [
    column("Partition", 9, true),
    column("Lag", 11, true),
    column("Committed", 13, true),
    column("Next", 13, false),
    column("Missed", 11, false),
    column("Owner", 36, true),
];

pub(super) fn group(row: &GroupRow<'_>) -> Line {
    let members = match row.status.map(|_| row.members()) {
        None => Value::text("?"),
        Some(0) => Value::count(0).color(Color::Yellow),
        Some(members) => Value::count(members as u64),
    };
    let lag = row.lag();
    let trend = row.trend();
    let missed = row.cursors.iter().map(CursorRow::missed).sum();
    let values = vec![
        Value::text(row.label.clone()),
        members,
        Value::count(lag),
        Value::maybe(row.progress(), Value::rate),
        Value::maybe(trend, change),
        Value::maybe(trend, |trend| caught_up(lag, trend)),
        lost(missed),
    ];
    Line::new(row.id.to_string(), values)
}

/// Records per second a lag grows or shrinks.
fn change(trend: f64) -> Value {
    let size = format::rate(trend.abs());
    if trend > 0.0 {
        Value::number(trend, format!("+{size}")).color(Color::Yellow)
    } else if trend < 0.0 {
        Value::number(trend, format!("-{size}")).color(Color::Green)
    } else {
        Value::rate(0.0)
    }
}

/// How long the group needs for `lag` records at this pace.
fn caught_up(lag: u64, trend: f64) -> Value {
    if lag == 0 {
        Value::number(0.0, "now")
    } else if trend < 0.0 {
        let ms = lag as f64 * 1000.0 / -trend;
        Value::number(ms, format::uptime(ms as u64))
    } else {
        Value::text("never").color(Color::Yellow)
    }
}

/// Records retention deleted before the group read them.
fn lost(records: u64) -> Value {
    match records {
        0 => Value::count(0),
        records => Value::count(records).color(Color::Red),
    }
}

pub(super) fn cursor(row: &CursorRow<'_>) -> Line {
    let owner = match row.cursor.member {
        None => Value::text("none").color(Color::DarkGray),
        Some(member) => Value::text(member.to_string()),
    };
    let values = vec![
        Value::text(row.partition.clone()),
        Value::maybe(row.lag(), Value::count),
        Value::maybe(row.cursor.offset, Value::count),
        Value::count(row.next_offset),
        lost(row.missed()),
        owner,
    ];
    Line::new(row.partition.clone(), values)
}
