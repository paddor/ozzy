//! The recent diagnostics of every broker, the newest first.

use crate::{
    cluster::{Cluster, Member},
    format,
    table::{Column, Line, Value, column},
};
use ozzy_proto::admin::LogLevel;
use ratatui::style::Color;

pub(super) const COLUMNS: [Column; 5] = [
    column("Ago", 8, true),
    column("Broker", 10, true),
    column("Level", 5, true),
    column("Thread", 16, false),
    column("Message", 0, true),
];

/// Brokers do not say when they started, so their entries line up by how
/// long ago they were.
pub(super) fn lines(cluster: &Cluster) -> Vec<Line> {
    let mut lines: Vec<_> = cluster.members.iter().flat_map(broker).collect();
    lines.sort_by_key(|(ago, _)| *ago);
    lines.into_iter().map(|(_, line)| line).collect()
}

/// The entries of `member` with their ages, the newest first.
fn broker(member: &Member) -> Vec<(u64, Line)> {
    let entries = &member.facts.logs;
    let now = member.facts.uptime_ms();
    let line = |(index, entry): (usize, &ozzy_proto::admin::LogEntry)| {
        let level = match entry.level {
            LogLevel::Info => Value::text("info"),
            LogLevel::Warn => Value::text("warn").color(Color::Yellow),
            LogLevel::Error => Value::text("error").color(Color::Red),
        };
        let ago = now.saturating_sub(entry.uptime_ms);
        // Entries of one millisecond tell apart by their order.
        let same = entries[..index].iter().rev();
        let place = same.take_while(|other| other.uptime_ms == entry.uptime_ms);
        let key = format!("{} {} {}", member.name(), entry.uptime_ms, place.count());
        let values = vec![
            Value::number(ago as f64, format::uptime(ago)),
            Value::text(member.name().to_owned()),
            level,
            Value::text(entry.thread.clone()),
            Value::text(entry.message.clone()),
        ];
        (ago, Line::new(key, values))
    };
    entries.iter().enumerate().rev().map(line).collect()
}
