//! Lists as aligned text.

use crate::{format, model::GroupRow};
use ozzy::admin::{PrincipalRow, TopicOrigin, TopicState, Topics};
use std::fmt::Display;

/// Rows under a header, each column as wide as its widest cell.
fn table<const N: usize>(header: [&str; N], rows: Vec<[String; N]>) -> String {
    let mut widths = header.map(str::len);
    for row in &rows {
        for (width, cell) in widths.iter_mut().zip(row) {
            *width = cell.len().max(*width);
        }
    }
    let rows = std::iter::once(header.map(str::to_owned)).chain(rows);
    let lines = rows.map(|row| {
        let cells = row.iter().zip(widths);
        let cells = cells.map(|(cell, width)| format!("{cell:width$}"));
        let line = cells.collect::<Vec<_>>().join("  ");
        line.trim_end().to_owned() + "\n"
    });
    lines.collect()
}

pub(super) fn topics(topics: &Topics) -> String {
    let limit = |value: u64, show: &dyn Fn(u64) -> String| match value {
        0 => "-".to_owned(),
        value => show(value),
    };
    let seconds = |secs: u64| format::age(secs.saturating_mul(1000));
    let rows = topics.rows.iter().map(|row| {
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
        [
            row.name.clone(),
            row.partitions.to_string(),
            origin.to_owned(),
            state.to_owned(),
            limit(policy.retention_age_secs, &seconds),
            limit(policy.retention_bytes, &|bytes| format::bytes(bytes as f64)),
            limit(policy.dedup_window_millis, &format::age),
            limit(policy.delay_secs, &seconds),
        ]
    });
    let header = [
        "TOPIC",
        "PARTITIONS",
        "ORIGIN",
        "STATE",
        "KEEP AGE",
        "KEEP BYTES",
        "DEDUP",
        "DELAY",
    ];
    table(header, rows.collect())
}

pub(super) fn groups(groups: &[GroupRow<'_>]) -> String {
    let rows = groups.iter().map(|group| {
        let members = group.status.map_or(0, |status| status.members.len());
        [
            group.label.clone(),
            members.to_string(),
            group.cursors.len().to_string(),
            group.lag().to_string(),
        ]
    });
    table(["GROUP", "MEMBERS", "PARTITIONS", "LAG"], rows.collect())
}

/// One row per principal, then each further key on a row of its own.
pub(super) fn principals(rows: &[PrincipalRow]) -> String {
    fn patterns(patterns: &[impl Display]) -> String {
        match patterns {
            [] => "-".to_owned(),
            patterns => crate::app::joined(patterns, ","),
        }
    }
    let flag = |set: bool| if set { "yes" } else { "-" }.to_owned();
    let mut lines = Vec::new();
    for row in rows {
        let principal = &row.principal;
        let mut keys = principal.keys.iter().map(ToString::to_string);
        lines.push([
            principal.name.clone(),
            keys.next().unwrap_or_else(|| "-".to_owned()),
            flag(principal.password.is_some()),
            patterns(&principal.read),
            patterns(&principal.write),
            patterns(&principal.manage),
            patterns(&principal.groups),
            flag(principal.observe),
            flag(principal.gateway),
        ]);
        lines.extend(keys.map(|key| {
            let mut line: [String; 9] = Default::default();
            line[1] = key;
            line
        }));
    }
    let header = [
        "PRINCIPAL",
        "KEYS",
        "PASSWORD",
        "READ",
        "WRITE",
        "MANAGE",
        "GROUPS",
        "OBSERVE",
        "GATEWAY",
    ];
    table(header, lines)
}
