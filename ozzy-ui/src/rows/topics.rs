//! Every topic of the deployment.

use crate::{
    cluster::Cluster,
    format,
    model::Summary,
    table::{Column, Line, Value, column},
};
use ozzy_proto::admin::{TopicOrigin, TopicRow, TopicState};
use ratatui::style::Color;
use std::collections::BTreeMap;

pub(super) const COLUMNS: [Column; 10] = [
    column("Topic", 12, true),
    column("Partitions", 10, true),
    column("State", 8, true),
    column("Records/s", 9, true),
    column("Size", 9, true),
    column("Origin", 10, false),
    column("Keep age", 8, true),
    column("Keep bytes", 10, true),
    column("Dedup", 6, false),
    column("Delay", 6, false),
];

pub(super) fn lines(cluster: &Cluster) -> Vec<Line> {
    let mut summaries = BTreeMap::<&str, Summary>::new();
    for row in &cluster.partitions() {
        if let Some(name) = row.name {
            summaries.entry(&name.topic).or_default().add(row);
        }
    }
    let topics = cluster.topics().into_iter().flat_map(|topics| &topics.rows);
    let line = |topic: &TopicRow| {
        let summary = summaries.get(topic.name.as_str());
        let summary = summary.copied().unwrap_or_default();
        let mut values = values(topic);
        values.splice(
            3..3,
            [
                Value::rate(summary.records),
                Value::bytes(summary.bytes as f64),
            ],
        );
        Line::new(topic.name.clone(), values)
    };
    topics.map(line).collect()
}

/// What the catalog says about `topic`.
fn values(topic: &TopicRow) -> Vec<Value> {
    let state = match topic.state {
        TopicState::Creating => Value::text("creating").color(Color::Yellow),
        TopicState::Ready => Value::text("ready").color(Color::Green),
        TopicState::Deleting => Value::text("deleting").color(Color::Yellow),
    };
    let origin = match topic.origin {
        TopicOrigin::Configured => "configured",
        TopicOrigin::Created => "created",
    };
    let policy = topic.policy;
    let seconds = |secs: u64| format::age(secs.saturating_mul(1000));
    vec![
        Value::text(topic.name.clone()),
        Value::count(topic.partitions.into()),
        state,
        Value::text(origin),
        limit(policy.retention_age_secs, seconds),
        limit(policy.retention_bytes, |bytes| format::bytes(bytes as f64)),
        limit(policy.dedup_window_millis, format::age),
        limit(policy.delay_secs, seconds),
    ]
}

/// A limit, or a dash when the topic has none.
fn limit(value: u64, show: impl FnOnce(u64) -> String) -> Value {
    match value {
        0 => Value::text("-").color(Color::DarkGray),
        value => Value::number(value as f64, show(value)),
    }
}
