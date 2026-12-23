//! The Topics screen: every topic of the deployment.

use super::{Column, SELECTED, clamp, column, fitted};
use crate::{app::topics::rows, format};
use ozzy_proto::admin::{TopicOrigin, TopicRow, TopicState, Topics};
use ratatui::{
    Frame,
    layout::Rect,
    style::Stylize,
    widgets::{Block, Cell, TableState},
};

const TOPIC_COLUMNS: [Column; 8] = [
    column("Topic", 12, true),
    column("Partitions", 10, true),
    column("Origin", 10, true),
    column("State", 8, true),
    column("Keep age", 8, true),
    column("Keep bytes", 10, true),
    column("Dedup", 6, false),
    column("Delay", 6, false),
];

/// Draw `topics` with the selection of `state`.
pub(super) fn draw(
    topics: Option<&Topics>,
    state: &mut TableState,
    frame: &mut Frame<'_>,
    area: Rect,
) {
    let rows = rows(topics);
    let cells = rows.iter().map(topic_cells).collect();
    let table = fitted(&TOPIC_COLUMNS, cells, area.width)
        .block(Block::bordered().title(title(topics)))
        .row_highlight_style(SELECTED);
    clamp(state, rows.len());
    frame.render_stateful_widget(table, area, state);
}

/// The table title with the room for topics created at run time.
fn title(topics: Option<&Topics>) -> String {
    let Some(topics) = topics else {
        return "Topics (waiting for the broker)".into();
    };
    if topics.max_topics == 0 {
        return "Topics (none are created at run time)".into();
    }
    let held = topics.rows.iter();
    let held: Vec<_> = held
        .filter(|row| row.origin == TopicOrigin::Created)
        .collect();
    let partitions: u64 = held.iter().map(|row| u64::from(row.partitions)).sum();
    format!(
        "Topics (created: {} of {}, partitions {} of {})",
        held.len(),
        topics.max_topics,
        partitions,
        topics.max_partitions
    )
}

/// A limit, or a dash when the topic has none.
fn limit(value: u64, show: impl FnOnce(u64) -> String) -> Cell<'static> {
    match value {
        0 => Cell::from("-".dark_gray()),
        value => Cell::from(show(value)),
    }
}

fn topic_cells(row: &TopicRow) -> (String, Vec<Cell<'static>>) {
    let origin = match row.origin {
        TopicOrigin::Configured => "configured",
        TopicOrigin::Created => "created",
    };
    let state = match row.state {
        TopicState::Creating => "creating".yellow(),
        TopicState::Ready => "ready".green(),
        TopicState::Deleting => "deleting".yellow(),
    };
    let policy = row.policy;
    let seconds = |secs: u64| format::age(secs.saturating_mul(1000));
    let cells = vec![
        Cell::from(row.partitions.to_string()),
        Cell::from(origin),
        Cell::from(state),
        limit(policy.retention_age_secs, seconds),
        limit(policy.retention_bytes, |bytes| format::bytes(bytes as f64)),
        limit(policy.dedup_window_millis, format::age),
        limit(policy.delay_secs, seconds),
    ];
    (row.name.clone(), cells)
}
