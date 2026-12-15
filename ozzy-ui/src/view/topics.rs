//! The Topics screen: every topic of the deployment, and the form that
//! creates one.

use super::{Column, SELECTED, clamp, column, fitted};
use crate::{
    app::{FIELDS, Form, TopicsPane},
    format,
};
use ozzy_proto::admin::{TopicOrigin, TopicRow, TopicState};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Stylize,
    widgets::{Block, Cell, Row, Table},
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

impl TopicsPane {
    /// Draw the topics, and the form below them while it is open. Returns
    /// the area of the table.
    pub(super) fn draw(&mut self, frame: &mut Frame<'_>, area: Rect) -> Rect {
        // The form's fields and its borders.
        let form = self.form.as_ref().map_or(0, |_| FIELDS.len() + 2);
        let [list, form_area] =
            Layout::vertical([Constraint::Min(0), Constraint::Length(form as u16)]).areas(area);
        let rows = self.rows();
        let count = rows.len();
        let cells = rows.into_iter().map(topic_cells).collect();
        let table = fitted(&TOPIC_COLUMNS, cells, list.width)
            .block(Block::bordered().title(self.title()))
            .row_highlight_style(SELECTED);
        clamp(&mut self.table, count);
        frame.render_stateful_widget(table, list, &mut self.table);
        if let Some(form) = &self.form {
            frame.render_widget(form_table(form), form_area);
        }
        list
    }

    /// The table title with the room for topics created at run time.
    fn title(&self) -> String {
        let Some(topics) = &self.current else {
            return "Topics (waiting for the broker)".into();
        };
        if topics.max_topics == 0 {
            return "Topics (none are created at run time)".into();
        }
        let rows = self.rows().into_iter();
        let held: Vec<_> = rows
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
        TopicState::Deleted => "deleted".dark_gray(),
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

/// The form: one line per field, the one being typed marked.
fn form_table(form: &Form) -> Table<'static> {
    let rows = FIELDS.iter().zip(&form.values).enumerate();
    let rows = rows.map(|(index, (label, value))| {
        if index == form.field {
            let typed = format!("{value}_");
            Row::new([Cell::from(label.bold()), Cell::from(typed)]).style(SELECTED)
        } else {
            Row::new([Cell::from(label.dark_gray()), Cell::from(value.clone())])
        }
    });
    Table::new(rows, [Constraint::Length(18), Constraint::Min(0)])
        .block(Block::bordered().title("New topic"))
}
