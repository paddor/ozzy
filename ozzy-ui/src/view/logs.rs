//! The Logs screen: the broker process's recent diagnostics, newest first.

use super::{SELECTED, clamp};
use crate::format;
use ozzy_proto::admin::{LogEntry, LogLevel};
use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::Stylize,
    text::Span,
    widgets::{Block, Cell, Row, Table, TableState},
};

const WIDTHS: [Constraint; 4] = [
    Constraint::Length(11),
    Constraint::Length(5),
    Constraint::Length(16),
    Constraint::Min(0),
];

/// Draw `entries`, the oldest first, with the selection of `state`.
pub(super) fn draw(
    entries: &[LogEntry],
    state: &mut TableState,
    frame: &mut Frame<'_>,
    area: Rect,
) {
    let rows = entries.iter().rev().map(|entry| {
        let level = match entry.level {
            LogLevel::Info => Span::raw("info"),
            LogLevel::Warn => "warn".yellow(),
            LogLevel::Error => "error".red(),
        };
        Row::new([
            Cell::from(format::uptime(entry.uptime_ms)),
            Cell::from(level),
            Cell::from(entry.thread.clone()),
            Cell::from(entry.message.clone()),
        ])
    });
    let title = if entries.is_empty() {
        "Logs (none)"
    } else {
        "Logs (broker uptime, newest first)"
    };
    let table = Table::new(rows, WIDTHS)
        .header(Row::new(["Uptime", "Level", "Thread", "Message"]).bold())
        .block(Block::bordered().title(title))
        .row_highlight_style(SELECTED);
    clamp(state, entries.len());
    frame.render_stateful_widget(table, area, state);
}
