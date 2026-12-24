//! The Principals screen: keys and rights, with the selected one in full.

use super::CONTEXT;
use crate::{
    App,
    app::{Selectable, joined},
};
use ozzy_proto::admin::PrincipalRow;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Stylize,
    text::Line,
    widgets::{Block, Paragraph, Wrap},
};
use std::fmt::Display;

pub(super) fn draw(app: &mut App, frame: &mut Frame<'_>, area: Rect) {
    let title = match &app.principals {
        None => "Principals (waiting for the broker)".to_owned(),
        Some(Err(reason)) => format!("Principals (not listed: {reason}; only an admin gets them)"),
        Some(Ok(rows)) if rows.is_empty() => {
            "Principals (none; brokers and admins are configured)".to_owned()
        }
        Some(Ok(_)) => "Principals".to_owned(),
    };
    let detail = app.selected_principal().map(|row| {
        let title = format!("{} (version {})", row.principal.name, row.version);
        (title, detail(row))
    });
    let height = detail
        .as_ref()
        .map_or(0, |(_, lines)| lines.len() as u16 + 2);
    let [list, below] =
        Layout::vertical([Constraint::Min(0), Constraint::Length(height)]).areas(area);
    app.draw_list(frame, list, Selectable::Principals, title);
    if let Some((title, lines)) = detail {
        let lines = Paragraph::new(lines).wrap(Wrap { trim: false });
        frame.render_widget(lines.block(Block::bordered().title(title)), below);
    }
}

fn detail(row: &PrincipalRow) -> Vec<Line<'static>> {
    let principal = &row.principal;
    let line = |label: &'static str, value: String| {
        Line::from(vec![format!("{label:<8}").fg(CONTEXT), value.into()])
    };
    let mut lines: Vec<_> = (principal.keys.iter())
        .map(|key| line("Key", key.to_string()))
        .collect();
    lines.extend([
        line("Read", patterns(&principal.read)),
        line("Write", patterns(&principal.write)),
        line("Manage", patterns(&principal.manage)),
        line("Groups", patterns(&principal.groups)),
    ]);
    lines
}

/// Patterns of topics or groups, or a dash for none.
fn patterns(patterns: &[impl Display]) -> String {
    match patterns {
        [] => "-".into(),
        patterns => joined(patterns, " "),
    }
}
