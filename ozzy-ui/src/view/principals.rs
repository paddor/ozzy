//! The Principals screen: keys and rights, with the selected one in full.

use super::{Column, SELECTED, clamp, column, fitted};
use crate::app::{PrincipalsPane, joined};
use ozzy_proto::admin::PrincipalRow;
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Stylize,
    text::Line,
    widgets::{Block, Cell, Paragraph, Wrap},
};
use std::fmt::Display;

const COLUMNS: [Column; 9] = [
    column("Principal", 12, true),
    column("Keys", 4, true),
    column("Password", 8, false),
    column("Read", 24, true),
    column("Write", 24, true),
    column("Manage", 16, false),
    column("Groups", 16, false),
    column("Observe", 7, false),
    column("Gateway", 7, false),
];

impl PrincipalsPane {
    /// Draw the principals over the selected one. Returns the table's area.
    pub(super) fn draw(&mut self, frame: &mut Frame<'_>, area: Rect) -> Rect {
        let detail = self.selected().map(detail);
        let height = detail.as_ref().map_or(0, |lines| lines.len() + 2);
        let [list, below] =
            Layout::vertical([Constraint::Min(0), Constraint::Length(height as u16)]).areas(area);
        let rows = self.rows.iter().flatten();
        let cells: Vec<_> = rows.map(cells).collect();
        let title = match &self.rows {
            None => "Principals (waiting for the broker)",
            Some(rows) if rows.is_empty() => "Principals (none; brokers and admins are configured)",
            Some(_) => "Principals",
        };
        clamp(&mut self.table, cells.len());
        let table = fitted(&COLUMNS, cells, list.width)
            .block(Block::bordered().title(title))
            .row_highlight_style(SELECTED);
        frame.render_stateful_widget(table, list, &mut self.table);
        if let Some((lines, row)) = detail.zip(self.selected()) {
            let title = format!("{} (version {})", row.principal.name, row.version);
            let lines = Paragraph::new(lines).wrap(Wrap { trim: false });
            frame.render_widget(lines.block(Block::bordered().title(title)), below);
        }
        list
    }
}

/// Patterns of topics or groups, or a dash for none.
fn patterns(patterns: &[impl Display]) -> String {
    match patterns {
        [] => "-".into(),
        patterns => joined(patterns, " "),
    }
}

fn cells(row: &PrincipalRow) -> (String, Vec<Cell<'static>>) {
    let principal = &row.principal;
    let flag = |set: bool| Cell::from(if set { "yes" } else { "-" });
    let cells = vec![
        Cell::from(principal.keys.len().to_string()),
        flag(principal.password.is_some()),
        Cell::from(patterns(&principal.read)),
        Cell::from(patterns(&principal.write)),
        Cell::from(patterns(&principal.manage)),
        Cell::from(patterns(&principal.groups)),
        flag(principal.observe),
        flag(principal.gateway),
    ];
    (principal.name.clone(), cells)
}

fn detail(row: &PrincipalRow) -> Vec<Line<'static>> {
    let principal = &row.principal;
    let line = |label: &'static str, value: String| {
        Line::from(vec![format!("{label:<8}").dark_gray(), value.into()])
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
