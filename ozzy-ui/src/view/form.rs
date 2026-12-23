//! The open form: one line per field, the one being typed marked.

use super::SELECTED;
use crate::app::Form;
use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::Stylize,
    widgets::{Block, Cell, Row, Table},
};

/// Width of the labels.
const LABELS: u16 = 18;

impl Form {
    /// Lines the form takes with its borders.
    pub(super) fn height(&self) -> u16 {
        self.fields.len() as u16 + 2
    }

    pub(super) fn draw(&self, frame: &mut Frame<'_>, area: Rect) {
        // Borders, the space between the columns, and the cursor.
        let room = area.width.saturating_sub(LABELS + 4).into();
        let rows = self.fields.iter().enumerate();
        let rows = rows.map(|(index, (label, value))| {
            let value = tail(value, room);
            if index == self.field {
                let typed = format!("{value}_");
                Row::new([Cell::from(label.bold()), Cell::from(typed)]).style(SELECTED)
            } else {
                Row::new([Cell::from(label.dark_gray()), Cell::from(value.to_owned())])
            }
        });
        let table = Table::new(rows, [Constraint::Length(LABELS), Constraint::Min(0)])
            .block(Block::bordered().title(self.title()));
        frame.render_widget(table, area);
    }
}

/// The last `room` characters of `value`, where typing goes on.
fn tail(value: &str, room: usize) -> &str {
    let skipped = value.chars().count().saturating_sub(room);
    let start = value.char_indices().nth(skipped);
    start.map_or("", |(start, _)| &value[start..])
}
