//! The Records screen: a page of records, and the selected one in full.

use super::CONTEXT;
use crate::{
    App,
    app::{Records, Selectable},
    format,
    records::{Record, Shown},
};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::Stylize,
    text::Line,
    widgets::{Block, Paragraph, Wrap},
};

pub(super) fn draw(app: &mut App, frame: &mut Frame<'_>, area: Rect) {
    let whole = app.records.as_ref().is_some_and(|records| records.whole);
    let share = if whole { 100 } else { 40 };
    let [list, below] =
        Layout::vertical([Constraint::Min(0), Constraint::Percentage(share)]).areas(area);
    if !whole {
        let title = app.records.as_ref().map(title).unwrap_or_default();
        app.draw_list(frame, list, Selectable::Records, title);
    }
    if let Some(failed) = app
        .records
        .as_ref()
        .and_then(|records| records.failed.clone())
    {
        let failed = Paragraph::new(failed.red()).wrap(Wrap { trim: false });
        return frame.render_widget(failed.block(Block::bordered().title("Not read")), below);
    }
    let Some(record) = app.selected_record() else {
        return frame.render_widget(Block::bordered(), below);
    };
    let title = format!("Record {}, ID {}", format::count(record.offset), record.id);
    let block = Block::bordered().title(title);
    // What the pane can show at most, were every character on its own.
    let room = usize::from(below.width) * usize::from(below.height);
    let text = Paragraph::new(parts(record, room)).wrap(Wrap { trim: false });
    frame.render_widget(text.block(block), below);
}

/// Which records of the partition the page has.
fn title(records: &Records) -> String {
    let partition = records.partition();
    let state = if records.reading { ", reading" } else { "" };
    let Some(page) = &records.page else {
        return format!("Records of {partition}{state}");
    };
    let end = format::count(page.end);
    match (page.records.first(), page.records.last()) {
        (Some(first), Some(last)) => {
            let (first, last) = (format::count(first.offset), format::count(last.offset));
            format!("Records of {partition}: {first} to {last}, the next gets {end}{state}")
        }
        _ => format!("Records of {partition}: none, the next gets {end}{state}"),
    }
}

/// Every part of `record`, each under its size when there are several.
fn parts(record: &Record, room: usize) -> Vec<Line<'static>> {
    let mut lines = Vec::new();
    let count = record.payload.len();
    for (index, part) in record.payload.iter().enumerate() {
        if count > 1 {
            let size = format::count(part.len() as u64);
            let heading = format!("part {} of {count}, {size} bytes", index + 1);
            lines.push(Line::from(heading.fg(CONTEXT)));
        }
        let shown = Shown::of(part, room);
        // A terminal has its own idea of how wide a tab is.
        let text = shown.text.replace('\t', "    ");
        lines.extend(text.lines().map(|line| Line::from(line.to_owned())));
        if shown.cut {
            lines.push(Line::from("(goes on)".fg(CONTEXT)));
        }
    }
    lines
}
