//! Any table an operator can move in: its title, columns, and lines.

use super::{FOCUSED, SELECTED};
use crate::{
    App,
    app::{Selectable, Target},
    table::{Column, Line as Entry, List, Sort, Value},
};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Color, Style, Stylize},
    text::Line,
    widgets::{Block, Cell, Row, Table},
};

/// Widest first column; longer texts are cut.
const MAX_LABEL: u16 = 40;
/// Least width of a column that takes what the others leave.
const MIN_REST: u16 = 20;

impl App {
    /// Draw `table` under `title`, with its filter and its order, where the
    /// mouse can reach it.
    pub(super) fn draw_list(
        &mut self,
        frame: &mut Frame<'_>,
        area: Rect,
        table: Selectable,
        title: impl Into<Line<'static>>,
    ) {
        let content = self.content(table);
        let (list, all) = (self.list(table), content.len());
        let lines = list.arrange(content);
        let focused = self.focused() == table;
        let mut title = title.into();
        if !list.filter.is_empty() || focused && self.filtering {
            let filter = format!("  /{} ({} of {all})", list.filter, lines.len());
            title.push_span(filter.yellow());
        }
        let border = if focused && self.screen.tables().1.is_some() {
            FOCUSED
        } else {
            Style::new()
        };
        let block = Block::bordered().title(title).border_style(border);
        let inner = block.inner(area);
        let columns = self.columns(table);
        let fit = fit(&columns, &lines, inner);
        let widget = widget(&columns, &lines, &fit, list.sort).block(block);
        if focused {
            self.page = usize::from(inner.height.saturating_sub(1));
        }
        let list = self.list_mut(table);
        list.settle(&lines);
        frame.render_stateful_widget(widget, area, &mut list.table);
        self.target(table, inner, &fit);
    }

    /// Let the mouse reach the titles and rows of `table`, drawn in `inner`.
    fn target(&mut self, table: Selectable, inner: Rect, fit: &[(usize, Rect)]) {
        let height = inner.height.min(1);
        for &(column, place) in fit {
            let title = Rect { height, ..place };
            self.targets.push((title, Target::Title { table, column }));
        }
        let rows = Rect {
            y: inner.y.saturating_add(height),
            height: inner.height - height,
            ..inner
        };
        let offset = self.list(table).table.offset();
        self.targets.push((rows, Target::Rows { table, offset }));
    }
}

/// A table nothing selects in.
pub(super) fn plain(
    columns: &[Column],
    lines: &[Entry],
    title: impl Into<Line<'static>>,
    area: Rect,
) -> Table<'static> {
    let block = Block::bordered().title(title);
    let fit = fit(columns, lines, block.inner(area));
    widget(columns, lines, &fit, List::default().sort).block(block)
}

/// The columns that show in `area`, with their places. The first one fits
/// its longest text, up to [`MAX_LABEL`]. When not every column fits, only
/// the kept ones show.
fn fit(columns: &[Column], lines: &[Entry], area: Rect) -> Vec<(usize, Rect)> {
    let labels = lines.iter().filter_map(|line| line.values.first());
    let longest = labels.map(|label| label.text.chars().count()).max();
    let longest = u16::try_from(longest.unwrap_or(0)).unwrap_or(MAX_LABEL);
    let width = |index: usize| match (index, columns[index].width) {
        (0, width) => longest.clamp(width, MAX_LABEL),
        (_, width) => width,
    };
    let least = |index: usize| match width(index) {
        0 => MIN_REST,
        width => width,
    };
    // One space goes between two columns.
    let needed: u16 = (0..columns.len()).map(|index| least(index) + 1).sum();
    let every = needed <= area.width + 1;
    let shown = (0..columns.len()).filter(|&index| every || columns[index].keep);
    let shown: Vec<_> = shown.collect();
    let widths = shown.iter().map(|&index| match width(index) {
        0 => Constraint::Fill(1),
        width => Constraint::Length(width),
    });
    let places = Layout::horizontal(widths).spacing(1).split(area);
    shown.into_iter().zip(places.iter().copied()).collect()
}

fn widget(
    columns: &[Column],
    lines: &[Entry],
    fit: &[(usize, Rect)],
    sort: Option<Sort>,
) -> Table<'static> {
    let numbers = |index: usize| {
        let mut values = lines.iter().filter_map(|line| line.values.get(index));
        values.any(Value::is_number)
    };
    let titles = fit.iter().map(|&(index, _)| {
        let title = Line::from(columns[index].title.clone()).bold();
        let mut title = align(title, numbers(index));
        if let Some(sort) = sort.filter(|sort| sort.column == index) {
            // An arrow, before the title so that no width cuts it.
            let arrow = if sort.reversed {
                "\u{2191}"
            } else {
                "\u{2193}"
            };
            title.spans.insert(0, arrow.into());
            title = title.fg(Color::Cyan);
        }
        Cell::from(title)
    });
    let rows = lines.iter().map(|line| {
        let values = fit.iter().map(|&(index, _)| line.values.get(index));
        Row::new(values.map(|value| value.map(cell).unwrap_or_default()))
    });
    let widths = fit.iter().map(|(_, place)| Constraint::Length(place.width));
    Table::new(rows, widths)
        .header(Row::new(titles))
        .row_highlight_style(SELECTED)
}

fn cell(value: &Value) -> Cell<'static> {
    let line = Line::styled(value.text.clone(), value.style);
    align(line, value.is_number()).into()
}

/// Numbers go to the right, so that their digits line up.
fn align(line: Line<'static>, number: bool) -> Line<'static> {
    if number { line.right_aligned() } else { line }
}
