//! Tables an operator can move in, filter, and sort: their lines and state.

use ratatui::{
    style::{Color, Style},
    widgets::TableState,
};
use std::{borrow::Cow, cmp::Ordering};

/// One cell: what it shows, and the number it sorts by if it has one.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Value {
    pub(crate) text: Cow<'static, str>,
    pub(crate) style: Style,
    number: Option<f64>,
}

impl Value {
    pub(crate) fn text(text: impl Into<Cow<'static, str>>) -> Self {
        Self {
            text: text.into(),
            ..Self::default()
        }
    }

    /// `number` as `shown`.
    pub(crate) fn number(number: f64, shown: impl Into<Cow<'static, str>>) -> Self {
        Self {
            text: shown.into(),
            number: Some(number),
            ..Self::default()
        }
    }

    pub(crate) fn count(count: u64) -> Self {
        Self::number(count as f64, crate::format::count(count))
    }

    pub(crate) fn bytes(bytes: f64) -> Self {
        Self::number(bytes, crate::format::bytes(bytes))
    }

    pub(crate) fn rate(rate: f64) -> Self {
        Self::number(rate, crate::format::rate(rate))
    }

    /// The value `show` makes, or an empty cell.
    pub(crate) fn maybe<T>(value: Option<T>, show: impl FnOnce(T) -> Self) -> Self {
        value.map(show).unwrap_or_default()
    }

    pub(crate) fn is_number(&self) -> bool {
        self.number.is_some()
    }

    pub(crate) fn color(mut self, color: Color) -> Self {
        self.style = self.style.fg(color);
        self
    }

    pub(crate) fn bold(mut self) -> Self {
        self.style = self.style.bold();
        self
    }

    /// Numbers by size, then texts by letters, then empty cells.
    fn order(&self, other: &Self) -> Ordering {
        match (self.number, other.number) {
            (Some(a), Some(b)) => a.total_cmp(&b),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => self.text.cmp(&other.text),
        }
    }
}

/// One line of a table.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Line {
    /// Names what the line is about, the same at every refresh.
    pub(crate) key: String,
    pub(crate) values: Vec<Value>,
}

impl Line {
    pub(crate) fn new(key: impl Into<String>, values: Vec<Value>) -> Self {
        Self {
            key: key.into(),
            values,
        }
    }

    /// Whether some cell holds each word of `filter`, whatever the case.
    fn matches(&self, filter: &str) -> bool {
        let holds = |word: &str| {
            let mut values = self.values.iter();
            values.any(|value| value.text.to_lowercase().contains(word))
        };
        filter.to_lowercase().split_whitespace().all(holds)
    }
}

/// A table column: title, width, and whether a narrow screen keeps it.
#[derive(Clone, Debug)]
pub(crate) struct Column {
    pub(crate) title: Cow<'static, str>,
    /// Zero takes what the others leave.
    pub(crate) width: u16,
    pub(crate) keep: bool,
}

pub(crate) const fn column(title: &'static str, width: u16, keep: bool) -> Column {
    Column {
        title: Cow::Borrowed(title),
        width,
        keep,
    }
}

/// The column a table is sorted by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Sort {
    pub(crate) column: usize,
    pub(crate) reversed: bool,
}

/// How far a key moves the selection.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Move {
    By(isize),
    First,
    Last,
}

/// What the operator chose in one table. The selection stays with its line
/// when the lines move.
#[derive(Debug, Default)]
pub(crate) struct List {
    pub(crate) table: TableState,
    /// The key of the selected line; the first one while `None`.
    selected: Option<String>,
    pub(crate) filter: String,
    pub(crate) sort: Option<Sort>,
}

impl List {
    /// The lines that pass the filter, in the chosen order.
    pub(crate) fn arrange(&self, mut lines: Vec<Line>) -> Vec<Line> {
        lines.retain(|line| line.matches(&self.filter));
        if let Some(Sort { column, reversed }) = self.sort {
            // Large numbers and early letters come first.
            let number = |line: &Line| line.values.get(column).is_some_and(|v| v.number.is_some());
            let descending = lines.iter().any(number) != reversed;
            let empty = Value::default();
            lines.sort_by(|a, b| {
                let a = a.values.get(column).unwrap_or(&empty);
                let b = b.values.get(column).unwrap_or(&empty);
                let blank = |value: &Value| value.number.is_none() && value.text.is_empty();
                let order = a.order(b);
                let order = if descending { order.reverse() } else { order };
                blank(a).cmp(&blank(b)).then(order)
            });
        }
        lines
    }

    /// The position of the selected line in `lines`, or the nearest one.
    fn position(&self, lines: &[Line]) -> Option<usize> {
        let last = lines.len().checked_sub(1)?;
        let Some(selected) = &self.selected else {
            return Some(0);
        };
        let found = lines.iter().position(|line| line.key == *selected);
        Some(found.unwrap_or_else(|| self.table.selected().unwrap_or(0).min(last)))
    }

    /// The selected one of `lines`.
    pub(crate) fn chosen<'a>(&self, lines: &'a [Line]) -> Option<&'a Line> {
        lines.get(self.position(lines)?)
    }

    /// Point the drawn table at the selected one of `lines`.
    pub(crate) fn settle(&mut self, lines: &[Line]) {
        self.table.select(self.position(lines));
    }

    /// Select line `index` of `lines`, if there is one.
    pub(crate) fn select(&mut self, lines: &[Line], index: usize) {
        if let Some(line) = lines.get(index) {
            self.selected = Some(line.key.clone());
            self.table.select(Some(index));
        }
    }

    /// Select the line `key` once there is one. The selection stays in its
    /// place until then.
    pub(crate) fn await_key(&mut self, key: String) {
        self.selected = Some(key);
    }

    pub(crate) fn scroll(&mut self, lines: &[Line], movement: Move) {
        let Some(position) = self.position(lines) else {
            return;
        };
        let last = lines.len() - 1;
        let to = match movement {
            // The first line stays the first one, whichever that is.
            Move::First => {
                self.selected = None;
                return self.table.select(Some(0));
            }
            Move::Last => last,
            Move::By(step) => position.saturating_add_signed(step).min(last),
        };
        self.select(lines, to);
    }

    /// Sort by the next of `columns` columns, or as the broker lists them
    /// after the last one.
    pub(crate) fn sort_next(&mut self, columns: usize) {
        let next = self.sort.map_or(0, |sort| sort.column + 1);
        self.sort = (next < columns).then_some(Sort {
            column: next,
            reversed: false,
        });
    }

    /// Sort by `column`, or the other way round if it is the sorted one.
    pub(crate) fn sort_by(&mut self, column: usize) {
        let reversed = match self.sort {
            Some(sort) if sort.column == column => !sort.reversed,
            _ => false,
        };
        self.sort = Some(Sort { column, reversed });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lines(rows: &[(&str, Option<u64>)]) -> Vec<Line> {
        let line = |(name, number): &(&str, Option<u64>)| {
            let values = vec![
                Value::text((*name).to_owned()),
                Value::maybe(*number, Value::count),
            ];
            Line::new(*name, values)
        };
        rows.iter().map(line).collect()
    }

    fn keys(lines: &[Line]) -> Vec<&str> {
        lines.iter().map(|line| line.key.as_str()).collect()
    }

    #[test]
    fn lines_sort_by_number_or_letter_with_blanks_last() {
        let rows = lines(&[("b", Some(9)), ("c", None), ("a", Some(10))]);
        let mut list = List::default();
        assert_eq!(keys(&list.arrange(rows.clone())), ["b", "c", "a"]);
        list.sort_next(2);
        assert_eq!(keys(&list.arrange(rows.clone())), ["a", "b", "c"]);
        list.sort_by(0);
        assert_eq!(keys(&list.arrange(rows.clone())), ["c", "b", "a"]);
        list.sort_next(2);
        assert_eq!(keys(&list.arrange(rows.clone())), ["a", "b", "c"]);
        list.sort_by(1);
        assert_eq!(keys(&list.arrange(rows.clone())), ["b", "a", "c"]);
        list.sort_next(2);
        assert_eq!(list.sort, None);
    }

    #[test]
    fn a_filter_needs_every_word_in_some_cell() {
        let rows = lines(&[("orders/0", Some(1200)), ("orders/1", None)]);
        let mut list = List::default();
        for (filter, left) in [("ORDERS", 2), ("1,2 ord", 1), ("orders 7", 0), (" ", 2)] {
            filter.clone_into(&mut list.filter);
            assert_eq!(list.arrange(rows.clone()).len(), left, "{filter}");
        }
    }

    #[test]
    fn the_selection_stays_with_its_line() {
        let chosen = |list: &List, rows: &[Line]| list.chosen(rows).map(|line| line.key.clone());
        let mut list = List::default();
        let rows = lines(&[("a", None), ("b", None), ("c", None)]);
        list.scroll(&rows, Move::By(1));
        let moved = lines(&[("b", None), ("a", None), ("c", None)]);
        assert_eq!(chosen(&list, &moved).unwrap(), "b");
        list.settle(&moved);
        assert_eq!(list.table.selected(), Some(0));
        // The line is gone: the one in its place is next.
        list.scroll(&moved, Move::Last);
        let left = lines(&[("b", None), ("a", None)]);
        assert_eq!(chosen(&list, &left).unwrap(), "a");
        // The first line is whichever comes first.
        list.scroll(&left, Move::First);
        assert_eq!(chosen(&list, &rows).unwrap(), "a");
        assert_eq!(chosen(&list, &[]), None);
        list.settle(&[]);
        assert_eq!(list.table.selected(), None);
    }
}
