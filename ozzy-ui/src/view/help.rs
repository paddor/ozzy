//! The keys, over the screen.

use crate::Screen;
use ratatui::{
    Frame,
    layout::{Constraint, Rect},
    style::Stylize,
    widgets::{Block, Clear, Row, Table},
};

const KEYS: [(&str, &str); 16] = [
    ("Tab, 1-9", "another screen"),
    ("Up/Down, j/k", "select a line; PgUp, PgDn, Home, End too"),
    ("Left/Right, h/l", "the other table of the screen"),
    (
        "Enter",
        "more about the line, down to a partition's records",
    ),
    ("o", "go to an offset, where records are shown"),
    ("/", "show only lines with these words; Esc shows all"),
    ("s, S", "sort by the next column; the other way round"),
    ("b", "the next broker, for its facts and counters"),
    ("n, e, d", "new, edit, delete, where the screen has it"),
    (
        "m, M",
        "move a leader, or all of a broker; spread them evenly",
    ),
    ("z", "show counters that are zero"),
    ("r", "refresh now"),
    ("Mouse", "click tabs, lines, and column titles; scroll"),
    ("Shift+mouse", "select text, in most terminals"),
    ("?", "this list"),
    ("q, Esc", "quit"),
];

/// What `screen` is for.
const fn about(screen: Screen) -> &'static str {
    match screen {
        Screen::Overview => "What is wrong, every broker, and how much goes on.",
        Screen::Topics => "Every topic, with the traffic and size of all its partitions.",
        Screen::Partitions => "Every partition: its records, its storage, and its traffic.",
        Screen::Replication => "Where the copies are, how far behind, and the links between.",
        Screen::Groups => "Consumer groups: who reads, and how far each has come.",
        Screen::Clients => "Every connected client: whose it is, and where it is.",
        Screen::Principals => "Who may do what. Only an admin sees them.",
        Screen::Logs => "The recent diagnostics of every broker, the newest first.",
        Screen::Counters => "Every event counter of one broker, or of one of its threads.",
        Screen::Records => "The records of one partition. Left shows older ones, Right newer.",
    }
}

pub(super) fn draw(screen: Screen, frame: &mut Frame<'_>, area: Rect) {
    let height = KEYS.len() as u16 + 4;
    let area = area.centered(Constraint::Max(80), Constraint::Max(height));
    let first = [Row::new(["".into(), about(screen).bold()]), Row::default()];
    let keys = KEYS.map(|(key, does)| Row::new([key.cyan(), does.into()]));
    let rows = first.into_iter().chain(keys);
    let title = format!("{}: any key closes this", screen.title());
    let table = Table::new(rows, [Constraint::Length(16), Constraint::Min(0)])
        .block(Block::bordered().title(title));
    frame.render_widget(Clear, area);
    frame.render_widget(table, area);
}
