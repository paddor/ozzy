//! Screens drawn from [`App`] state, with ratatui widgets only.

use crate::{
    App, Screen,
    app::{Command, Form, Selectable, Target},
    cluster::Link,
    counters::EventRow,
    health::{Severity, problems},
    rows::amounts,
    table::{Column, Line as Entry, Value, column},
};
use ozzy_proto::admin::{TopicOrigin, Topics};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Color, Style, Stylize},
    text::{Line, Span},
    widgets::{Block, Cell, Paragraph, Row, Table, Tabs, Wrap},
};

mod form;
mod groups;
mod help;
mod list;
mod overview;
mod partitions;
mod principals;
mod records;

const SELECTED: Style = Style::new().bg(Color::DarkGray);
const FOCUSED: Style = Style::new().fg(Color::Cyan);
/// Labels, hints, and details.
const CONTEXT: Color = Color::Gray;
const COUNTERS: [Column; 3] = [
    column("Counter", 20, true),
    column("Total", 14, true),
    column("/s", 9, true),
];

impl App {
    /// Draw the selected screen with its tab bar and key hints.
    pub fn draw(&mut self, frame: &mut Frame<'_>) {
        let [top, body, bottom] = Layout::vertical([
            Constraint::Length(1),
            Constraint::Min(0),
            Constraint::Length(1),
        ])
        .areas(frame.area());
        self.targets.clear();
        self.draw_tabs(frame, top);
        // The form goes below the screen it changes.
        let height = self.form.as_ref().map_or(0, Form::height);
        let [body, form_area] =
            Layout::vertical([Constraint::Min(0), Constraint::Length(height)]).areas(body);
        if let Some(form) = &self.form {
            form.draw(frame, form_area);
        }
        match self.screen {
            Screen::Overview => overview::draw(self, frame, body),
            Screen::Topics => {
                let title = room(self.cluster.topics());
                self.draw_list(frame, body, Selectable::Topics, title);
            }
            Screen::Partitions => partitions::draw(self, frame, body),
            Screen::Replication => partitions::draw_replication(self, frame, body),
            Screen::Groups => groups::draw(self, frame, body),
            Screen::Clients => self.draw_list(frame, body, Selectable::Clients, "Clients"),
            Screen::Principals => principals::draw(self, frame, body),
            Screen::Logs => self.draw_logs(frame, body),
            Screen::Counters => self.draw_counters(frame, body),
            Screen::Records => records::draw(self, frame, body),
        }
        self.draw_hints(frame, bottom);
        if self.help {
            help::draw(self.screen, frame, body);
        }
    }

    fn draw_tabs(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let status = self.status();
        let [tabs, status_area] = Layout::horizontal([
            Constraint::Min(0),
            Constraint::Length(status.width() as u16),
        ])
        .areas(area);
        let screens = self.screens();
        let titles = screens
            .iter()
            .enumerate()
            .map(|(index, screen)| format!("{} {}", (index + 1) % 10, screen.title()))
            .collect::<Vec<_>>();
        // Tabs pads each title with a space on both sides and puts a
        // one-column divider between them.
        let mut x = tabs.x;
        for (&screen, title) in screens.iter().zip(&titles) {
            let width = title.len() as u16 + 2;
            let tab = Rect::new(x, tabs.y, width, 1).intersection(tabs);
            self.targets.push((tab, Target::Tab(screen)));
            x = x.saturating_add(width + 1);
        }
        frame.render_widget(
            Tabs::new(titles)
                .select(self.tab())
                .highlight_style(Style::new().reversed()),
            tabs,
        );
        frame.render_widget(status, status_area);
    }

    /// How many brokers answer, and how much is wrong.
    fn status(&self) -> Line<'static> {
        let members = &self.cluster.members;
        let up = members.iter().filter(|member| member.link == Link::Up);
        let (up, all) = (up.count(), members.len());
        let color = match up {
            0 => Color::Red,
            up if up < all => Color::Yellow,
            _ => Color::Green,
        };
        let links = match (&members[..], up) {
            ([one], 0) => format!("{} not reached", one.name()),
            ([one], _) => one.name().to_owned(),
            _ => format!("{up} of {all} brokers"),
        };
        let mut spans = vec![links.fg(color)];
        let problems = problems(&self.cluster);
        if let Some(worst) = problems.first() {
            let color = match worst.severity {
                Severity::Critical => Color::Red,
                Severity::Warning => Color::Yellow,
            };
            spans.push(format!("  {} wrong", problems.len()).fg(color).bold());
        }
        spans.push(" ".into());
        Line::from(spans)
    }

    fn draw_hints(&self, frame: &mut Frame<'_>, area: Rect) {
        let prompt = match (&self.command, &self.form) {
            (Some(Command::Asking(question)), _) => {
                Some(format!("{}, any other key cancels", question.text))
            }
            (None, Some(_)) => Some("Enter sends  Esc cancels  Up/Down/Tab field".into()),
            _ if self.filtering => {
                let filter = &self.list(self.focused()).filter;
                Some(format!("/{filter}_  Enter keeps it  Esc shows all"))
            }
            _ => None,
        };
        if let Some(prompt) = prompt {
            return frame.render_widget(prompt.yellow().bold(), area);
        }
        let single = self.cluster.single();
        let here = match self.screen {
            Screen::Overview if single => "  Enter open",
            Screen::Overview => "  Enter open  b broker  m move leaders off",
            Screen::Topics => "  Enter partitions  n new  e retention  p more partitions  d delete",
            Screen::Partitions if single => "  Enter records",
            Screen::Partitions => "  Enter records  m move leader  M spread leaders",
            Screen::Records => "  Left older  Right newer  o offset  Enter whole record  Esc back",
            Screen::Clients | Screen::Logs => "",
            Screen::Replication => "  b broker  m move leader  M spread leaders",
            Screen::Groups => "  Left/Right table  Enter cursors, records  e reset  d delete",
            Screen::Principals => "  n new  e edit  d delete",
            Screen::Counters => "  Left/Right table  b broker  z zeros",
        };
        let hints = format!("q quit  ? help  / filter  s sort{here}");
        let status = match &self.command {
            Some(Command::Failed(error)) => error.clone().red(),
            Some(Command::Running(running)) => {
                format!("{} {}", running.doing, running.label).yellow()
            }
            Some(Command::Done(done)) => done.clone().green(),
            Some(Command::Asking(_)) | None => self.trouble(),
        };
        let [hints_area, status_area] =
            Layout::horizontal([Constraint::Length(hints.len() as u16), Constraint::Min(0)])
                .spacing(2)
                .areas(area);
        frame.render_widget(hints.dark_gray(), hints_area);
        // The start of a long one says more than its end.
        let status = Line::from(status);
        let status = if status.width() > usize::from(status_area.width) {
            status
        } else {
            status.right_aligned()
        };
        frame.render_widget(status, status_area);
    }

    /// The latest failure of a broker, the selected one's first.
    fn trouble(&self) -> Span<'static> {
        let members = self.cluster.members.iter();
        let mut members = self.cluster.current().into_iter().chain(members);
        let trouble = members.find_map(|member| {
            let error = member.error()?;
            Some(format!("{}: {error}", member.name()).red())
        });
        trouble.unwrap_or_default()
    }

    /// The Logs screen, with the selected message in full.
    fn draw_logs(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let [list, below] =
            Layout::vertical([Constraint::Min(0), Constraint::Length(5)]).areas(area);
        self.draw_list(frame, list, Selectable::Logs, "Logs");
        let lines = self.lines(Selectable::Logs);
        let chosen = self.list(Selectable::Logs).chosen(&lines);
        let message = chosen.and_then(|line| line.values.last());
        let message = message.cloned().unwrap_or_default();
        let message = Paragraph::new(message.text).wrap(Wrap { trim: false });
        frame.render_widget(message.block(Block::bordered().title("Message")), below);
    }

    fn draw_counters(&mut self, frame: &mut Frame<'_>, area: Rect) {
        let [threads, events] =
            Layout::horizontal([Constraint::Length(28), Constraint::Min(0)]).areas(area);
        let broker = self
            .cluster
            .current()
            .map(|member| member.name().to_owned());
        let title = broker.unwrap_or_default();
        self.draw_list(frame, threads, Selectable::Threads, title);
        let thread = self.chosen(Selectable::Threads).unwrap_or_default();
        let zeros = if self.show_zero {
            ""
        } else {
            " (zeros hidden)"
        };
        let title = format!("{thread}{zeros}");
        self.draw_list(frame, events, Selectable::Events, title);
    }
}

/// The Topics screen's title, with the room for topics created at run time.
fn room(topics: Option<&Topics>) -> String {
    let Some(topics) = topics else {
        return "Topics (waiting for the broker)".into();
    };
    if topics.max_topics == 0 {
        return "Topics (none are created at run time)".into();
    }
    let created = topics.rows.iter();
    let created = created.filter(|row| row.origin == TopicOrigin::Created);
    let partitions: u64 = created.clone().map(|row| u64::from(row.partitions)).sum();
    format!(
        "Topics (created: {} of {}, partitions {partitions} of {})",
        created.count(),
        topics.max_topics,
        topics.max_partitions
    )
}

/// Labeled counters with their totals and rates.
fn counters(rows: &[(&'static str, EventRow<'_>)], title: String, area: Rect) -> Table<'static> {
    let line = |(label, row): &(&'static str, EventRow<'_>)| {
        let [value, rate] = amounts(row);
        Entry::new(*label, vec![Value::text(*label), value, rate])
    };
    let lines: Vec<_> = rows.iter().map(line).collect();
    list::plain(&COUNTERS, &lines, title, area)
}

/// A two-column table of labels and values.
fn pairs(title: String, pairs: Vec<(&'static str, String)>) -> Table<'static> {
    let rows = pairs
        .into_iter()
        .map(|(label, value)| Row::new([Cell::from(label.fg(CONTEXT)), Cell::from(value)]));
    Table::new(rows, [Constraint::Length(14), Constraint::Min(0)])
        .block(Block::bordered().title(title))
}
