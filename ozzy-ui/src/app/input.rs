//! Keys and mouse events: screen and pane changes, commands, and selection.

use super::{
    Action, App, Command, Form, Key, Mouse, Pane, Screen, Selectable, Target, form::Typed, topics,
};
use crate::model::{EventRow, GroupRow};
use ozzy_proto::admin::Request;
use ratatui::{layout::Position, widgets::TableState};

impl App {
    /// Start what `key` does on this screen: `n` makes something new, `e`
    /// changes the selection, `d` deletes it. Nothing while a command runs.
    fn start(&mut self, key: char) {
        if matches!(self.command, Some(Command::Running { .. })) {
            return;
        }
        match (self.screen, key) {
            (Screen::Groups, 'd') => self.ask_delete(),
            (Screen::Topics, 'n') => self.open(topics::create(self.facts.topics.as_ref())),
            (Screen::Topics, 'd') => self.command = Some(self.ask_topic()),
            (Screen::Principals, 'n') => self.open(Ok(Form::principal(None))),
            (Screen::Principals, 'e') => self.open(self.principals.change()),
            (Screen::Principals, 'd') => self.command = Some(self.principals.ask_remove()),
            _ => {}
        }
    }

    /// The question before the selected topic is deleted, or why it stays.
    fn ask_topic(&self) -> Command {
        topics::ask_delete(self.facts.topics.as_ref(), &self.topic_table)
    }

    /// The Groups screen's selected group.
    pub(crate) fn selected_group(&self) -> Option<GroupRow<'_>> {
        let index = self.group_table.selected().unwrap_or(0);
        self.facts.group_rows().into_iter().nth(index)
    }

    /// The Threads screen's events of the selected thread.
    pub(crate) fn event_rows(&self) -> Vec<EventRow<'_>> {
        let thread = self.thread_table.selected().unwrap_or(0);
        self.facts.event_rows(thread, self.show_zero)
    }

    /// Ask to delete the selected group, when its plan names it.
    fn ask_delete(&mut self) {
        let Some(group) = self.selected_group() else {
            self.command = Some(Command::Failed("no group to delete".into()));
            return;
        };
        let (Some(topic), Some(status)) = (group.topic, group.status) else {
            let unnamed = format!("group {} has no plan here, so no name", group.label);
            self.command = Some(Command::Failed(unnamed));
            return;
        };
        let request = Box::new(Request::DeleteGroup {
            topic: topic.to_owned(),
            name: status.name.clone(),
        });
        let label = format!("group {}", group.label);
        self.command = Some(Command::Asking { request, label });
    }

    /// Apply `key` and say what the frontend does next.
    pub fn key(&mut self, key: Key) -> Action {
        if matches!(self.command, Some(Command::Asking { .. }))
            && let Some(Command::Asking { request, label }) = self.command.take()
        {
            if key != Key::Char('y') {
                return Action::None;
            }
            self.command = Some(Command::Running {
                doing: "deleting",
                label,
            });
            return Action::Command(*request);
        }
        if self.form.is_some() {
            return self.type_key(key);
        }
        match key {
            Key::Char('q') | Key::Esc => return Action::Quit,
            Key::Char('r') => return Action::Refresh,
            Key::Char(digit @ '1'..='9') => {
                if let Some(&screen) = digit
                    .to_digit(10)
                    .and_then(|digit| self.screens().get(digit as usize - 1))
                {
                    return self.show(screen);
                }
            }
            Key::Tab | Key::BackTab => {
                let screens = self.screens();
                let step = if key == Key::Tab {
                    1
                } else {
                    screens.len() - 1
                };
                return self.show(screens[(self.tab() + step) % screens.len()]);
            }
            Key::Char('z') => self.show_zero = !self.show_zero,
            Key::Char(key @ ('n' | 'e' | 'd')) => self.start(key),
            Key::Left | Key::Char('h') => self.focus = Pane::List,
            Key::Right | Key::Char('l') => self.focus = Pane::Detail,
            key => {
                if let (Some(movement), Some(table)) = (self.movement(key), self.focused()) {
                    self.scroll(table, movement);
                }
            }
        }
        Action::None
    }

    /// Turn to `screen`. One that asks more than the others refreshes now.
    fn show(&mut self, screen: Screen) -> Action {
        self.screen = screen;
        match screen {
            Screen::Principals => Action::Refresh,
            _ => Action::None,
        }
    }

    fn open(&mut self, form: Result<Form, Command>) {
        (self.form, self.command) = match form {
            Ok(form) => (Some(form), None),
            Err(refusal) => (None, Some(refusal)),
        };
    }

    /// Apply `key` to the open form.
    fn type_key(&mut self, key: Key) -> Action {
        let Some(form) = &mut self.form else {
            return Action::None;
        };
        match form.key(key) {
            Typed::Open => {}
            Typed::Left => self.form = None,
            Typed::Wrong(wrong) => self.command = Some(Command::Failed(wrong)),
            Typed::Sent(command, request) => {
                self.form = None;
                self.command = Some(command);
                return Action::Command(*request);
            }
        }
        Action::None
    }

    /// Take pasted text into the open form, as if typed on one line.
    pub fn paste(&mut self, text: &str) {
        if self.form.is_some() {
            let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
            for char in line.chars() {
                self.type_key(Key::Char(char));
            }
        }
    }

    /// Apply `mouse` at terminal cell (`column`, `row`). A click picks a tab
    /// or a row; the wheel moves the selection of the table under it. Both
    /// focus the pane they hit.
    pub fn mouse(&mut self, mouse: Mouse, column: u16, row: u16) -> Action {
        // The open form takes every key, so it keeps the screen.
        if self.form.is_some() {
            return Action::None;
        }
        let Some(&(area, target)) = self
            .targets
            .iter()
            .find(|(area, _)| area.contains(Position::new(column, row)))
        else {
            return Action::None;
        };
        match target {
            Target::Tab(screen) => {
                if mouse == Mouse::Click {
                    return self.show(screen);
                }
            }
            Target::Rows { table, offset } => {
                if let Some(pane) = table.pane() {
                    self.focus = pane;
                }
                match mouse {
                    Mouse::Click => {
                        let index = offset + usize::from(row - area.y);
                        if index < self.rows(table) {
                            self.table(table).select(Some(index));
                        }
                    }
                    Mouse::ScrollUp => self.scroll(table, Move::By(-1)),
                    Mouse::ScrollDown => self.scroll(table, Move::By(1)),
                }
            }
        }
        Action::None
    }

    fn movement(&self, key: Key) -> Option<Move> {
        let page = isize::try_from(self.page.max(1)).unwrap_or(isize::MAX);
        Some(match key {
            Key::Up | Key::Char('k') => Move::By(-1),
            Key::Down | Key::Char('j') => Move::By(1),
            Key::PageUp => Move::By(-page),
            Key::PageDown => Move::By(page),
            Key::Home | Key::Char('g') => Move::First,
            Key::End | Key::Char('G') => Move::Last,
            _ => return None,
        })
    }

    /// The table that selection keys move on this screen.
    fn focused(&self) -> Option<Selectable> {
        Some(match (self.screen, self.focus) {
            (Screen::Broker, _) => return None,
            (Screen::Partitions | Screen::Replication, _) => Selectable::Partitions,
            (Screen::Groups, Pane::List) => Selectable::Groups,
            (Screen::Groups, Pane::Detail) => Selectable::Cursors,
            (Screen::Threads, Pane::List) => Selectable::Threads,
            (Screen::Threads, Pane::Detail) => Selectable::Events,
            (Screen::Logs, _) => Selectable::Logs,
            (Screen::Topics, _) => Selectable::Topics,
            (Screen::Principals, _) => Selectable::Principals,
        })
    }

    fn rows(&self, table: Selectable) -> usize {
        match table {
            Selectable::Partitions => self.facts.partition_rows().len(),
            Selectable::Groups => self.facts.group_rows().len(),
            Selectable::Cursors => self.selected_group().map_or(0, |group| group.cursors.len()),
            Selectable::Threads => self.facts.thread_names().len(),
            Selectable::Events => self.event_rows().len(),
            Selectable::Logs => self.facts.logs.len(),
            Selectable::Topics => topics::rows(self.facts.topics.as_ref()).len(),
            Selectable::Principals => self.principals.len(),
        }
    }

    pub(crate) fn table(&mut self, table: Selectable) -> &mut TableState {
        match table {
            Selectable::Partitions => &mut self.partition_table,
            Selectable::Groups => &mut self.group_table,
            Selectable::Cursors => &mut self.cursor_table,
            Selectable::Threads => &mut self.thread_table,
            Selectable::Events => &mut self.event_table,
            Selectable::Logs => &mut self.log_table,
            Selectable::Topics => &mut self.topic_table,
            Selectable::Principals => &mut self.principals.table,
        }
    }

    fn scroll(&mut self, table: Selectable, movement: Move) {
        let last = self.rows(table).saturating_sub(1);
        let state = self.table(table);
        let selected = state.selected().unwrap_or(0);
        state.select(Some(match movement {
            Move::By(step) => selected.saturating_add_signed(step).min(last),
            Move::First => 0,
            Move::Last => last,
        }));
    }
}

#[derive(Clone, Copy, Debug)]
enum Move {
    By(isize),
    First,
    Last,
}
