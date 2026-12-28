//! Keys and mouse events: screen and pane changes, commands, and selection.

use super::{
    Action, App, Command, Form, Key, Mouse, Pane, Screen, Selectable, Target,
    command::{Order, Running},
    form::Typed,
    principals,
    records::{Pressed, Records},
    topics,
};
use crate::{
    cluster::Cluster,
    format::plural,
    model::{GroupRow, PartitionRow},
    table::{Line, Move},
};
use ozzy_proto::admin::{PrincipalRow, Request, TopicRow};
use ratatui::layout::Position;

impl App {
    /// Start what `key` does on this screen: `n` makes something new, `e`
    /// changes the selection, `d` deletes it, `m` moves its leader, `M` those
    /// of all. Nothing while a command runs.
    fn start(&mut self, key: char) {
        if matches!(self.command, Some(Command::Running(_))) {
            return;
        }
        match (self.screen, key) {
            (Screen::Groups, 'd') => self.command = Some(self.ask_group()),
            (Screen::Groups, 'e') => {
                let form = self.reset_group();
                self.open(form);
            }
            (Screen::Topics, 'n') => self.open(topics::create(self.cluster.topics())),
            (Screen::Topics, 'e') => self.open(topics::retain(self.selected_topic())),
            (Screen::Topics, 'd') => {
                self.command = Some(topics::ask_delete(self.selected_topic()));
            }
            (Screen::Principals, 'n') => self.open(Ok(Form::principal(None))),
            (Screen::Principals, 'e') => self.open(principals::change(self.selected_principal())),
            (Screen::Principals, 'd') => {
                self.command = Some(principals::ask_remove(self.selected_principal()));
            }
            (Screen::Overview | Screen::Partitions | Screen::Replication, 'm') => {
                self.command = Some(self.ask_move());
            }
            (Screen::Overview | Screen::Partitions | Screen::Replication, 'M') => {
                self.command = Some(self.ask_balance());
            }
            _ => {}
        }
    }

    /// The key of the selected line of `table`.
    pub(crate) fn chosen(&self, table: Selectable) -> Option<String> {
        let lines = self.lines(table);
        let line = self.list(table).chosen(&lines)?;
        Some(line.key.clone())
    }

    fn selected_topic(&self) -> Option<&TopicRow> {
        self.cluster.topic(&self.chosen(Selectable::Topics)?)
    }

    pub(crate) fn selected_principal(&self) -> Option<&PrincipalRow> {
        let name = self.chosen(Selectable::Principals)?;
        let mut rows = self.principals.iter().flatten().flatten();
        rows.find(|row| row.principal.name == name)
    }

    /// The Groups screen's selected group.
    pub(crate) fn selected_group(&self) -> Option<GroupRow<'_>> {
        let key = self.chosen(Selectable::Groups)?;
        let groups = Cluster::groups(&self.partitions());
        groups.into_iter().find(|group| group.id.to_string() == key)
    }

    /// The question before the selected group is deleted.
    fn ask_group(&self) -> Command {
        let group = self.selected_group();
        match group
            .as_ref()
            .ok_or("no group to delete".into())
            .and_then(named)
        {
            Ok((topic, name)) => {
                let label = format!("group {topic}/{name}");
                Command::delete(label, Request::DeleteGroup { topic, name })
            }
            Err(refusal) => Command::Failed(refusal),
        }
    }

    /// The form for where the selected group goes on: on the partition of the
    /// selected cursor when the cursors have the focus.
    fn reset_group(&self) -> Result<Form, Command> {
        let group = self.selected_group();
        let group = group.ok_or_else(|| Command::Failed("no group to reset".into()))?;
        if let members @ 1.. = group.members() {
            let members = plural(members, "member");
            let refusal = format!("group {} has {members}; stop them first", group.label);
            return Err(Command::Failed(refusal));
        }
        let (topic, name) = named(&group).map_err(Command::Failed)?;
        let cursors = self.focused() == Selectable::Cursors;
        let chosen = self.chosen(Selectable::Cursors).filter(|_| cursors);
        let number = chosen.and_then(|partition| partition.rsplit_once('/')?.1.parse().ok());
        Ok(Form::reset(topic, name, number))
    }

    /// Apply `key` and say what the frontend does next.
    pub fn key(&mut self, key: Key) -> Action {
        if matches!(self.command, Some(Command::Asking(_))) {
            return self.answer(key);
        }
        if self.form.is_some() {
            return self.type_key(key);
        }
        if self.filtering {
            self.type_filter(key);
            return Action::None;
        }
        if self.help {
            self.help = false;
            return Action::None;
        }
        if let Some(action) = self.records_key(key) {
            return action;
        }
        match key {
            Key::Char('q') => return Action::Quit,
            // It leaves the narrowed table first, then the console.
            Key::Esc => {
                let table = self.focused();
                let filter = &mut self.list_mut(table).filter;
                if filter.is_empty() {
                    return Action::Quit;
                }
                filter.clear();
            }
            Key::Char('r') => return Action::Refresh,
            Key::Char('?') => self.help = true,
            Key::Char('/') => self.filtering = true,
            Key::Char(digit @ '0'..='9') => {
                // `0` is the tenth.
                let index = (digit as usize + 9 - '0' as usize) % 10;
                if let Some(screen) = self.screens().get(index).copied() {
                    return self.show(screen);
                }
            }
            Key::Tab | Key::BackTab => {
                let screens = self.screens();
                let step = match key {
                    Key::Tab => 1,
                    _ => screens.len() - 1,
                };
                return self.show(screens[(self.tab() + step) % screens.len()]);
            }
            Key::Enter => return self.enter(),
            key => self.table_key(key),
        }
        Action::None
    }

    /// Apply a key that works on the focused table, or on the broker the
    /// screen shows.
    fn table_key(&mut self, key: Key) {
        let table = self.focused();
        match key {
            Key::Char('b') => {
                let brokers = self.cluster.members.len().max(1);
                self.watch((self.cluster.selected() + 1) % brokers);
            }
            Key::Char('z') => self.show_zero = !self.show_zero,
            Key::Char('s') => {
                let columns = self.columns(table).len();
                self.list_mut(table).sort_next(columns);
            }
            Key::Char('S') => {
                if let Some(sort) = &mut self.list_mut(table).sort {
                    sort.reversed = !sort.reversed;
                }
            }
            Key::Char(key @ ('n' | 'e' | 'd' | 'm' | 'M')) => self.start(key),
            Key::Left | Key::Char('h') => self.focus = Pane::First,
            Key::Right | Key::Char('l') => self.focus = Pane::Second,
            key => {
                if let Some(movement) = self.movement(key) {
                    self.scroll(table, movement);
                }
            }
        }
    }

    /// Open the records of `partition`, from offset `from` on or the newest.
    fn open_records(&mut self, partition: &str, from: Option<u64>) -> Action {
        self.records = Records::new(partition, self.screen);
        let records = self.records.as_mut();
        let read = records.map_or(Action::None, |records| records.go_to(from));
        self.list_mut(Selectable::Records).filter.clear();
        self.show(Screen::Records);
        read
    }

    /// Apply a key that means something else on the Records screen.
    fn records_key(&mut self, key: Key) -> Option<Action> {
        let filtered = !self.list(Selectable::Records).filter.is_empty();
        let records = self.records.as_mut();
        let records = records.filter(|_| self.screen == Screen::Records)?;
        match records.key(key) {
            Pressed::Read(action) => return Some(action),
            // Esc shows all lines again first.
            Pressed::Other => return None,
            Pressed::Closed(_) if filtered => return None,
            Pressed::Closed(back) => {
                self.records = None;
                self.show(back);
            }
            Pressed::Offset => {
                self.command
                    .take_if(|command| !matches!(command, Command::Running(_)));
                self.form = Some(Form::offset());
            }
            Pressed::Shown => {}
        }
        Some(Action::None)
    }

    /// Send the command in question after `y`, turn to the other one after
    /// `m`, or drop it.
    fn answer(&mut self, key: Key) -> Action {
        let Some(Command::Asking(question)) = self.command.take() else {
            return Action::None;
        };
        match key {
            Key::Char('y') => {
                let orders = question.orders;
                let running = Running::new(question.doing, question.label, orders.len());
                self.send(running, orders)
            }
            Key::Char('m') if question.other.is_some() => {
                self.command = Some(Command::Asking(question.turn()));
                Action::None
            }
            _ => Action::None,
        }
    }

    fn send(&mut self, running: Running, orders: Vec<Order>) -> Action {
        self.command = Some(Command::Running(running));
        let any = self.cluster.commanded();
        let orders = orders.into_iter();
        Action::Command(
            orders
                .map(|order| (order.broker.unwrap_or(any), order.request))
                .collect(),
        )
    }

    /// Go from the selected line to the screen that shows more of it.
    fn enter(&mut self) -> Action {
        match self.focused() {
            Selectable::Problems => {
                let selected = self.chosen(Selectable::Problems);
                let mut problems = crate::health::problems(&self.cluster).into_iter();
                let problem = problems.find(|problem| Some(problem.key()) == selected);
                if let Some(problem) = problem {
                    return self.show(problem.screen);
                }
            }
            Selectable::Brokers => return self.show(Screen::Counters),
            Selectable::Topics => {
                if let Some(topic) = self.chosen(Selectable::Topics) {
                    self.list_mut(Selectable::Partitions).filter = format!("{topic}/");
                    return self.show(Screen::Partitions);
                }
            }
            Selectable::Partitions => {
                let chosen = self.chosen(Selectable::Partitions);
                let rows = self.partitions();
                let row = rows
                    .iter()
                    .find(|row| Some(row.group.to_string()) == chosen);
                if let Some(partition) = row.map(PartitionRow::label) {
                    return self.open_records(&partition, None);
                }
            }
            // The record the group has to do next.
            Selectable::Cursors => {
                let chosen = self.chosen(Selectable::Cursors);
                let group = self.selected_group();
                let mut cursors = group.iter().flat_map(|group| &group.cursors);
                let cursor = cursors.find(|cursor| Some(&cursor.partition) == chosen.as_ref());
                let cursor = cursor.map(|row| (row.partition.clone(), row.cursor.offset));
                if let Some((partition, offset)) = cursor {
                    return self.open_records(&partition, offset);
                }
            }
            Selectable::Groups | Selectable::Threads => self.focus = Pane::Second,
            _ => {}
        }
        Action::None
    }

    /// Turn to `screen`. One that asks more than the others refreshes now.
    fn show(&mut self, screen: Screen) -> Action {
        if screen != self.screen {
            self.focus = Pane::First;
            // It may not hide what is wrong with a broker for good.
            self.command
                .take_if(|it| matches!(it, Command::Done(_) | Command::Failed(_)));
        }
        self.screen = screen;
        match screen {
            Screen::Clients | Screen::Groups | Screen::Principals => Action::Refresh,
            _ => Action::None,
        }
    }

    /// Show the facts and counters of broker `index`.
    fn watch(&mut self, index: usize) {
        self.cluster.select(index);
        let lines = self.lines(Selectable::Brokers);
        let key = index.to_string();
        if let Some(position) = lines.iter().position(|line| line.key == key) {
            self.list_mut(Selectable::Brokers).select(&lines, position);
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
            Typed::Asked(question) => {
                self.form = None;
                self.command = Some(Command::Asking(*question));
            }
            Typed::Offset(offset) => {
                self.form = None;
                let records = self.records.as_mut();
                return records.map_or(Action::None, |records| records.go_to(offset));
            }
            Typed::Sent(running, request) => {
                self.form = None;
                self.await_line(&request);
                return self.send(running, vec![(*request).into()]);
            }
        }
        Action::None
    }

    /// Select what `request` makes, once the table lists it.
    fn await_line(&mut self, request: &Request) {
        let (table, name) = match request {
            Request::CreateTopic(topic) => (Selectable::Topics, &topic.name),
            Request::SetPrincipal { principal, .. } => (Selectable::Principals, &principal.name),
            _ => return,
        };
        self.list_mut(table).await_key(name.clone());
    }

    /// Apply `key` to the filter of the focused table.
    fn type_filter(&mut self, key: Key) {
        let table = self.focused();
        let filter = &mut self.list_mut(table).filter;
        match key {
            Key::Char(char) => filter.push(char),
            Key::Backspace => drop(filter.pop()),
            Key::Esc => {
                filter.clear();
                self.filtering = false;
            }
            Key::Enter => self.filtering = false,
            key => {
                if let Some(movement) = self.movement(key) {
                    self.scroll(table, movement);
                }
            }
        }
    }

    /// Take pasted text into the open form or filter, as if typed on one
    /// line.
    pub fn paste(&mut self, text: &str) {
        if self.form.is_some() || self.filtering {
            let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
            for char in line.chars() {
                self.key(Key::Char(char));
            }
        }
    }

    /// Apply `mouse` at terminal cell (`column`, `row`). A click picks a tab
    /// or a row, or sorts by a title; the wheel moves the selection of the
    /// table under it. Both focus the pane they hit.
    pub fn mouse(&mut self, mouse: Mouse, column: u16, row: u16) -> Action {
        // The open form takes every key, so it keeps the screen.
        if self.form.is_some() || self.help {
            return Action::None;
        }
        let at = Position::new(column, row);
        let mut targets = self.targets.iter();
        let Some(&(area, target)) = targets.find(|(area, _)| area.contains(at)) else {
            return Action::None;
        };
        match (target, mouse) {
            (Target::Tab(screen), Mouse::Click) => return self.show(screen),
            (Target::Title { table, column }, Mouse::Click) => {
                self.focus_on(table);
                self.list_mut(table).sort_by(column);
            }
            (Target::Rows { table, offset }, mouse) => {
                self.focus_on(table);
                match mouse {
                    Mouse::Click => {
                        let index = offset + usize::from(row - area.y);
                        let lines = self.lines(table);
                        self.list_mut(table).select(&lines, index);
                        self.moved(table);
                    }
                    Mouse::ScrollUp => self.scroll(table, Move::By(-1)),
                    Mouse::ScrollDown => self.scroll(table, Move::By(1)),
                }
            }
            (Target::Tab(_) | Target::Title { .. }, _) => {}
        }
        Action::None
    }

    fn focus_on(&mut self, table: Selectable) {
        let (_, second) = self.screen.tables();
        self.focus = if second == Some(table) {
            Pane::Second
        } else {
            Pane::First
        };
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

    pub(super) fn scroll(&mut self, table: Selectable, movement: Move) {
        let lines = self.lines(table);
        self.list_mut(table).scroll(&lines, movement);
        self.moved(table);
    }

    /// The selection of `table` moved. The selected broker is the one other
    /// screens show.
    fn moved(&mut self, table: Selectable) {
        if table == Selectable::Brokers
            && let Some(index) = self.chosen(table).and_then(|key| key.parse().ok())
        {
            self.cluster.select(index);
        }
    }

    /// The lines of `table` as filtered and sorted.
    pub(crate) fn lines(&self, table: Selectable) -> Vec<Line> {
        self.list(table).arrange(self.content(table))
    }
}

/// The topic and name of `group`, when its plan names it.
fn named(group: &GroupRow<'_>) -> Result<(String, String), String> {
    let (topic, status) = (group.topic, group.status);
    let named = topic
        .zip(status)
        .map(|(topic, status)| (topic.to_owned(), status.name.clone()));
    named.ok_or_else(|| format!("group {} has no plan here, so no name", group.label))
}
