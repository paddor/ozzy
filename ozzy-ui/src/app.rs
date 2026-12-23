//! Console state. It changes only through replies, link changes, keys, and
//! mouse events, and reads no clock: rates come from the brokers' uptimes in
//! their replies.

use crate::{
    cluster::{Cluster, Link},
    model::PartitionRow,
    table::List,
};
use ozzy_proto::admin::{PrincipalRow, Reply, Request};
use ratatui::layout::Rect;

mod form;
mod input;
mod principals;
mod topics;

pub(crate) use form::{Form, joined};

/// Console screens in tab order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Screen {
    /// What is wrong, every broker, and the traffic of the last minutes.
    Overview,
    /// Every topic, and the creation and deletion of runtime topics.
    Topics,
    /// One row per partition: its records, storage, and traffic.
    Partitions,
    /// Where each partition's copies are, links, and repairs.
    Replication,
    /// Consumer groups: members and each partition's cursor and lag.
    Groups,
    /// Every connected client.
    Clients,
    /// Who may do what, in a deployment with keys.
    Principals,
    /// The brokers' recent diagnostics, newest first.
    Logs,
    /// Every event counter of one broker, totaled or for one thread.
    Counters,
}

impl Screen {
    /// Every screen in tab order.
    const ALL: [Self; 9] = [
        Self::Overview,
        Self::Topics,
        Self::Partitions,
        Self::Replication,
        Self::Groups,
        Self::Clients,
        Self::Principals,
        Self::Logs,
        Self::Counters,
    ];

    /// Tab title.
    pub fn title(self) -> &'static str {
        match self {
            Self::Overview => "Overview",
            Self::Topics => "Topics",
            Self::Partitions => "Partitions",
            Self::Replication => "Replication",
            Self::Groups => "Groups",
            Self::Clients => "Clients",
            Self::Principals => "Principals",
            Self::Logs => "Logs",
            Self::Counters => "Counters",
        }
    }

    /// The table that keys move in, and the one in its other pane.
    pub(crate) fn tables(self) -> (Selectable, Option<Selectable>) {
        match self {
            Self::Overview => (Selectable::Problems, Some(Selectable::Brokers)),
            Self::Topics => (Selectable::Topics, None),
            Self::Partitions => (Selectable::Partitions, None),
            Self::Replication => (Selectable::Replicas, None),
            Self::Groups => (Selectable::Groups, Some(Selectable::Cursors)),
            Self::Clients => (Selectable::Clients, None),
            Self::Principals => (Selectable::Principals, None),
            Self::Logs => (Selectable::Logs, None),
            Self::Counters => (Selectable::Threads, Some(Selectable::Events)),
        }
    }
}

/// A key press, independent of the terminal or browser library.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Key {
    /// A printable character.
    Char(char),
    /// Arrow up.
    Up,
    /// Arrow down.
    Down,
    /// Arrow left.
    Left,
    /// Arrow right.
    Right,
    /// Page up.
    PageUp,
    /// Page down.
    PageDown,
    /// Home.
    Home,
    /// End.
    End,
    /// Tab.
    Tab,
    /// Shift+Tab.
    BackTab,
    /// Escape.
    Esc,
    /// Enter.
    Enter,
    /// Backspace.
    Backspace,
}

/// A mouse event, independent of the terminal or browser library.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mouse {
    /// The primary button went down.
    Click,
    /// The wheel turned up.
    ScrollUp,
    /// The wheel turned down.
    ScrollDown,
}

/// What the frontend does after a key or mouse event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Nothing beyond drawing again.
    None,
    /// Leave the console.
    Quit,
    /// Refresh now instead of at the next interval.
    Refresh,
    /// Send a confirmed command to a broker, by its position in
    /// [`App::new`]; its reply goes to [`App::command_reply`].
    Command {
        /// Who gets it.
        broker: usize,
        /// The command.
        request: Box<Request>,
    },
}

/// The latest command, shown under the screen until the next one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Command {
    /// It waits for `y`; any other key cancels.
    Asking {
        request: Box<Request>,
        question: String,
        /// What it does to what: "deleting", "group orders/billing".
        doing: &'static str,
        label: String,
    },
    Running {
        doing: &'static str,
        label: String,
    },
    Done(String),
    Failed(String),
}

impl Command {
    /// Ask before `request` deletes what `label` names.
    fn delete(label: String, request: Request) -> Self {
        Self::Asking {
            request: Box::new(request),
            question: format!("Delete {label}? y deletes"),
            doing: "deleting",
            label,
        }
    }
}

/// The panes of a two-pane screen.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Pane {
    First,
    Second,
}

/// A table with a selected line.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Selectable {
    Problems,
    Brokers,
    Topics,
    Partitions,
    Replicas,
    Groups,
    Cursors,
    Clients,
    Principals,
    Logs,
    Threads,
    Events,
}

/// Something the last draw put where the mouse can reach it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Target {
    /// A screen's tab title.
    Tab(Screen),
    /// A column's title.
    Title { table: Selectable, column: usize },
    /// A table's rows, starting at its first shown row.
    Rows { table: Selectable, offset: usize },
}

/// Everything one console shows. Frontends feed it replies, link changes,
/// and keys, then call [`App::draw`].
#[derive(Debug)]
pub struct App {
    pub(crate) cluster: Cluster,
    pub(crate) screen: Screen,
    pub(crate) command: Option<Command>,
    /// `None` before the first list, which only an admin gets.
    pub(crate) principals: Option<Vec<PrincipalRow>>,
    /// Open while a topic or a principal is typed. It takes every key.
    pub(crate) form: Option<Form>,
    /// The state of each table, by [`Selectable`].
    lists: [List; 12],
    pub(crate) focus: Pane,
    /// The filter of the focused table is being typed.
    pub(crate) filtering: bool,
    pub(crate) help: bool,
    pub(crate) show_zero: bool,
    /// Rows a page key moves, from the last drawn table.
    pub(crate) page: usize,
    /// Where the last draw put tabs and tables.
    pub(crate) targets: Vec<(Rect, Target)>,
}

impl App {
    /// A console of the brokers with these names and admin endpoints, before
    /// any reply. A broker's position here names it in the other calls.
    pub fn new(brokers: impl IntoIterator<Item = (String, String)>) -> Self {
        Self {
            cluster: Cluster::new(brokers),
            screen: Screen::Overview,
            command: None,
            principals: None,
            form: None,
            lists: Default::default(),
            focus: Pane::First,
            filtering: false,
            help: false,
            show_zero: false,
            page: 10,
            targets: Vec::new(),
        }
    }

    /// The selected screen.
    pub fn screen(&self) -> Screen {
        self.screen
    }

    /// The screens in tab order: Replication unless the deployment has one
    /// broker, and Principals unless it has no keys.
    pub fn screens(&self) -> Vec<Screen> {
        let shown = |screen: &Screen| match screen {
            Screen::Replication => !self.cluster.single(),
            Screen::Principals => !self.cluster.keyless(),
            _ => true,
        };
        Screen::ALL.into_iter().filter(shown).collect()
    }

    /// The selected screen's tab position.
    pub(crate) fn tab(&self) -> usize {
        let mut screens = self.screens().into_iter();
        let position = screens.position(|screen| screen == self.screen);
        position.unwrap_or(0)
    }

    /// The table that keys move in.
    pub(crate) fn focused(&self) -> Selectable {
        let (first, second) = self.screen.tables();
        match self.focus {
            Pane::First => first,
            Pane::Second => second.unwrap_or(first),
        }
    }

    pub(crate) fn list(&self, table: Selectable) -> &List {
        &self.lists[table as usize]
    }

    pub(crate) fn list_mut(&mut self, table: Selectable) -> &mut List {
        &mut self.lists[table as usize]
    }

    pub(crate) fn partitions(&self) -> Vec<PartitionRow<'_>> {
        self.cluster.partitions()
    }

    /// What the next refresh asks `broker`, in order.
    pub fn requests(&self, broker: usize) -> Vec<Request> {
        let Some(member) = self.cluster.members.get(broker) else {
            return Vec::new();
        };
        let mut requests = member.facts.requests();
        // The Groups screen names the clients of its members.
        if matches!(self.screen, Screen::Clients | Screen::Groups) {
            requests.push(Request::Clients);
        }
        // Only an admin gets them, so others are not told so elsewhere.
        if self.screen == Screen::Principals && broker == self.cluster.commanded() {
            requests.push(Request::Principals);
        }
        requests
    }

    /// Whether `broker` has finished its handshake with this console.
    pub fn link(&mut self, broker: usize, up: bool) {
        let Some(member) = self.cluster.members.get_mut(broker) else {
            return;
        };
        member.link = match (up, member.link) {
            (true, _) => Link::Up,
            (false, Link::Connecting) => Link::Connecting,
            (false, _) => {
                member.facts.outdate();
                Link::Lost
            }
        };
    }

    /// Take a reply of `broker`.
    pub fn reply(&mut self, broker: usize, reply: Reply) {
        let Some(member) = self.cluster.members.get_mut(broker) else {
            return;
        };
        match reply {
            Reply::Principals(rows) => self.principals = Some(rows),
            Reply::Error(message) => member.fail(message),
            reply => {
                if let Some(done) = member.take(reply) {
                    self.command_reply(done);
                }
            }
        }
        if !self.screens().contains(&self.screen) {
            self.screen = Screen::Partitions;
        }
    }

    /// A request to `broker` failed: no reply in time, or one that did not
    /// decode.
    pub fn failed(&mut self, broker: usize, message: impl Into<String>) {
        if let Some(member) = self.cluster.members.get_mut(broker) {
            member.fail(message.into());
        }
    }

    /// Take the reply to the running command.
    pub fn command_reply(&mut self, reply: Reply) {
        let Some(Command::Running { label, .. }) = self.command.take() else {
            return;
        };
        self.command = Some(match reply {
            Reply::GroupDeleted(Some(group)) => Command::Done(format!("deleted {label} ({group})")),
            Reply::GroupDeleted(None) => Command::Done(format!("no {label}")),
            Reply::TopicCreated(id) => Command::Done(format!("created {label} ({id})")),
            Reply::TopicDeleted | Reply::PrincipalRemoved => {
                Command::Done(format!("deleted {label}"))
            }
            Reply::PrincipalSet => Command::Done(format!("set {label}")),
            Reply::PrincipalsReset => Command::Done(format!("removed {label}")),
            Reply::Error(message) => Command::Failed(message),
            _ => Command::Failed(format!("{label}: unexpected reply")),
        });
        // A topic came or went; the catalog revision will say so as well.
        for member in &mut self.cluster.members {
            member.facts.outdate();
        }
    }

    /// The running command failed: not sent, or no reply in time.
    pub fn command_failed(&mut self, message: impl Into<String>) {
        if let Some(Command::Running { label, .. }) = &self.command {
            self.command = Some(Command::Failed(format!("{label}: {}", message.into())));
        }
    }
}
