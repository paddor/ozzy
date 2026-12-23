//! Console state. It changes only through replies, link changes, keys, and
//! mouse events, and reads no clock: rates come from the broker's uptime in
//! each reply.

use crate::facts::Facts;
use ozzy_proto::admin::{Reply, Request};
use ratatui::{layout::Rect, widgets::TableState};

mod form;
mod input;
mod principals;
pub(crate) mod topics;

pub(crate) use form::{Form, joined};
pub(crate) use principals::PrincipalsPane;

/// Console screens in tab order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Screen {
    /// Broker facts, cluster members, a partition summary, and key counters.
    Broker,
    /// One row per local partition: state, records, and operations.
    Partitions,
    /// Journal and follower progress per partition, links, and repairs.
    Replication,
    /// Consumer groups: members and each partition's cursor and lag.
    Groups,
    /// Every event counter, totaled or for one thread.
    Threads,
    /// The broker process's recent diagnostics, newest first.
    Logs,
    /// Every topic, and the creation and deletion of runtime topics.
    Topics,
    /// Who may do what, in a deployment with keys.
    Principals,
}

impl Screen {
    /// Every screen in tab order.
    pub const ALL: [Self; 8] = [
        Self::Broker,
        Self::Partitions,
        Self::Replication,
        Self::Groups,
        Self::Threads,
        Self::Logs,
        Self::Topics,
        Self::Principals,
    ];
    /// A single broker's screens: it replicates nothing.
    const SINGLE: [Self; 7] = [
        Self::Broker,
        Self::Partitions,
        Self::Groups,
        Self::Threads,
        Self::Logs,
        Self::Topics,
        Self::Principals,
    ];

    /// Tab title.
    pub fn title(self) -> &'static str {
        match self {
            Self::Broker => "Broker",
            Self::Partitions => "Partitions",
            Self::Replication => "Replication",
            Self::Groups => "Groups",
            Self::Threads => "Threads",
            Self::Logs => "Logs",
            Self::Topics => "Topics",
            Self::Principals => "Principals",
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
    /// Send a confirmed command; its reply goes to [`App::command_reply`].
    Command(Request),
}

/// The latest command, shown under the screen until the next one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Command {
    /// A deletion that waits for `y`; any other key cancels.
    Asking {
        request: Box<Request>,
        label: String,
    },
    /// Sent, with what it does to what: "deleting", "group orders/billing".
    Running {
        doing: &'static str,
        label: String,
    },
    Done(String),
    Failed(String),
}

/// The broker link as the frontend last saw it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Link {
    /// No broker has finished a handshake yet.
    Connecting,
    /// A broker finished its handshake.
    Up,
    /// The broker went away; screens show its last replies.
    Lost,
}

/// The panes of a two-pane screen: a list and the selected entry's detail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Pane {
    List,
    Detail,
}

/// A table with a selected row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Selectable {
    /// Shared by the Partitions and Replication screens.
    Partitions,
    Groups,
    Cursors,
    Threads,
    Events,
    Logs,
    Topics,
    Principals,
}

impl Selectable {
    /// The pane the table fills, on a two-pane screen.
    fn pane(self) -> Option<Pane> {
        match self {
            Self::Partitions | Self::Logs | Self::Topics | Self::Principals => None,
            Self::Groups | Self::Threads => Some(Pane::List),
            Self::Cursors | Self::Events => Some(Pane::Detail),
        }
    }
}

/// Something the last draw put where the mouse can reach it.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Target {
    /// A screen's tab title.
    Tab(Screen),
    /// A table's rows, starting at its first shown row.
    Rows { table: Selectable, offset: usize },
}

/// Everything one console shows. Frontends feed it replies, link changes,
/// and keys, then call [`App::draw`].
#[derive(Debug)]
pub struct App {
    pub(crate) endpoint: String,
    pub(crate) screen: Screen,
    pub(crate) link: Link,
    pub(crate) facts: Facts,
    /// The latest failure; the next reply clears it.
    pub(crate) error: Option<String>,
    pub(crate) command: Option<Command>,
    /// Shared by the Partitions and Replication screens.
    pub(crate) partition_table: TableState,
    pub(crate) group_table: TableState,
    pub(crate) cursor_table: TableState,
    pub(crate) thread_table: TableState,
    pub(crate) event_table: TableState,
    pub(crate) log_table: TableState,
    pub(crate) topic_table: TableState,
    pub(crate) principals: PrincipalsPane,
    /// Open while a topic or a principal is typed. It takes every key.
    pub(crate) form: Option<Form>,
    pub(crate) focus: Pane,
    pub(crate) show_zero: bool,
    /// Rows a page key moves, from the last drawn table.
    pub(crate) page: usize,
    /// Where the last draw put tabs and table rows.
    pub(crate) targets: Vec<(Rect, Target)>,
}

impl App {
    /// A console of the broker at `endpoint`, before any reply.
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            screen: Screen::Broker,
            link: Link::Connecting,
            facts: Facts::new(),
            error: None,
            command: None,
            partition_table: TableState::new().with_selected(0),
            group_table: TableState::new().with_selected(0),
            cursor_table: TableState::new().with_selected(0),
            thread_table: TableState::new().with_selected(0),
            event_table: TableState::new().with_selected(0),
            log_table: TableState::new().with_selected(0),
            topic_table: TableState::new().with_selected(0),
            principals: PrincipalsPane::new(),
            form: None,
            focus: Pane::List,
            show_zero: false,
            page: 10,
            targets: Vec::new(),
        }
    }

    /// The selected screen.
    pub fn screen(&self) -> Screen {
        self.screen
    }

    /// The screens in tab order. A single broker has no Replication screen.
    pub fn screens(&self) -> &'static [Screen] {
        if self.facts.single() {
            &Screen::SINGLE
        } else {
            &Screen::ALL
        }
    }

    /// The selected screen's tab position.
    pub(crate) fn tab(&self) -> usize {
        self.screens()
            .iter()
            .position(|&screen| screen == self.screen)
            .unwrap_or(0)
    }

    /// What the next refresh asks, in order.
    pub fn requests(&self) -> Vec<Request> {
        let mut requests = self.facts.requests();
        // Only an admin gets them, so others are not told so elsewhere.
        if self.screen == Screen::Principals {
            requests.push(Request::Principals);
        }
        requests
    }

    /// Whether a broker has finished its handshake with this console.
    pub fn link(&mut self, up: bool) {
        self.link = match (up, self.link) {
            (true, _) => Link::Up,
            (false, Link::Connecting) => Link::Connecting,
            (false, _) => {
                self.facts.outdate();
                Link::Lost
            }
        };
    }

    /// Take a broker reply.
    pub fn reply(&mut self, reply: Reply) {
        self.error = None;
        match reply {
            Reply::Broker(broker) => {
                self.facts.take_broker(broker);
                if !self.screens().contains(&self.screen) {
                    self.screen = Screen::Partitions;
                }
            }
            Reply::Counters(counters) => self.facts.take_counters(counters),
            Reply::Partitions(partitions) => self.facts.take_partitions(partitions),
            Reply::Topics(topics) => self.facts.take_topics(topics),
            Reply::Connections(connections) => self.facts.connections = Some(connections),
            Reply::Logs(logs) => self.facts.logs = logs,
            // Only commands are answered with these.
            done @ (Reply::GroupDeleted(_)
            | Reply::TopicCreated(_)
            | Reply::TopicDeleted
            | Reply::PrincipalSet
            | Reply::PrincipalRemoved
            | Reply::PrincipalsReset) => self.command_reply(done),
            Reply::Principals(rows) => self.principals.rows = Some(rows),
            Reply::Error(message) => self.error = Some(message),
        }
    }

    /// A request failed: no reply in time, or one that did not decode.
    pub fn failed(&mut self, message: impl Into<String>) {
        self.error = Some(message.into());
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
            Reply::Error(message) => Command::Failed(message),
            _ => Command::Failed(format!("{label}: unexpected reply")),
        });
        // A topic came or went; the catalog revision will say so as well.
        self.facts.outdate();
    }

    /// The running command failed: not sent, or no reply in time.
    pub fn command_failed(&mut self, message: impl Into<String>) {
        if let Some(Command::Running { label, .. }) = &self.command {
            self.command = Some(Command::Failed(format!("{label}: {}", message.into())));
        }
    }
}
