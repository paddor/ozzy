//! The Topics screen's state: the broker's topics, the selection, and the
//! form that creates a topic.

use super::{Action, Command, Key};
use ozzy_proto::admin::{
    NewTopic, Request, TopicOrigin, TopicPolicy, TopicRow, TopicState, Topics,
};
use ratatui::widgets::TableState;

/// What a topic made in the form gets where the form asks nothing: the
/// deduplication identities and index bytes per partition, and the held
/// scheduled records per partition.
const DEDUP_ENTRIES: u64 = 200_000;
const DEDUP_BYTES: u64 = 256 << 20;
const DELAY_ENTRIES: u64 = 100_000;

/// The form's fields in order. Only the first two must be filled.
pub(crate) const FIELDS: [&str; 6] = [
    "Name",
    "Partitions",
    "Retention age (s)",
    "Retention bytes",
    "Dedup window (s)",
    "Delay max (s)",
];

/// The topics as the broker last listed them, and what the screen does
/// with them.
#[derive(Debug)]
pub(crate) struct TopicsPane {
    pub(crate) current: Option<Topics>,
    pub(crate) table: TableState,
    /// Open while a new topic is typed.
    pub(crate) form: Option<Form>,
    /// The topics revision of the last partitions reply.
    revision: u64,
    /// The revision changed after the broker facts were last taken, so
    /// they may be older than the change.
    pub(super) changed: bool,
}

/// A new topic as typed so far.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Form {
    pub(crate) values: [String; FIELDS.len()],
    /// The field that takes the next character.
    pub(crate) field: usize,
}

impl Form {
    /// The topic the form describes, or what is wrong with it.
    fn topic(&self) -> Result<NewTopic, String> {
        let number = |field: usize| {
            let text = self.values[field].trim();
            if text.is_empty() {
                return Ok(0);
            }
            text.parse::<u64>()
                .map_err(|_| format!("{}: not a number", FIELDS[field]))
        };
        let name = self.values[0].trim();
        if name.is_empty() {
            return Err("a topic needs a name".into());
        }
        let partitions = u32::try_from(number(1)?).unwrap_or(0);
        if partitions == 0 {
            return Err("a topic needs at least one partition".into());
        }
        let window = number(4)?.saturating_mul(1000);
        let delay = number(5)?;
        Ok(NewTopic {
            name: name.to_owned(),
            partitions,
            policy: TopicPolicy {
                retention_age_secs: number(2)?,
                retention_bytes: number(3)?,
                dedup_window_millis: window,
                dedup_entries: if window == 0 { 0 } else { DEDUP_ENTRIES },
                dedup_bytes: if window == 0 { 0 } else { DEDUP_BYTES },
                delay_secs: delay,
                delay_entries: if delay == 0 { 0 } else { DELAY_ENTRIES },
            },
        })
    }
}

impl TopicsPane {
    pub(super) fn new() -> Self {
        Self {
            current: None,
            table: TableState::new().with_selected(0),
            form: None,
            revision: 0,
            changed: false,
        }
    }

    /// Note the topics revision of a partitions reply. Returns whether it
    /// changed, so the topics and the broker facts are out of date.
    pub(super) fn revision(&mut self, revision: u64) -> bool {
        let changed = revision != self.revision;
        self.revision = revision;
        self.changed |= changed;
        changed
    }

    /// The topics the screen lists: all but the deleted ones.
    pub(crate) fn rows(&self) -> Vec<&TopicRow> {
        let rows = self.current.iter().flat_map(|topics| &topics.rows);
        rows.filter(|row| row.state != TopicState::Deleted)
            .collect()
    }

    fn selected(&self) -> Option<&TopicRow> {
        let rows = self.rows();
        let selected = self.table.selected().unwrap_or(0);
        rows.get(selected.min(rows.len().saturating_sub(1)))
            .copied()
    }

    /// Open the form for a new topic, or say why this deployment creates
    /// none.
    pub(super) fn open(&mut self) -> Option<Command> {
        match self.current.as_ref().map(|topics| topics.max_topics) {
            None => Some(Command::Failed("no topics from the broker yet".into())),
            Some(0) => {
                let off = "this deployment creates no topics at run time";
                Some(Command::Failed(off.into()))
            }
            Some(_) => {
                self.form = Some(Form::default());
                None
            }
        }
    }

    /// The question before the selected topic is deleted, or why it stays.
    pub(super) fn ask_delete(&self) -> Command {
        let Some(topic) = self.selected() else {
            return Command::Failed("no topic to delete".into());
        };
        if topic.origin == TopicOrigin::Configured {
            return Command::Failed(format!("topic {} is configured and stays", topic.name));
        }
        Command::Asking {
            request: Request::DeleteTopic(topic.id),
            label: format!("topic {}", topic.name),
        }
    }

    /// Apply `key` to the open form: type, move between fields, send, or
    /// leave. Returns the command state to show, when it changes.
    pub(super) fn form_key(&mut self, key: Key) -> (Option<Command>, Action) {
        let Some(form) = &mut self.form else {
            return (None, Action::None);
        };
        let last = FIELDS.len() - 1;
        match key {
            Key::Esc => self.form = None,
            Key::Char(char) => form.values[form.field].push(char),
            Key::Backspace => drop(form.values[form.field].pop()),
            Key::Down | Key::Tab => form.field = (form.field + 1).min(last),
            Key::Up | Key::BackTab => form.field = form.field.saturating_sub(1),
            Key::Enter => match form.topic() {
                Ok(topic) => {
                    let label = format!("topic {}", topic.name);
                    self.form = None;
                    let doing = "creating";
                    let running = Command::Running { doing, label };
                    return (Some(running), Action::Command(Request::CreateTopic(topic)));
                }
                Err(wrong) => return (Some(Command::Failed(wrong)), Action::None),
            },
            _ => {}
        }
        (None, Action::None)
    }
}
