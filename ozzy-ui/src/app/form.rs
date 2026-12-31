//! A form over the screen: labeled lines of text, and the request they make.

use super::{
    Key,
    command::{Question, Running},
};
use crate::{
    topic::{Limits, Retention},
    units,
};
use ozzy_proto::{
    Offset,
    access::{Password, Principal},
    admin::{NewTopic, PrincipalRow, Request, TopicRow},
    group::Start,
};
use std::{borrow::Cow, collections::BTreeSet, fmt::Display, str::FromStr};

/// Only the first two must be filled.
const TOPIC: [&str; 6] = [
    "Name",
    "Partitions",
    "Keep age",
    "Keep bytes",
    "Dedup window",
    "Delay max",
];

/// An empty partition is all of them.
const RESET: [&str; 2] = ["Start at", "Partition"];

/// An empty one is no limit.
const RETENTION: [&str; 2] = ["Keep age", "Keep bytes"];

/// The name must be filled, and a key or a password. Lists take spaces
/// between entries.
const PRINCIPAL: [&str; 9] = [
    "Name",
    "Public keys",
    PASSWORD,
    "Read topics",
    "Write topics",
    "Manage topics",
    "Consumer groups",
    "Observe (y/n)",
    "Gateway (y/n)",
];

/// The field whose text is not shown.
const PASSWORD: &str = "Password";

/// What to type for no password; an empty field changes nothing.
const NO_PASSWORD: &str = "-";

/// What the form asks for.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Purpose {
    Topic,
    /// Where to read records.
    Offset,
    /// Where group `name` of `topic` goes on.
    Reset {
        topic: String,
        name: String,
    },
    /// Other retention limits for this topic.
    Retention(Box<TopicRow>),
    /// More partitions for this topic.
    Partitions(Box<TopicRow>),
    /// A principal in place of this row, or a new one.
    Principal {
        replaces: Option<Box<PrincipalRow>>,
    },
}

/// What is typed so far.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Form {
    purpose: Purpose,
    /// Labels and values, in order.
    fields: Vec<(&'static str, String)>,
    /// The field that takes the next character.
    pub(crate) field: usize,
    /// The fields the operator changed.
    typed: BTreeSet<usize>,
}

/// What a key did to the form.
#[derive(Debug)]
pub(super) enum Typed {
    /// It stays open.
    Open,
    /// It closes, and nothing is sent.
    Left,
    /// It closes, and the operator has to confirm this.
    Asked(Box<Question>),
    /// It closes. Read from this offset on, or the newest records.
    Offset(Option<u64>),
    /// It closes with this command and request.
    Sent(Running, Box<Request>),
    /// It stays open, because an entry is wrong.
    Wrong(String),
}

impl Typed {
    /// Ask with `text` before `request` sets what `label` names.
    fn asked(text: String, label: String, request: Request) -> Self {
        Self::Asked(Box::new(Question {
            text,
            orders: vec![request.into()],
            doing: "setting",
            label,
            other: None,
        }))
    }
}

impl Form {
    fn new<const N: usize>(
        purpose: Purpose,
        labels: [&'static str; N],
        values: [String; N],
    ) -> Self {
        Self {
            purpose,
            fields: labels.into_iter().zip(values).collect(),
            field: 0,
            typed: BTreeSet::new(),
        }
    }

    /// Asks for a new topic.
    pub(crate) fn topic() -> Self {
        Self::new(Purpose::Topic, TOPIC, Default::default())
    }

    /// Asks for the offset to go to.
    pub(crate) fn offset() -> Self {
        Self::new(Purpose::Offset, ["Offset"], Default::default())
    }

    /// Asks where group `name` of `topic` goes on, on `partition` or on all.
    pub(crate) fn reset(topic: String, name: String, partition: Option<u32>) -> Self {
        let partition = partition.map(|number| number.to_string());
        let values = [String::new(), partition.unwrap_or_default()];
        Self::new(Purpose::Reset { topic, name }, RESET, values)
    }

    /// Asks how long `topic` keeps its records from now on.
    pub(crate) fn retention(topic: &TopicRow) -> Self {
        let Retention { age_secs, bytes } = Retention::of(&topic.policy);
        let shown = |limit: u64, show: fn(u64) -> String| match limit {
            0 => String::new(),
            limit => show(limit),
        };
        let values = [
            shown(age_secs, units::show_age),
            shown(bytes, units::show_size),
        ];
        Self::new(
            Purpose::Retention(Box::new(topic.clone())),
            RETENTION,
            values,
        )
    }

    /// Asks how many partitions `topic` has from now on.
    pub(crate) fn partitions(topic: &TopicRow) -> Self {
        let values = [topic.partitions.to_string()];
        let purpose = Purpose::Partitions(Box::new(topic.clone()));
        Self::new(purpose, ["Partitions"], values)
    }

    /// Asks for a principal: a new one, or `row` as it is to be.
    pub(crate) fn principal(row: Option<&PrincipalRow>) -> Self {
        let flag = |set: bool| if set { "y" } else { "n" }.to_owned();
        let values = row.map_or_else(Default::default, |PrincipalRow { principal, .. }| {
            [
                principal.name.clone(),
                joined(&principal.keys, " "),
                String::new(),
                joined(&principal.read, " "),
                joined(&principal.write, " "),
                joined(&principal.manage, " "),
                joined(&principal.groups, " "),
                flag(principal.observe),
                flag(principal.gateway),
            ]
        });
        let replaces = row.map(|row| Box::new(row.clone()));
        Self::new(Purpose::Principal { replaces }, PRINCIPAL, values)
    }

    /// What the form makes, for its border.
    pub(crate) fn title(&self) -> Cow<'static, str> {
        let title = match &self.purpose {
            Purpose::Topic => "New topic (ages as in 7d, bytes as in 50GiB)",
            Purpose::Offset => "Go to (empty: the newest records)",
            Purpose::Reset { topic, name } => {
                let title = "where it goes on (earliest, latest, or an offset; no partition: all)";
                return format!("{topic}/{name}: {title}").into();
            }
            Purpose::Retention(topic) => {
                let title = "how much each partition keeps (7d, 50GiB; empty: no limit)";
                return format!("{}: {title}", topic.name).into();
            }
            Purpose::Partitions(topic) => {
                return format!("{}: how many partitions it has from now on", topic.name).into();
            }
            Purpose::Principal { replaces: None } => "New principal",
            Purpose::Principal {
                replaces: Some(row),
            } => match row.principal.password {
                Some(_) => "Change principal (an empty password stays, - removes it)",
                None => "Change principal (it has no password)",
            },
        };
        title.into()
    }

    /// The labels and what to show of their values.
    pub(crate) fn shown(&self) -> impl Iterator<Item = (&'static str, Cow<'_, str>)> {
        self.fields.iter().map(|(label, value)| {
            let hidden = *label == PASSWORD && value != NO_PASSWORD;
            let value = if hidden {
                Cow::Owned("*".repeat(value.chars().count()))
            } else {
                Cow::Borrowed(value.as_str())
            };
            (*label, value)
        })
    }

    /// Apply `key`: type, move between fields, send, or leave.
    pub(super) fn key(&mut self, key: Key) -> Typed {
        let last = self.fields.len() - 1;
        match key {
            Key::Esc => return Typed::Left,
            Key::Char(char) => {
                self.fields[self.field].1.push(char);
                self.typed.insert(self.field);
            }
            Key::Backspace => {
                if self.fields[self.field].1.pop().is_some() {
                    self.typed.insert(self.field);
                }
            }
            Key::Down | Key::Tab => self.field = (self.field + 1).min(last),
            Key::Up | Key::BackTab => self.field = self.field.saturating_sub(1),
            Key::Enter => {
                return self.send().unwrap_or_else(Typed::Wrong);
            }
            _ => {}
        }
        Typed::Open
    }

    fn value(&self, field: usize) -> &str {
        self.fields[field].1.trim()
    }

    /// The request, with what it does and to what, or what is wrong.
    fn send(&self) -> Result<Typed, String> {
        let name = self.value(0);
        let sent =
            |doing, label, request| Typed::Sent(Running::new(doing, label, 1), Box::new(request));
        match &self.purpose {
            Purpose::Topic => {
                let request = Request::CreateTopic(self.new_topic()?);
                Ok(sent("creating", format!("topic {name}"), request))
            }
            Purpose::Offset => {
                let offset = self.amount(0, number)?;
                Ok(Typed::Offset((!name.is_empty()).then_some(offset)))
            }
            Purpose::Reset { topic, name } => {
                let to = start(self.value(0)).ok_or("earliest, latest, or an offset")?;
                let partition = match self.value(1) {
                    "" => None,
                    text => Some(text.parse().map_err(|_| "Partition: not a number")?),
                };
                let question = Question::reset(topic.clone(), name.clone(), partition, to);
                Ok(Typed::Asked(Box::new(question)))
            }
            Purpose::Retention(topic) => self.retain(topic),
            Purpose::Partitions(topic) => self.grow(topic),
            Purpose::Principal { replaces } => {
                let principal = self.new_principal(replaces.as_deref())?;
                let request = Request::SetPrincipal {
                    principal,
                    replaces: replaces.as_ref().map(|row| row.version),
                };
                Ok(sent("setting", format!("principal {name}"), request))
            }
        }
    }

    /// The change of how much `topic` keeps. The operator confirms one that
    /// loses records.
    fn retain(&self, topic: &TopicRow) -> Result<Typed, String> {
        let new = Retention {
            age_secs: self.amount(0, units::age)?,
            bytes: self.amount(1, units::size)?,
        };
        if self.typed.is_empty() {
            return Err("nothing is changed; Esc leaves".into());
        }
        let changed = |field, limit| self.typed.contains(&field).then_some(limit);
        // The console may not know the last change of the other limit.
        let request = Request::SetRetention {
            topic: topic.id,
            age_secs: changed(0, new.age_secs),
            bytes: changed(1, new.bytes),
        };
        let label = format!("the retention of topic {}", topic.name);
        if !Retention::of(&topic.policy).drops_under(new) {
            let running = Running::new("setting", label, 1);
            return Ok(Typed::Sent(running, Box::new(request)));
        }
        let text = format!(
            "Keep {new} of topic {}? Older records go for good. y applies it",
            topic.name
        );
        Ok(Typed::asked(text, label, request))
    }

    /// More partitions for `topic`, which the operator confirms.
    fn grow(&self, topic: &TopicRow) -> Result<Typed, String> {
        let (name, now) = (&topic.name, topic.partitions);
        let count = u32::try_from(self.amount(0, number)?).ok();
        let partitions = count.filter(|count| *count > now);
        let partitions = partitions.ok_or_else(|| format!("topic {name} has {now} already"))?;
        let text = format!(
            "Give topic {name} {partitions} partitions? Keys go to other ones, and it never has \
             fewer again. y applies it"
        );
        let request = Request::AddPartitions {
            topic: topic.id,
            partitions,
        };
        let label = format!("the partition count of topic {name}");
        Ok(Typed::asked(text, label, request))
    }

    /// What `read` makes of a field; an empty one is zero.
    fn amount(
        &self,
        field: usize,
        read: impl FnOnce(&str) -> Result<u64, String>,
    ) -> Result<u64, String> {
        match self.value(field) {
            "" => Ok(0),
            text => read(text).map_err(|wrong| format!("{}: {wrong}", self.fields[field].0)),
        }
    }

    fn new_topic(&self) -> Result<NewTopic, String> {
        let name = self.value(0);
        if name.is_empty() {
            return Err("a topic needs a name".into());
        }
        let partitions = u32::try_from(self.amount(1, number)?).unwrap_or(0);
        if partitions == 0 {
            return Err("a topic needs at least one partition".into());
        }
        let limits = Limits {
            retention_age_secs: self.amount(2, units::age)?,
            retention_bytes: self.amount(3, units::size)?,
            dedup_window_secs: self.amount(4, units::age)?,
            max_delay_secs: self.amount(5, units::age)?,
        };
        Ok(NewTopic {
            name: name.to_owned(),
            partitions,
            policy: limits.policy(),
        })
    }

    /// The entries of a list, with spaces or commas between them.
    fn list<T: FromStr<Err: Display>>(&self, field: usize) -> Result<Vec<T>, String> {
        let entries = self.value(field).split([' ', ',']);
        entries
            .filter(|entry| !entry.is_empty())
            .map(|entry| {
                let wrong = |error| format!("{} {entry}: {error}", self.fields[field].0);
                entry.parse().map_err(wrong)
            })
            .collect()
    }

    fn flag(&self, field: usize) -> Result<bool, String> {
        match self.value(field) {
            "y" | "yes" => Ok(true),
            "" | "n" | "no" => Ok(false),
            _ => Err(format!("{}: y or n", self.fields[field].0)),
        }
    }

    /// The principal to be, in place of `old`.
    fn new_principal(&self, old: Option<&PrincipalRow>) -> Result<Principal, String> {
        // Spaces can belong to a password.
        let password = match self.fields[2].1.as_str() {
            "" => old.and_then(|row| row.principal.password.clone()),
            NO_PASSWORD => None,
            typed => Some(Box::new(
                Password::of(typed).map_err(|error| error.to_string())?,
            )),
        };
        let principal = Principal {
            name: self.value(0).to_owned(),
            keys: self.list(1)?,
            password,
            read: self.list(3)?,
            write: self.list(4)?,
            manage: self.list(5)?,
            groups: self.list(6)?,
            observe: self.flag(7)?,
            gateway: self.flag(8)?,
        };
        principal.check().map_err(|error| error.to_string())?;
        Ok(principal)
    }
}

/// A start as an operator types it.
fn start(text: &str) -> Option<Start> {
    match text {
        "earliest" => Some(Start::Earliest),
        "latest" => Some(Start::Latest),
        offset => offset.parse().ok().map(|at| Start::Offset(Offset::new(at))),
    }
}

fn number(text: &str) -> Result<u64, String> {
    text.parse().map_err(|_| "not a number".into())
}

/// Patterns of topics or groups, or a dash for none.
pub(crate) fn patterns(patterns: &[impl Display]) -> String {
    match patterns {
        [] => "-".into(),
        patterns => joined(patterns, " "),
    }
}

/// `items` in order, with `separator` between them.
pub(crate) fn joined(items: &[impl Display], separator: &str) -> String {
    let items: Vec<_> = items.iter().map(ToString::to_string).collect();
    items.join(separator)
}
