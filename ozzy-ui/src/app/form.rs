//! A form over the screen: labeled lines of text, and the request they make.

use super::{Key, command::Running};
use crate::topic::Limits;
use ozzy_proto::{
    access::{Password, Principal},
    admin::{NewTopic, PrincipalRow, Request},
};
use std::{borrow::Cow, fmt::Display, str::FromStr};

/// Only the first two must be filled.
const TOPIC: [&str; 6] = [
    "Name",
    "Partitions",
    "Retention age (s)",
    "Retention bytes",
    "Dedup window (s)",
    "Delay max (s)",
];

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
}

/// What a key did to the form.
#[derive(Debug)]
pub(super) enum Typed {
    /// It stays open.
    Open,
    /// It closes, and nothing is sent.
    Left,
    /// It closes with this command and request.
    Sent(Running, Box<Request>),
    /// It stays open, because an entry is wrong.
    Wrong(String),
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
        }
    }

    /// Asks for a new topic.
    pub(crate) fn topic() -> Self {
        Self::new(Purpose::Topic, TOPIC, Default::default())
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
    pub(crate) fn title(&self) -> &'static str {
        match &self.purpose {
            Purpose::Topic => "New topic",
            Purpose::Principal { replaces: None } => "New principal",
            Purpose::Principal {
                replaces: Some(row),
            } => match row.principal.password {
                Some(_) => "Change principal (an empty password stays, - removes it)",
                None => "Change principal (it has no password)",
            },
        }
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
            Key::Char(char) => self.fields[self.field].1.push(char),
            Key::Backspace => drop(self.fields[self.field].1.pop()),
            Key::Down | Key::Tab => self.field = (self.field + 1).min(last),
            Key::Up | Key::BackTab => self.field = self.field.saturating_sub(1),
            Key::Enter => {
                return match self.request() {
                    Ok((doing, label, request)) => {
                        Typed::Sent(Running::new(doing, label, 1), Box::new(request))
                    }
                    Err(wrong) => Typed::Wrong(wrong),
                };
            }
            _ => {}
        }
        Typed::Open
    }

    fn value(&self, field: usize) -> &str {
        self.fields[field].1.trim()
    }

    /// The request, with what it does and to what, or what is wrong.
    fn request(&self) -> Result<(&'static str, String, Request), String> {
        let name = self.value(0);
        match &self.purpose {
            Purpose::Topic => {
                let request = Request::CreateTopic(self.new_topic()?);
                Ok(("creating", format!("topic {name}"), request))
            }
            Purpose::Principal { replaces } => {
                let principal = self.new_principal(replaces.as_deref())?;
                let request = Request::SetPrincipal {
                    principal,
                    replaces: replaces.as_ref().map(|row| row.version),
                };
                Ok(("setting", format!("principal {name}"), request))
            }
        }
    }

    fn number(&self, field: usize) -> Result<u64, String> {
        match self.value(field) {
            "" => Ok(0),
            text => (text.parse()).map_err(|_| format!("{}: not a number", self.fields[field].0)),
        }
    }

    fn new_topic(&self) -> Result<NewTopic, String> {
        let name = self.value(0);
        if name.is_empty() {
            return Err("a topic needs a name".into());
        }
        let partitions = u32::try_from(self.number(1)?).unwrap_or(0);
        if partitions == 0 {
            return Err("a topic needs at least one partition".into());
        }
        let limits = Limits {
            retention_age_secs: self.number(2)?,
            retention_bytes: self.number(3)?,
            dedup_window_secs: self.number(4)?,
            max_delay_secs: self.number(5)?,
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

/// `items` in order, with `separator` between them.
pub(crate) fn joined(items: &[impl Display], separator: &str) -> String {
    let items: Vec<_> = items.iter().map(ToString::to_string).collect();
    items.join(separator)
}
