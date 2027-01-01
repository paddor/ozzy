//! One principal: its keys and password, and its rights.

use super::{AccessError, Password, PublicKey};
use std::{collections::BTreeSet, fmt, str::FromStr};

/// Bytes a principal's name or a topic pattern may have.
pub const MAX_NAME_BYTES: usize = 128;
/// Keys one principal may have at once.
pub const MAX_KEYS: usize = 8;
/// Topic patterns one principal may have per right.
pub const MAX_PATTERNS: usize = 64;

/// Whether the brokers keep `topic` for themselves. No configuration and no
/// client creates such a topic, and only brokers may use it.
pub fn internal_topic(topic: &str) -> bool {
    topic.starts_with('_')
}

/// The topic where Kafka gateways keep every user's consumer groups. No
/// wildcard names it: whoever writes it changes any group.
pub const KAFKA_GROUPS_TOPIC: &str = "kafka-groups";

/// The topic where Kafka gateways keep every user's transactions, with what is
/// not committed yet. No wildcard names it either.
pub const KAFKA_TRANSACTIONS_TOPIC: &str = "kafka-transactions";

/// What a client command does to its topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopicRight {
    /// Read records, and use the topic's consumer groups.
    Read,
    /// Append records.
    Write,
    /// Create and delete the topic, set its retention, add partitions, move a
    /// partition's leader, and inspect, reset, and delete its consumer groups.
    Manage,
}

/// An exact topic name, or a prefix followed by `*`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TopicPattern(String);

impl TopicPattern {
    /// Whether the pattern names `topic`. Never true for a topic the brokers
    /// keep for themselves, and for [`KAFKA_GROUPS_TOPIC`] and
    /// [`KAFKA_TRANSACTIONS_TOPIC`] only by their names.
    pub fn matches(&self, topic: &str) -> bool {
        match topic {
            KAFKA_GROUPS_TOPIC | KAFKA_TRANSACTIONS_TOPIC => self.0 == topic,
            _ => !internal_topic(topic) && matches(&self.0, topic),
        }
    }

    /// The pattern as it was written.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for TopicPattern {
    type Err = AccessError;

    fn from_str(text: &str) -> Result<Self, AccessError> {
        let name = text.strip_suffix('*').unwrap_or(text);
        let valid = !text.is_empty()
            && text.len() <= MAX_NAME_BYTES
            && !internal_topic(name)
            && name.bytes().all(in_name);
        valid
            .then(|| Self(text.to_owned()))
            .ok_or(AccessError::Pattern)
    }
}

impl fmt::Display for TopicPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// An exact consumer group name, or a prefix followed by `*`. Kafka clients
/// name their groups, so it takes more characters than a [`TopicPattern`].
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct GroupPattern(String);

impl GroupPattern {
    /// Whether the pattern names `group`.
    pub fn matches(&self, group: &str) -> bool {
        matches(&self.0, group)
    }

    /// The pattern as it was written.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for GroupPattern {
    type Err = AccessError;

    fn from_str(text: &str) -> Result<Self, AccessError> {
        let name = text.strip_suffix('*').unwrap_or(text);
        let separates =
            |char: char| char.is_whitespace() || char.is_control() || "*,".contains(char);
        let valid = !text.is_empty() && text.len() <= MAX_NAME_BYTES && !name.contains(separates);
        valid
            .then(|| Self(text.to_owned()))
            .ok_or(AccessError::GroupPattern)
    }
}

impl fmt::Display for GroupPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether `pattern`, a name or a prefix and `*`, names `name`.
fn matches(pattern: &str, name: &str) -> bool {
    match pattern.strip_suffix('*') {
        Some(prefix) => name.starts_with(prefix),
        None => pattern == name,
    }
}

/// A client or a group of clients that share keys and rights.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Principal {
    /// Its name, for administrators and logs.
    pub name: String,
    /// The keys its clients may hold. Two during a rotation.
    pub keys: Vec<PublicKey>,
    /// What its password is checked against, for users of a gateway.
    pub password: Option<Box<Password>>,
    /// Topics it may read.
    pub read: Vec<TopicPattern>,
    /// Topics it may append to.
    pub write: Vec<TopicPattern>,
    /// Topics it may create, change, and delete, see [`TopicRight::Manage`].
    pub manage: Vec<TopicPattern>,
    /// Consumer groups it may use through a gateway. Clients of the brokers
    /// use the groups of the topics they read.
    pub groups: Vec<GroupPattern>,
    /// Whether it may query brokers on their admin endpoints.
    pub observe: bool,
    /// Whether it signs users in for the brokers: it may list the
    /// principals, with what their passwords are checked against.
    pub gateway: bool,
}

impl Principal {
    /// Check the name, the bounds, that nothing is listed twice, and that
    /// somebody can act as the principal.
    pub fn check(&self) -> Result<(), AccessError> {
        let name = self.name.as_bytes();
        if name.len() > MAX_NAME_BYTES
            || !name.first().is_some_and(u8::is_ascii_alphanumeric)
            || !name.iter().copied().all(in_name)
        {
            return Err(AccessError::Name);
        }
        let patterns = [&self.read, &self.write, &self.manage];
        let bounded = distinct(&self.keys, MAX_KEYS)
            && (patterns.iter()).all(|patterns| distinct(patterns, MAX_PATTERNS))
            && distinct(&self.groups, MAX_PATTERNS);
        if !bounded {
            return Err(AccessError::Bounds);
        }
        match &self.password {
            Some(password) => password.check(),
            None if self.keys.is_empty() => Err(AccessError::Anonymous),
            None => Ok(()),
        }
    }

    /// Whether it has `right` on `topic`.
    pub fn allows(&self, right: TopicRight, topic: &str) -> bool {
        let patterns = match right {
            TopicRight::Read => &self.read,
            TopicRight::Write => &self.write,
            TopicRight::Manage => &self.manage,
        };
        patterns.iter().any(|pattern| pattern.matches(topic))
    }

    /// Whether it has any right on `topic`, and so may learn that it exists.
    pub fn knows(&self, topic: &str) -> bool {
        [TopicRight::Read, TopicRight::Write, TopicRight::Manage]
            .into_iter()
            .any(|right| self.allows(right, topic))
    }

    /// Whether it may use consumer group `group` through a gateway.
    pub fn uses(&self, group: &str) -> bool {
        self.groups.iter().any(|pattern| pattern.matches(group))
    }
}

/// Whether topics and principals may have `byte` in their names.
fn in_name(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"-_.".contains(&byte)
}

fn distinct<T: Ord>(items: &[T], maximum: usize) -> bool {
    items.len() <= maximum && items.iter().collect::<BTreeSet<_>>().len() == items.len()
}

#[cfg(test)]
mod tests {
    use super::super::password::sample;
    use super::*;

    fn pattern(text: &str) -> TopicPattern {
        text.parse().unwrap()
    }

    #[test]
    fn a_pattern_names_one_topic_or_a_prefix() {
        let cases = [
            ("orders", "orders", true),
            ("orders", "orders.eu", false),
            ("orders", "order", false),
            ("orders.*", "orders.eu", true),
            ("orders.*", "orders", false),
            ("orders.*", "ordersXeu", false),
            ("*", "orders", true),
            ("*", "__catalog", false),
            ("*", "kafka-groups", false),
            ("kafka-*", "kafka-groups", false),
            ("kafka-groups", "kafka-groups", true),
            ("kafka-*", "kafka-groups-2", true),
        ];
        for (text, topic, matches) in cases {
            assert_eq!(pattern(text).matches(topic), matches, "{text} {topic}");
        }
        let long = "a".repeat(MAX_NAME_BYTES + 1);
        for text in [
            "",
            "a*b",
            "**",
            "_x",
            "__catalog",
            "_*",
            "a b",
            "a/b",
            "Orders",
            &long,
        ] {
            let parsed = text.parse::<TopicPattern>();
            assert_eq!(parsed, Err(AccessError::Pattern), "{text}");
        }
    }

    #[test]
    fn a_group_pattern_takes_the_names_kafka_clients_use() {
        let cases = [
            ("billing", "billing", true),
            ("billing", "billing-2", false),
            ("Console-*", "Console-12", true),
            ("_internal", "_internal", true),
            ("*", "", true),
        ];
        for (text, group, names) in cases {
            let pattern: GroupPattern = text.parse().unwrap();
            assert_eq!(pattern.matches(group), names, "{text} {group}");
        }
        let long = "a".repeat(MAX_NAME_BYTES + 1);
        for text in ["", "a*b", "**", "a b", "a,b", "a\n", &long] {
            let parsed = text.parse::<GroupPattern>();
            assert_eq!(parsed, Err(AccessError::GroupPattern), "{text}");
        }
        let principal = Principal {
            groups: vec!["billing-*".parse().unwrap()],
            ..Principal::default()
        };
        assert!(principal.uses("billing-1") && !principal.uses("audit"));
    }

    #[test]
    fn each_right_stands_alone() {
        let principal = Principal {
            read: vec![pattern("in.*")],
            write: vec![pattern("out")],
            manage: vec![pattern("tmp.*")],
            ..Principal::default()
        };
        for (topic, granted) in [
            ("in.a", TopicRight::Read),
            ("out", TopicRight::Write),
            ("tmp.a", TopicRight::Manage),
        ] {
            for right in [TopicRight::Read, TopicRight::Write, TopicRight::Manage] {
                let allowed = principal.allows(right, topic);
                assert_eq!(allowed, right == granted, "{right:?} {topic}");
            }
            assert!(principal.knows(topic));
        }
    }

    #[test]
    fn a_principal_has_a_name_and_distinct_bounded_lists() {
        let key = |byte| PublicKey::from_bytes([byte; 32]).unwrap();
        let valid = Principal {
            name: "billing".into(),
            keys: vec![key(1), key(2)],
            read: vec![pattern("a"), pattern("a*")],
            ..Principal::default()
        };
        assert_eq!(valid.check(), Ok(()));
        for name in ["", "Billing", "-x", "a b", &"a".repeat(129)] {
            let named = Principal {
                name: name.into(),
                ..valid.clone()
            };
            assert_eq!(named.check(), Err(AccessError::Name), "{name}");
        }
        let changes: [fn(&mut Principal); 4] = [
            |principal| principal.groups = vec!["g".parse().unwrap(), "g".parse().unwrap()],
            |principal| principal.keys.push(principal.keys[0]),
            |principal| principal.write = vec![pattern("a"), pattern("a")],
            |principal| principal.manage = (0..65).map(|n| pattern(&format!("t{n}"))).collect(),
        ];
        for change in changes {
            let mut principal = valid.clone();
            change(&mut principal);
            assert_eq!(principal.check(), Err(AccessError::Bounds), "{principal:?}");
        }
    }

    #[test]
    fn somebody_can_act_as_every_principal() {
        let mut principal = Principal {
            name: "billing".into(),
            ..Principal::default()
        };
        assert_eq!(principal.check(), Err(AccessError::Anonymous));
        let mut password = sample(1);
        principal.password = Some(Box::new(password.clone()));
        assert_eq!(principal.check(), Ok(()));
        password.iterations = 1;
        principal.password = Some(Box::new(password));
        assert_eq!(principal.check(), Err(AccessError::Password));
    }
}
