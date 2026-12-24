//! Whose key is whose, and what each holder may do.

use super::{AccessError, KeyTag, Principal, PublicKey, TopicRight, internal_topic};
use crate::NodeId;
use std::{collections::BTreeMap, fmt, sync::Arc};

/// The holder of a key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Subject {
    /// A broker of the deployment, for its own SDK clients. Brokers trust
    /// each other with everything.
    Broker(String),
    /// An administrator the deployment configuration names.
    Admin(String),
    /// A client with rights of its own.
    Principal(Principal),
}

impl Subject {
    /// Whether it has `right` on `topic`. Topics the brokers keep for
    /// themselves are theirs alone.
    pub fn allows(&self, right: TopicRight, topic: &str) -> bool {
        match self {
            Self::Broker(_) => true,
            Self::Admin(_) => !internal_topic(topic),
            Self::Principal(principal) => principal.allows(right, topic),
        }
    }

    /// Whether it has any right on `topic`, and so may look it up.
    pub fn knows(&self, topic: &str) -> bool {
        [TopicRight::Read, TopicRight::Write, TopicRight::Manage]
            .into_iter()
            .any(|right| self.allows(right, topic))
    }

    /// Whether it may query brokers on their admin endpoints.
    pub const fn observes(&self) -> bool {
        match self {
            Self::Broker(_) | Self::Admin(_) => true,
            Self::Principal(principal) => principal.observe,
        }
    }

    /// Whether it may set and remove principals.
    pub const fn administers(&self) -> bool {
        matches!(self, Self::Admin(_))
    }

    /// Whether it may list the principals: to change them, or to sign them
    /// in.
    pub const fn lists_principals(&self) -> bool {
        match self {
            Self::Broker(_) => false,
            Self::Admin(_) => true,
            Self::Principal(principal) => principal.gateway,
        }
    }
}

/// For logs: what the holder is, and its name.
impl fmt::Display for Subject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Broker(name) => write!(f, "broker {name}"),
            Self::Admin(name) => write!(f, "admin {name}"),
            Self::Principal(principal) => write!(f, "principal {}", principal.name),
        }
    }
}

/// Every known key and its holder. Built anew for each change and then
/// shared, so a reader sees one consistent policy.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Policy {
    holders: BTreeMap<KeyTag, (PublicKey, Arc<Subject>)>,
    /// Whether principals were added.
    complete: bool,
}

impl Policy {
    /// Only the keys of the deployment configuration. Refuses a key listed
    /// twice.
    pub fn configured(
        subjects: impl IntoIterator<Item = (Subject, Vec<PublicKey>)>,
    ) -> Result<Self, AccessError> {
        let mut policy = Self::default();
        for (subject, keys) in subjects {
            let subject = Arc::new(subject);
            for key in keys {
                let holder = (key, subject.clone());
                if policy.holders.insert(key.tag(), holder).is_some() {
                    return Err(AccessError::KeyTaken);
                }
            }
        }
        Ok(policy)
    }

    /// This policy and `principals`. A key that already has a holder stays
    /// with it: configured keys come first.
    #[must_use]
    pub fn with_principals<'a>(&self, principals: impl IntoIterator<Item = &'a Principal>) -> Self {
        let mut policy = self.clone();
        policy.complete = true;
        for principal in principals {
            let subject = Arc::new(Subject::Principal(principal.clone()));
            for &key in &principal.keys {
                let holder = policy.holders.entry(key.tag());
                holder.or_insert_with(|| (key, subject.clone()));
            }
        }
        policy
    }

    /// Whether it says who the principals are. A broker that starts knows only
    /// the keys of its configuration, until it read the others.
    pub const fn complete(&self) -> bool {
        self.complete
    }

    /// Whether somebody holds `key` or a key with the same tag.
    pub fn holds(&self, key: &PublicKey) -> bool {
        self.holders.contains_key(&key.tag())
    }

    /// Who the owner of `node` is, once the transport verified its key.
    pub fn subject(&self, node: NodeId) -> Option<&Arc<Subject>> {
        let (_, subject) = self.holders.get(&KeyTag::of(node))?;
        Some(subject)
    }

    /// Whether a peer that proved it holds `key` may call itself `node`.
    pub fn admits(&self, key: &PublicKey, node: NodeId) -> bool {
        let holder = self.holders.get(&KeyTag::of(node));
        holder.is_some_and(|(known, _)| known == key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(byte: u8) -> PublicKey {
        PublicKey::from_bytes([byte; 32]).unwrap()
    }

    fn principal(name: &str, keys: &[u8]) -> Principal {
        Principal {
            name: name.into(),
            keys: keys.iter().copied().map(key).collect(),
            read: vec!["orders".parse().unwrap()],
            ..Principal::default()
        }
    }

    fn configured() -> Policy {
        Policy::configured([
            (Subject::Broker("one".into()), vec![key(1)]),
            (Subject::Admin("ops".into()), vec![key(2), key(3)]),
        ])
        .unwrap()
    }

    #[test]
    fn only_a_known_key_may_use_its_node_ids() {
        let policy = configured().with_principals([&principal("billing", &[4])]);
        let node = key(4).node_id([7; 8]);
        assert!(policy.admits(&key(4), node));
        // Another known key, and a key nobody enrolled.
        assert!(!policy.admits(&key(2), node));
        assert!(!policy.admits(&key(9), key(9).node_id([7; 8])));
        assert!(policy.subject(key(9).node_id([7; 8])).is_none());
        let subject = policy.subject(node).unwrap();
        assert_eq!(subject.to_string(), "principal billing");
    }

    #[test]
    fn configured_keys_win_over_principals() {
        let twice = [
            (Subject::Broker("one".into()), vec![key(1)]),
            (Subject::Admin("ops".into()), vec![key(1)]),
        ];
        assert_eq!(Policy::configured(twice), Err(AccessError::KeyTaken));
        let policy = configured().with_principals([&principal("sly", &[2, 5])]);
        let holder = |byte| policy.subject(key(byte).node_id([0; 8])).unwrap();
        assert_eq!(holder(2).to_string(), "admin ops");
        assert_eq!(holder(5).to_string(), "principal sly");
    }

    #[test]
    fn brokers_alone_use_their_own_topics() {
        let policy = configured().with_principals([&principal("billing", &[4])]);
        let holder = |byte| policy.subject(key(byte).node_id([0; 8])).unwrap();
        let (broker, admin, client) = (holder(1), holder(2), holder(4));
        for right in [TopicRight::Read, TopicRight::Write, TopicRight::Manage] {
            assert!(broker.allows(right, "__catalog"));
            assert!(!admin.allows(right, "__catalog"));
            assert!(admin.allows(right, "orders"));
        }
        assert!(client.knows("orders") && !client.knows("invoices"));
        assert!(!client.allows(TopicRight::Write, "orders"));
        assert!(admin.administers() && !broker.administers() && !client.administers());
        assert!(admin.observes() && broker.observes() && !client.observes());
    }
}
