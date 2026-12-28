//! What the catalog entries applied so far make of the principals, and the
//! policy that follows from it. Every broker decides each entry alike, from
//! the entries alone. The keys in a broker's own configuration only decide
//! what that broker publishes.

use ozzy_proto::{
    access::{AccessError, KeyTag, Policy, Principal},
    admin::{PrincipalRow, RefusalKind},
};
use ozzy_runtime::frontend::SharedPolicy;
use std::collections::BTreeMap;

/// Principals one deployment may have.
const MAX_PRINCIPALS: usize = 1024;

/// Why a principal could not be listed, set, or removed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum PrincipalError {
    /// The configuration names no keys.
    #[error("the deployment has no keys and trusts its network")]
    Disabled,
    /// The principal itself is malformed, or one of its keys is taken.
    #[error(transparent)]
    Invalid(#[from] AccessError),
    /// It is not in the version the request names.
    #[error("it has changed; look at it again")]
    Changed,
    /// No principal has the name.
    #[error("no such principal")]
    Unknown,
    /// The deployment holds as many as it may.
    #[error("the deployment has {MAX_PRINCIPALS} principals, the most it may have")]
    Full,
    /// Too many requests wait for the catalog.
    #[error("the broker is busy; ask again")]
    Busy,
    /// The broker stopped before it answered.
    #[error("the broker stopped")]
    Stopped,
    /// The catalog did not take or show the change.
    #[error("{0}")]
    Failed(String),
}

impl PrincipalError {
    /// What an admin is told that it is.
    pub(crate) const fn kind(&self) -> RefusalKind {
        match self {
            Self::Disabled | Self::Invalid(_) => RefusalKind::Invalid,
            Self::Changed => RefusalKind::Exists,
            Self::Unknown => RefusalKind::Unknown,
            Self::Full => RefusalKind::Full,
            Self::Busy => RefusalKind::Busy,
            Self::Stopped | Self::Failed(_) => RefusalKind::Failed,
        }
    }
}

/// The principals the applied entries made.
#[derive(Debug)]
pub(super) struct Principals {
    /// Each by name, with the offset of the entry that set it last.
    live: BTreeMap<String, (u64, Principal)>,
    /// The first entry this broker could not read. It may have taken rights
    /// away, so no principal has any since.
    damaged: Option<u64>,
    /// Whether every entry this broker found at its start is applied. Until
    /// then a principal may have rights that a later entry takes away.
    caught_up: bool,
    /// The policy of the configuration alone, and where the current one
    /// goes. Absent when the deployment trusts its network.
    published: Option<(Policy, SharedPolicy)>,
}

impl Principals {
    /// No principals yet. `shared` holds the policy of the configuration.
    pub(super) fn new(shared: Option<SharedPolicy>) -> Self {
        Self {
            live: BTreeMap::new(),
            damaged: None,
            caught_up: false,
            published: shared.map(|shared| (Policy::clone(&shared.current()), shared)),
        }
    }

    /// Whether the deployment has keys, and so principals.
    pub(super) fn enabled(&self) -> Result<(), PrincipalError> {
        let enabled = self.published.is_some();
        enabled.then_some(()).ok_or(PrincipalError::Disabled)
    }

    /// Whether this broker can take a request for principals at all.
    pub(super) fn ready(&self) -> Result<(), PrincipalError> {
        self.enabled()?;
        self.damaged.map_or(Ok(()), |offset| {
            Err(PrincipalError::Failed(format!(
                "catalog entry {offset} is unreadable, so no principal has any rights; \
                 set them all again after a reset"
            )))
        })
    }

    /// Whether `principal` is worth an entry: well formed, and without a
    /// key this broker's configuration gives to somebody else.
    pub(super) fn check(&self, principal: &Principal) -> Result<(), PrincipalError> {
        self.ready()?;
        principal.check()?;
        let configured = self.published.as_ref().map(|(configured, _)| configured);
        let taken = |key| configured.is_some_and(|policy| policy.holds(key));
        if principal.keys.iter().any(taken) {
            return Err(AccessError::KeyTaken.into());
        }
        Ok(())
    }

    /// Every principal, by name.
    pub(super) fn rows(&self) -> Result<Vec<PrincipalRow>, PrincipalError> {
        self.ready()?;
        let rows = self.live.values().cloned();
        Ok(rows
            .map(|(version, principal)| PrincipalRow { version, principal })
            .collect())
    }

    /// Apply the entry at `offset` that sets `principal`. The same principal
    /// again changes nothing.
    pub(super) fn set(
        &mut self,
        offset: u64,
        principal: Principal,
        replaces: Option<u64>,
    ) -> Result<(), PrincipalError> {
        let current = self.live.get(&principal.name);
        if current.is_some_and(|(_, current)| *current == principal) {
            return Ok(());
        }
        if current.map(|(version, _)| *version) != replaces {
            return Err(PrincipalError::Changed);
        }
        let others = self.live.values().map(|(_, other)| other);
        let tags: Vec<KeyTag> = others
            .filter(|other| other.name != principal.name)
            .flat_map(|other| other.keys.iter().map(ozzy_proto::access::PublicKey::tag))
            .collect();
        if principal.keys.iter().any(|key| tags.contains(&key.tag())) {
            return Err(AccessError::KeyTaken.into());
        }
        if current.is_none() && self.live.len() >= MAX_PRINCIPALS {
            return Err(PrincipalError::Full);
        }
        self.live
            .insert(principal.name.clone(), (offset, principal));
        Ok(())
    }

    /// Apply an entry that removes the principal called `name`.
    pub(super) fn remove(&mut self, name: &str, replaces: u64) -> Result<(), PrincipalError> {
        let (version, _) = self.live.get(name).ok_or(PrincipalError::Unknown)?;
        if *version != replaces {
            return Err(PrincipalError::Changed);
        }
        self.live.remove(name);
        Ok(())
    }

    /// Apply an entry that forgets every principal, and what is unreadable
    /// before it.
    pub(super) fn reset(&mut self) {
        self.live.clear();
        self.damaged = None;
    }

    /// This broker cannot read the entry at `offset`. Returns whether that
    /// takes rights away: a deployment without keys has none to lose.
    pub(super) fn damage(&mut self, offset: u64) -> bool {
        self.damaged.get_or_insert(offset);
        self.published.is_some()
    }

    /// Every entry found at the start is applied: principals have their
    /// rights from now on.
    pub(super) fn catch_up(&mut self) {
        self.caught_up = true;
        self.publish();
    }

    /// Let everybody see what the entries applied so far allow. Before
    /// [`Self::catch_up`] that is what the configuration allows.
    pub(super) fn publish(&self) {
        if !self.caught_up {
            return;
        }
        let Some((configured, shared)) = &self.published else {
            return;
        };
        let live = self.live.values().map(|(_, principal)| principal);
        let live = live.filter(|_| self.damaged.is_none());
        let policy = configured.with_principals(live);
        if *shared.current() != policy {
            shared.replace(policy);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ozzy_proto::access::{PublicKey, Subject};

    fn key(byte: u8) -> PublicKey {
        PublicKey::from_bytes([byte; 32]).unwrap()
    }

    fn principal(name: &str, keys: &[u8]) -> Principal {
        Principal {
            name: name.into(),
            keys: keys.iter().copied().map(key).collect(),
            ..Principal::default()
        }
    }

    /// Principals of a deployment whose configuration names key 1, on a
    /// broker that found an empty catalog.
    fn principals() -> (Principals, SharedPolicy) {
        let (mut principals, shared) = starting();
        principals.catch_up();
        (principals, shared)
    }

    fn starting() -> (Principals, SharedPolicy) {
        let configured = Policy::configured([(Subject::Admin("ops".into()), vec![key(1)])]);
        let shared = SharedPolicy::new(configured.unwrap());
        (Principals::new(Some(shared.clone())), shared)
    }

    fn known(shared: &SharedPolicy, byte: u8) -> bool {
        shared.current().holds(&key(byte))
    }

    #[test]
    fn a_change_names_the_version_it_replaces() {
        let (mut principals, _) = principals();
        let (old, new) = (principal("a", &[2]), principal("a", &[3]));
        assert_eq!(principals.remove("a", 0), Err(PrincipalError::Unknown));
        assert_eq!(
            principals.set(5, old.clone(), Some(4)),
            Err(PrincipalError::Changed)
        );
        assert_eq!(principals.set(6, old.clone(), None), Ok(()));
        // The same request again, as after an answer that got lost.
        assert_eq!(principals.set(7, old.clone(), None), Ok(()));
        assert_eq!(principals.set(8, new.clone(), Some(6)), Ok(()));
        // Somebody else looked at version 6 too.
        assert_eq!(
            principals.set(9, old, Some(6)),
            Err(PrincipalError::Changed)
        );
        assert_eq!(principals.remove("a", 6), Err(PrincipalError::Changed));
        let row = PrincipalRow {
            version: 8,
            principal: new,
        };
        assert_eq!(principals.rows(), Ok(vec![row]));
        assert_eq!(principals.remove("a", 8), Ok(()));
        assert_eq!(principals.rows(), Ok(Vec::new()));
    }

    #[test]
    fn a_key_has_one_holder() {
        let (mut principals, shared) = principals();
        let taken = Err(PrincipalError::Invalid(AccessError::KeyTaken));
        principals.set(1, principal("a", &[2, 3]), None).unwrap();
        assert_eq!(principals.set(2, principal("b", &[3]), None), taken);
        // It may keep its own.
        assert_eq!(principals.set(3, principal("a", &[3, 4]), Some(1)), Ok(()));
        assert_eq!(principals.set(4, principal("b", &[2]), None), Ok(()));
        // A configured key is refused before it gets an entry. An entry
        // another broker admitted applies, and the configuration wins.
        assert_eq!(principals.check(&principal("c", &[1])), taken);
        assert_eq!(principals.set(5, principal("c", &[1, 5]), None), Ok(()));
        principals.publish();
        let holder = |byte| {
            let policy = shared.current();
            let subject = policy.subject(key(byte).node_id([0; 8]));
            subject.unwrap().to_string()
        };
        assert_eq!(holder(1), "admin ops");
        assert_eq!(holder(5), "principal c");
    }

    /// A starting broker cannot know which of the principals it applies are
    /// revoked further on.
    #[test]
    fn nobody_has_rights_before_the_catalog_is_applied() {
        let (mut principals, shared) = starting();
        principals.set(1, principal("a", &[2]), None).unwrap();
        principals.set(2, principal("b", &[3]), None).unwrap();
        principals.publish();
        assert!(known(&shared, 1) && !known(&shared, 2) && !known(&shared, 3));
        principals.remove("a", 1).unwrap();
        principals.publish();
        principals.catch_up();
        assert!(!known(&shared, 2) && known(&shared, 3));
    }

    #[test]
    fn an_unreadable_entry_takes_every_principals_rights() {
        let (mut principals, shared) = principals();
        principals.set(1, principal("a", &[2]), None).unwrap();
        assert!(!known(&shared, 2), "nothing is visible before publish");
        principals.publish();
        assert!(known(&shared, 2));
        assert!(principals.damage(7));
        principals.damage(9);
        principals.publish();
        assert!(!known(&shared, 2) && known(&shared, 1));
        let Err(PrincipalError::Failed(reason)) = principals.rows() else {
            panic!("a damaged catalog lists principals");
        };
        assert!(reason.contains("entry 7"), "{reason}");
        // Later entries do not bring them back.
        principals.set(10, principal("b", &[3]), None).unwrap();
        principals.publish();
        assert!(!known(&shared, 3));
    }

    #[test]
    fn a_deployment_without_keys_has_no_principals() {
        let mut principals = Principals::new(None);
        assert_eq!(principals.rows(), Err(PrincipalError::Disabled));
        let checked = principals.check(&principal("a", &[2]));
        assert_eq!(checked, Err(PrincipalError::Disabled));
        assert!(!principals.damage(3));
    }

    #[test]
    fn the_number_of_principals_is_bounded() {
        let (mut principals, _) = principals();
        let numbered = |number: u16| {
            let mut bytes = [9; 32];
            bytes[..2].copy_from_slice(&number.to_be_bytes());
            Principal {
                name: format!("p{number}"),
                keys: vec![PublicKey::from_bytes(bytes).unwrap()],
                ..Principal::default()
            }
        };
        let maximum = u16::try_from(MAX_PRINCIPALS).unwrap();
        for number in 0..maximum {
            principals
                .set(number.into(), numbered(number), None)
                .unwrap();
        }
        assert_eq!(
            principals.set(5000, numbered(maximum), None),
            Err(PrincipalError::Full)
        );
        // A change of one of them needs no room.
        let changed = Principal {
            observe: true,
            ..numbered(7)
        };
        assert_eq!(principals.set(5001, changed, Some(7)), Ok(()));
    }
}
