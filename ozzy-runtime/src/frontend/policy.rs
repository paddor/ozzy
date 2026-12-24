//! The policy of one broker as all its owners read it.

use crate::signal::StateSignal;
use arc_swap::ArcSwap;
use ozzy_proto::access::Policy;
use std::sync::Arc;

/// One immutable policy, replaced as a whole. The catalog owner writes it.
/// Whoever admits or serves a peer reads it.
#[derive(Clone, Debug)]
pub struct SharedPolicy(Arc<Shared>);

#[derive(Debug)]
struct Shared {
    current: ArcSwap<Policy>,
    changed: StateSignal,
}

impl SharedPolicy {
    /// Start with `policy`.
    pub fn new(policy: Policy) -> Self {
        Self(Arc::new(Shared {
            current: ArcSwap::from_pointee(policy),
            changed: StateSignal::default(),
        }))
    }

    /// The newest policy.
    pub fn current(&self) -> Arc<Policy> {
        self.0.current.load_full()
    }

    /// Replace the policy and wake whoever waits for a change.
    pub fn replace(&self, policy: Policy) {
        self.0.current.store(Arc::new(policy));
        self.0.changed.notify_changed();
    }

    /// The policy as one owner applies it, starting with the newest.
    pub fn view(&self) -> PolicyView {
        let generation = self.0.changed.generation();
        PolicyView {
            applied: self.current(),
            generation,
            shared: self.clone(),
        }
    }
}

/// The policy one owner applied last. It changes only when its owner says
/// so, so the owner can act on what a change took away.
#[derive(Debug)]
pub struct PolicyView {
    shared: SharedPolicy,
    /// Read before `applied`, so a change in between shows.
    generation: u64,
    applied: Arc<Policy>,
}

impl PolicyView {
    /// The policy applied last.
    pub fn applied(&self) -> &Policy {
        &self.applied
    }

    /// Whether the policy was replaced since [`Self::apply`].
    pub fn stale(&self) -> bool {
        self.generation != self.shared.0.changed.generation()
    }

    /// Take the newest policy over.
    pub fn apply(&mut self) {
        *self = self.shared.view();
    }

    /// Completes once this view is stale.
    pub fn outdated(&self) -> impl Future<Output = ()> + use<> {
        let (shared, generation) = (self.shared.clone(), self.generation);
        async move { shared.0.changed.changed_after(generation).await }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;
    use ozzy_proto::access::{PublicKey, Subject};

    #[test]
    fn a_view_changes_when_its_owner_applies_the_policy() {
        let key = PublicKey::from_bytes([1; 32]).unwrap();
        let shared = SharedPolicy::new(Policy::default());
        let mut view = shared.view();
        assert!(!view.stale() && view.outdated().now_or_never().is_none());
        let admin = (Subject::Admin("ops".into()), vec![key]);
        shared.replace(Policy::configured([admin]).unwrap());
        assert!(view.stale() && view.outdated().now_or_never().is_some());
        assert!(!view.applied().holds(&key));
        view.apply();
        assert!(!view.stale() && view.applied().holds(&key));
    }
}
