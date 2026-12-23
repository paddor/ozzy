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

    /// Capture before reading the policy, then wait for a later change.
    pub fn generation(&self) -> u64 {
        self.0.changed.generation()
    }

    /// Completes once the policy was replaced after `generation`.
    pub async fn changed_after(&self, generation: u64) {
        self.0.changed.changed_after(generation).await;
    }
}
