//! Whether a broker still brings back topics it recorded.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// The shards of one broker that still bring back topic partitions they
/// recorded before the last stop. Each shard counts down once, after the
/// dispatcher serves every such partition again. While any shard is left
/// the dispatcher knows that a topic it does not hold may only be late:
/// it answers "unknown topic" as an answer to ask for again.
#[derive(Debug, Clone, Default)]
pub struct Loading(Arc<AtomicUsize>);

impl Loading {
    /// `shards` shards have yet to finish.
    pub fn new(shards: usize) -> Self {
        Self(Arc::new(AtomicUsize::new(shards)))
    }

    /// One shard has every recorded topic partition back.
    pub fn finish_one(&self) {
        let mut left = self.0.load(Ordering::Acquire);
        while left > 0 {
            let less = left - 1;
            match self
                .0
                .compare_exchange_weak(left, less, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => break,
                Err(now) => left = now,
            }
        }
    }

    /// Whether any shard is left.
    pub fn pending(&self) -> bool {
        self.0.load(Ordering::Acquire) > 0
    }
}
