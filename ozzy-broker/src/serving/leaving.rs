//! A broker that is about to stop asks its shards to hand what they lead to
//! the other brokers, so that clients need not wait for an election.

use std::collections::BTreeMap;
use tokio::sync::watch;

/// What the broker asks of its shards, and what each one answered.
#[derive(Clone, Debug)]
pub(super) struct Leaving {
    asked: watch::Sender<bool>,
    /// Partitions each shard still leads, once it can hand over no more.
    left: watch::Sender<BTreeMap<u32, usize>>,
}

impl Leaving {
    pub(super) fn new() -> Self {
        Self {
            asked: watch::Sender::new(false),
            left: watch::Sender::new(BTreeMap::new()),
        }
    }

    /// Ask, and wait until all of `shards` shards answered. Returns how many
    /// partitions they still lead.
    pub(super) fn ask(
        &self,
        shards: usize,
    ) -> impl Future<Output = usize> + Send + 'static + use<> {
        self.asked.send_replace(true);
        let mut left = self.left.subscribe();
        async move {
            let left = left.wait_for(|left| left.len() == shards).await;
            left.map_or(0, |left| left.values().sum())
        }
    }

    /// Resolves once the broker asked.
    pub(super) fn asked(&self) -> impl Future<Output = ()> + 'static + use<> {
        let mut asked = self.asked.subscribe();
        async move {
            if asked.wait_for(|asked| *asked).await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    /// The answer of `shard`.
    pub(super) fn answer(&self, shard: u32, leads: usize) {
        self.left.send_modify(|left| {
            left.insert(shard, leads);
        });
    }
}
