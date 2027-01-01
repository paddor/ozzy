//! Writer-only broker links on the other SDK owners of a runtime.

use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::mpsc::UnboundedSender;

use super::startup::Held;
use super::{BrokerLinkError, BrokerLinks, BrokerLinksConfig, LinkIds, WriterRuntime, routing};

/// One writer lane per SDK owner after the first. Each lane has its own
/// sockets, link sessions, and APPEND reply registry on its owner thread, so
/// no reply correlation leaves the thread that sent the request. Partition
/// writers take the first owner's links and the lanes in turn.
#[derive(Debug, Default)]
pub(super) struct WriterLanes {
    lanes: Vec<BrokerLinks>,
    next: AtomicUsize,
}

impl WriterLanes {
    /// Connect a lane on each SDK owner after the first when `config` writes.
    /// Lanes read nothing and draw fresh link identities and IDs; injected
    /// deterministic IDs cover only the first owner. They tell `behind` of
    /// topics to look up again.
    pub(super) async fn connect(
        runtime: &WriterRuntime,
        config: &BrokerLinksConfig,
        slots: usize,
        behind: &UnboundedSender<routing::Behind>,
    ) -> Result<Self, BrokerLinkError> {
        let mut lanes = Vec::new();
        if config.append.is_some() {
            for owner in 1..runtime.owners() {
                let lane = BrokerLinksConfig {
                    local: config.fresh_local(),
                    reader: None,
                    ..config.clone()
                };
                let held = Held {
                    behind: behind.clone(),
                    lanes: Self::default(),
                    outgrown: None,
                };
                let links = BrokerLinks::connect_owner(
                    &runtime.pinned(owner),
                    lane,
                    slots,
                    [LinkIds::random(), LinkIds::random()],
                    held,
                )
                .await?;
                lanes.push(links);
            }
        }
        Ok(Self {
            lanes,
            next: AtomicUsize::new(0),
        })
    }

    /// Lane for the next partition writer; `None` selects the first owner.
    pub(super) fn next(&self) -> Option<BrokerLinks> {
        let index = self.next.fetch_add(1, Ordering::Relaxed) % (self.lanes.len() + 1);
        index.checked_sub(1).map(|lane| self.lanes[lane].clone())
    }

    pub(super) fn sockets(&self) -> usize {
        self.lanes.iter().map(BrokerLinks::socket_count).sum()
    }

    /// Forget topic `id` on every lane.
    pub(super) async fn forget(&self, id: ozzy_proto::TopicId) -> Result<(), BrokerLinkError> {
        for lane in &self.lanes {
            lane.forget_routes(id).await?;
        }
        Ok(())
    }

    /// Have every lane close.
    pub(super) fn stop(&self) {
        for lane in &self.lanes {
            lane.0.stop();
        }
    }

    /// Once stopped, wait until every lane is closed; report the first failure.
    pub(super) async fn torn_down(&self) -> Result<(), BrokerLinkError> {
        let mut result = Ok(());
        for lane in &self.lanes {
            let closed = lane.torn_down().await;
            if result.is_ok() {
                result = closed;
            }
        }
        result
    }
}
