//! Topics that got more partitions. A watch tells how many its topic has; the
//! client then looks the topic up again. Writer lanes have watches of their own
//! and leave the lookup to the links that hold them.

use super::super::{BrokerLinkError, BrokerLinks, Inner, Shared};
use super::{Arc, Ordering, State};
use ozzy_proto::nack::RetryClass;
use std::sync::{OnceLock, Weak, atomic::AtomicUsize};
use tokio::sync::mpsc;

/// What came after a topic's state.
#[derive(Debug, Default)]
pub(super) struct Grown {
    /// The state with more partitions.
    next: OnceLock<Arc<State>>,
    /// Why this client could not have one at first: there may be room since. Or
    /// that the topic is gone.
    refused: OnceLock<BrokerLinkError>,
    /// The most partitions a broker told of, which are being looked up.
    told: AtomicUsize,
}

/// To look a topic up again: its state, and how many partitions a broker told
/// of.
pub(in crate::replicated::broker_links) type Behind = (Arc<State>, usize);

impl State {
    /// The topic has more partitions, with which `next` knows it, or which this
    /// client cannot have, or it is gone.
    pub(super) fn outgrown_by(&self, next: Result<Arc<Self>, BrokerLinkError>) {
        let told = match next {
            Ok(next) => self.grown.next.set(next).is_ok(),
            Err(refused) => self.grown.refused.set(refused).is_ok(),
        };
        if told {
            self.changed.notify_changed();
        }
    }

    /// The newest state of the topic, if this is not it.
    fn newest(&self) -> Option<&Arc<Self>> {
        let mut newest = self.grown.next.get()?;
        while let Some(next) = newest.grown.next.get() {
            newest = next;
        }
        Some(newest)
    }

    /// The newest state of the topic, if this is not it. If it is, but the topic
    /// has more partitions, why this client cannot have those. An error if it is
    /// gone, too.
    pub(super) fn grown(&self) -> Result<Option<Arc<Self>>, BrokerLinkError> {
        match (self.newest(), self.grown.refused.get()) {
            (None, Some(refused)) => Err(refused.duplicate()),
            (newest, _) => Ok(newest.cloned()),
        }
    }

    /// What to look up again when a broker has the topic of `watched` with this
    /// many `partitions`: the state that is behind, unless a broker told of as
    /// many before.
    pub(super) fn behind(watched: &Arc<Self>, partitions: u32) -> Option<Behind> {
        let state = watched.newest().unwrap_or(watched);
        let partitions = partitions as usize;
        let more = partitions > state.partitions.len()
            && state.grown.told.fetch_max(partitions, Ordering::Relaxed) < partitions;
        more.then(|| (state.clone(), partitions))
    }
}

impl Shared {
    /// A broker has the topic of `watched` with this many `partitions`. Have it
    /// looked up again if this client is behind.
    pub(super) fn observe(&self, watched: &Arc<State>, partitions: u32) {
        if let Some(behind) = State::behind(watched, partitions) {
            // Without a receiver, the links are closing.
            let _ = self.outgrown.send(behind);
        }
    }
}

/// Look up each topic that comes over `outgrown` again, until `links` close.
pub(in crate::replicated::broker_links) async fn follow(
    links: Weak<Inner>,
    mut outgrown: mpsc::UnboundedReceiver<Behind>,
) {
    while let Some((state, partitions)) = outgrown.recv().await {
        tokio::task::spawn_local(look_up(links.clone(), state, partitions));
    }
}

/// Look the topic of `state` up until this client knows it with as many
/// `partitions`. It may get more in several steps, and a broker may be behind
/// the one that told of the last.
async fn look_up(links: Weak<Inner>, mut state: Arc<State>, partitions: usize) {
    while let Some(links) = links.upgrade().map(BrokerLinks) {
        if let Some(newer) = state.newest().cloned() {
            state = newer;
        }
        if state.partitions.len() >= partitions {
            return;
        }
        let known = &state.topic;
        match links.topic_with(known.name(), partitions).await {
            Ok(topic) if topic.extends(known) => {
                let enough = topic.partition_count() >= partitions;
                // Routes that cannot take them say so.
                if links.routes(topic).await.is_err() || enough {
                    return;
                }
            }
            // From a broker that does not have the others yet, or after another
            // lookup found more.
            Ok(topic) if topic == **known || known.extends(&topic) => {}
            // Deleted, and perhaps created again.
            Ok(_)
            | Err(BrokerLinkError::Rejected {
                retry: RetryClass::Permanent,
                ..
            }) => return,
            Err(error @ BrokerLinkError::Partitions { .. }) => {
                // A lane's state is not the one that callers have.
                if let Ok(routes) = links.routes((**known).clone()).await {
                    routes.state.outgrown_by(Err(error));
                }
                return;
            }
            Err(_) if links.0.shared.stop.is_closed() => return,
            Err(_) => {}
        }
        let clock = links.clock();
        let again = clock.now().saturating_add(links.retry_interval());
        drop(links);
        clock.until(again).await;
    }
}
