//! Topics that got more partitions. A watch tells how many its topic has; the
//! client then looks the topic up again.

use super::super::{BrokerLinkError, BrokerLinks, Inner, Shared};
use super::{Arc, Ordering, State};
use ozzy_proto::nack::RetryClass;
use std::sync::{OnceLock, Weak, atomic::AtomicUsize};
use tokio::sync::mpsc;

/// What came after a topic's state.
#[derive(Debug, Default)]
pub(super) struct Grown {
    /// The state with more partitions, or why this client cannot have it.
    next: OnceLock<Result<Arc<State>, BrokerLinkError>>,
    /// The most partitions a broker told of, which are being looked up.
    told: AtomicUsize,
}

impl State {
    /// The topic has more partitions, with which `next` knows it.
    pub(super) fn outgrown_by(&self, next: Result<Arc<Self>, BrokerLinkError>) {
        if self.grown.next.set(next).is_ok() {
            self.changed.notify_changed();
        }
    }

    /// The newest state of the topic, if this is not it.
    pub(super) fn grown(&self) -> Result<Option<Arc<Self>>, BrokerLinkError> {
        let mut newest = None;
        let mut state = self;
        while let Some(next) = state.grown.next.get() {
            let next = next.as_ref().map_err(BrokerLinkError::duplicate)?;
            state = next;
            newest = Some(next);
        }
        Ok(newest.cloned())
    }

    /// What to look up again when a broker has the topic of `watched` with this
    /// many `partitions`: the state that is behind, unless a broker told of as
    /// many before.
    pub(super) fn behind(watched: &Arc<Self>, partitions: u32) -> Option<(Arc<Self>, usize)> {
        let newer = watched.grown().ok()?;
        let state = newer.as_ref().unwrap_or(watched);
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
    mut outgrown: mpsc::UnboundedReceiver<(Arc<State>, usize)>,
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
        match state.grown() {
            Ok(Some(newer)) => state = newer,
            Ok(None) => {}
            Err(_) => return,
        }
        if state.partitions.len() >= partitions {
            return;
        }
        let known = &state.topic;
        match links.topic(known.name()).await {
            Ok(topic) if topic.extends(known) => {
                let enough = topic.partition_count() >= partitions;
                if let Err(error) = links.routes(topic).await {
                    return state.outgrown_by(Err(error));
                }
                if enough {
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
                return state.outgrown_by(Err(error));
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
