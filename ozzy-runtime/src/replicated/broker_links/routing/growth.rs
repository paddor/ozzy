//! Topics that got more partitions. A watch tells how many its topic has; the
//! client then looks the topic up again.

use super::super::{BrokerLinkError, BrokerLinks, Inner, Shared};
use super::{Arc, AtomicBool, Ordering, State};
use ozzy_proto::nack::RetryClass;
use std::sync::{OnceLock, Weak};
use tokio::sync::mpsc;

/// What came after a topic's state.
#[derive(Debug, Default)]
pub(super) struct Grown {
    /// The state with more partitions, or why this client cannot have it.
    next: OnceLock<Result<Arc<State>, BrokerLinkError>>,
    /// The topic is being looked up again.
    asked: AtomicBool,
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
}

impl Shared {
    /// A broker has the topic of `watched` with this many `partitions`. Have it
    /// looked up again if that is more than this client knows.
    pub(super) fn observe(&self, watched: &Arc<State>, partitions: u32) {
        let Ok(newer) = watched.grown() else {
            return;
        };
        let state = newer.as_ref().unwrap_or(watched);
        if partitions as usize > state.partitions.len()
            && !state.grown.asked.swap(true, Ordering::Relaxed)
        {
            // Without a receiver, the links are closing.
            let _ = self.outgrown.send(state.clone());
        }
    }
}

/// Look up each topic that comes over `outgrown` again, until `links` close.
pub(in crate::replicated::broker_links) async fn follow(
    links: Weak<Inner>,
    mut outgrown: mpsc::UnboundedReceiver<Arc<State>>,
) {
    while let Some(state) = outgrown.recv().await {
        tokio::task::spawn_local(look_up(links.clone(), state));
    }
}

/// Look the topic of `state` up until a broker has it with more partitions.
async fn look_up(links: Weak<Inner>, state: Arc<State>) {
    let known = &state.topic;
    while let Some(links) = links.upgrade().map(BrokerLinks) {
        match links.topic(known.name()).await {
            Ok(topic) if topic.extends(known) => {
                if let Err(error) = links.routes(topic).await {
                    state.outgrown_by(Err(error));
                }
                return;
            }
            // From a broker that does not have the others yet.
            Ok(topic) if topic == **known => {}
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
