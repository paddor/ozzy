//! What the log says of the links to the other brokers.

use crate::CheckedConfig;
use ozzy_proto::NodeId;
use ozzy_runtime::{
    frontend::Links,
    profiling::{Level, log},
};
use std::convert::Infallible;
use tokio::sync::watch;

/// The brokers other than this one.
pub(super) struct Peers {
    /// Their IDs and names.
    brokers: Vec<(NodeId, String)>,
    /// Whether each of them had a link since this broker started.
    met: watch::Sender<bool>,
}

impl Peers {
    /// Those of `checked`, and what tells whether this broker met each.
    pub(super) fn new(checked: &CheckedConfig) -> (Self, watch::Receiver<bool>) {
        let brokers = checked.identity.brokers.iter();
        let brokers: Vec<_> = brokers
            .filter(|(name, _)| **name != checked.plan.name)
            .map(|(name, id)| (NodeId::from_bytes(*id.as_bytes()), name.clone()))
            .collect();
        let (met, observed) = watch::channel(brokers.is_empty());
        (Self { brokers, met }, observed)
    }

    /// The result of `served`. While it runs, log whenever the link to one
    /// of them comes up or goes down.
    pub(super) async fn reported<T>(self, served: impl Future<Output = T>, links: &Links) -> T {
        tokio::select! {
            biased;
            served = served => served,
            never = report(links, &self) => match never {},
        }
    }
}

/// A new link that replaces one at once came up again.
async fn report(links: &Links, peers: &Peers) -> Infallible {
    let mut before = vec![None; peers.brokers.len()];
    let mut met = vec![false; peers.brokers.len()];
    loop {
        let generation = links.generation();
        let states = before.iter_mut().zip(&mut met);
        for ((id, name), (before, met)) in peers.brokers.iter().zip(states) {
            let session = links.get(*id).map(|link| link.binding.session);
            if session == *before {
                continue;
            }
            match session {
                Some(_) => log(Level::Info, &format!("the link to {name} is up")),
                None => log(Level::Warn, &format!("the link to {name} is down")),
            }
            *before = session;
            *met |= session.is_some();
        }
        if met.iter().all(|met| *met) {
            peers
                .met
                .send_if_modified(|all| !std::mem::replace(all, true));
        }
        links.changed_after(generation).await;
    }
}
