//! What the log says of the links to the other brokers.

use crate::CheckedConfig;
use ozzy_proto::NodeId;
use ozzy_runtime::{
    frontend::Links,
    profiling::{Level, log},
};
use std::convert::Infallible;

/// The result of `served`. While it runs, log whenever the link to one of the
/// other `brokers` comes up or goes down.
pub(super) async fn reported<T>(
    served: impl Future<Output = T>,
    links: &Links,
    brokers: &[(NodeId, String)],
) -> T {
    tokio::select! {
        biased;
        served = served => served,
        never = report(links, brokers) => match never {},
    }
}

/// A new link that replaces one at once came up again.
async fn report(links: &Links, brokers: &[(NodeId, String)]) -> Infallible {
    let mut before = vec![None; brokers.len()];
    loop {
        let generation = links.generation();
        for ((id, name), before) in brokers.iter().zip(&mut before) {
            let session = links.get(*id).map(|link| link.binding.session);
            if session == *before {
                continue;
            }
            match session {
                Some(_) => log(Level::Info, &format!("the link to {name} is up")),
                None => log(Level::Warn, &format!("the link to {name} is down")),
            }
            *before = session;
        }
        links.changed_after(generation).await;
    }
}

/// The brokers other than this one, with their names.
pub(super) fn others(checked: &CheckedConfig) -> Vec<(NodeId, String)> {
    let brokers = checked.identity.brokers.iter();
    brokers
        .filter(|(name, _)| **name != checked.plan.name)
        .map(|(name, id)| (NodeId::from_bytes(*id.as_bytes()), name.clone()))
        .collect()
}
