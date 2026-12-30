//! What clients can look up at start, and how far that may grow.

use super::super::failure;
use crate::{CheckedConfig, StartupError};
use ozzy_proto::directory::{RouteState, TopicPage, TopicRequest};
use ozzy_runtime::frontend::{self, Service};

/// Topic metadata of the configured topics, and the bounds of the
/// dispatcher's catalog, watch registry, and client routes.
pub(in super::super) struct Directory {
    /// Pages of the configured topics, each topic without gaps.
    pub(in super::super) pages: Vec<TopicPage>,
    /// Topics the broker may serve at once (`limits.max_topics`).
    pub(in super::super) max_topics: usize,
    /// Partitions the broker may serve at once (`limits.max_partitions`).
    pub(in super::super) max_partitions: usize,
}

impl Directory {
    pub(super) fn new(checked: &CheckedConfig) -> Result<Self, StartupError> {
        let limits = &checked.deployment.deployment().limits;
        Ok(Self {
            pages: pages(checked)?,
            max_topics: limits.max_topics,
            max_partitions: limits.max_partitions,
        })
    }

    /// Install the topic catalog and the partition watch registry, with
    /// `states` as each partition's first route observation. While
    /// `loading` is pending a topic the catalog lacks may only be late.
    pub(in crate::serving) fn install(
        &self,
        service: &mut Service,
        clients: usize,
        states: Vec<RouteState>,
        loading: frontend::Loading,
    ) -> Result<(), StartupError> {
        let catalog =
            frontend::TopicCatalog::new(self.pages.clone(), self.max_topics, self.max_partitions);
        let catalog = catalog.map_err(failure)?.with_loading(loading);
        service.install_catalog(catalog).map_err(failure)?;
        service
            .install_watches(
                frontend::WatchRegistry::new(
                    frontend::WatchLimits {
                        partitions: self.max_partitions,
                        peers: clients,
                        registrations: clients * 1024,
                        interests_per_registration: 256,
                        pending_per_registration: 256,
                    },
                    states,
                )
                .map_err(failure)?,
            )
            .map_err(failure)
    }
}

/// Every configured topic in pages of at most 256 partitions.
fn pages(checked: &CheckedConfig) -> Result<Vec<TopicPage>, StartupError> {
    let mut pages = Vec::new();
    let source = checked.topic_catalog()?;
    for (name, topic) in &checked.identity.topics {
        let mut first = 0;
        while first < topic.partitions.len() as u32 {
            let page = source
                .page(
                    &TopicRequest {
                        name: name.clone(),
                        first,
                        maximum: 256,
                    },
                    64 * 1024,
                )
                .map_err(failure)?;
            first += page.partitions.len() as u32;
            pages.push(page);
        }
    }
    Ok(pages)
}
