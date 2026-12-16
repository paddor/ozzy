//! The SDK routes of the topics the gateway serves, by name. A topic that
//! is deleted, or whose name another topic takes, gives its room in the
//! SDK back, so topics may come and go for as long as the gateway runs.

use crate::api::error;
use ozzy::{BrokerLinkError, BrokerLinks, TopicId, nack, replicated::TopicRoutes};
use std::cell::RefCell;
use std::collections::BTreeMap;

/// Topic routes by name, some of them cached.
#[derive(Debug)]
pub struct Routes {
    links: BrokerLinks,
    /// Routes kept for the next request, of at most `cached` topics.
    cache: RefCell<BTreeMap<String, TopicRoutes>>,
    cached: usize,
    /// The topic each name last resolved to, which the SDK holds routes
    /// of. Every request about a topic resolves its name here first.
    ids: RefCell<BTreeMap<String, TopicId>>,
}

impl Routes {
    /// Routes over `links`, keeping those of at most `cached` topics.
    pub fn new(links: BrokerLinks, cached: usize) -> Self {
        Self {
            links,
            cache: RefCell::new(BTreeMap::new()),
            cached,
            ids: RefCell::new(BTreeMap::new()),
        }
    }

    /// The routes of topic `name`, from the cache or a broker. The error
    /// is the Kafka code of the topic's answer.
    pub async fn get(&self, name: &str) -> Result<TopicRoutes, i16> {
        if let Some(routes) = self.cache.borrow().get(name) {
            return Ok(routes.clone());
        }
        let metadata = self.links.topic(name).await;
        let metadata = metadata.map_err(|failure| code(&failure))?;
        let id = metadata.id();
        let known = self.ids.borrow().get(name).copied();
        if let Some(old) = known.filter(|old| *old != id) {
            self.forget_id(old).await;
        }
        let routes = match self.links.routes(metadata.clone()).await {
            Err(BrokerLinkError::Configuration) if self.sweep().await => {
                self.links.routes(metadata).await
            }
            routed => routed,
        };
        let routes = routes.map_err(|failure| code(&failure))?;
        self.ids.borrow_mut().insert(name.to_owned(), id);
        let mut cache = self.cache.borrow_mut();
        if cache.len() < self.cached {
            cache.insert(name.to_owned(), routes.clone());
        }
        Ok(routes)
    }

    /// Drop the cached routes of `name`, which may be gone, so the next
    /// request looks the name up again.
    pub fn evict(&self, name: &str) {
        self.cache.borrow_mut().remove(name);
    }

    /// Forget topic `id` of `name`, which was deleted.
    pub async fn forget(&self, name: &str, id: TopicId) {
        self.evict(name);
        {
            let mut ids = self.ids.borrow_mut();
            if ids.get(name) == Some(&id) {
                ids.remove(name);
            }
        }
        self.forget_id(id).await;
    }

    /// Forget each topic whose name no longer resolves to it, to make room
    /// for another. Whether one was forgotten.
    async fn sweep(&self) -> bool {
        let known = self.ids.borrow().clone();
        let mut forgotten = false;
        for (name, id) in known {
            match self.links.topic(&name).await {
                Ok(metadata) if metadata.id() != id => {}
                Err(BrokerLinkError::Rejected {
                    code: nack::code::UNKNOWN_TOPIC,
                    ..
                }) => {}
                _ => continue,
            }
            self.forget(&name, id).await;
            forgotten = true;
        }
        forgotten
    }

    async fn forget_id(&self, id: TopicId) {
        // Closed links hold no routes to give back.
        let _ = self.links.forget_topic(id).await;
    }
}

/// The Kafka code of a failed lookup.
fn code(failure: &BrokerLinkError) -> i16 {
    match failure {
        BrokerLinkError::Configuration => error::INVALID_TOPIC_EXCEPTION,
        BrokerLinkError::Rejected {
            code: nack::code::UNKNOWN_TOPIC,
            ..
        } => error::UNKNOWN_TOPIC_OR_PARTITION,
        _ => error::LEADER_NOT_AVAILABLE,
    }
}
