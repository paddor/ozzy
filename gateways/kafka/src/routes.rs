//! The SDK routes of the topics the gateway serves, by name. A topic that
//! is deleted, or whose name another topic takes, gives its room in the
//! SDK back, so topics may come and go for as long as the gateway runs.

use crate::api::error;
use crate::writers::Led;
use ozzy::{BrokerLinkError, BrokerLinks, TopicId, nack, replicated::TopicRoutes};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use tokio::time::Instant;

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
    /// The topic the last sweep checked last. A sweep goes on after it, so
    /// one cut short by its caller's deadline still makes progress.
    swept: Cell<Option<TopicId>>,
}

impl Routes {
    /// Routes over `links`, keeping those of at most `cached` topics.
    pub fn new(links: BrokerLinks, cached: usize) -> Self {
        Self {
            links,
            cache: RefCell::new(BTreeMap::new()),
            cached,
            ids: RefCell::new(BTreeMap::new()),
            swept: Cell::new(None),
        }
    }

    /// The routes of topic `name`, from the cache or a broker. The error
    /// is the Kafka code of the topic's answer. The gateways' own topics do
    /// not exist to Kafka clients.
    pub async fn get(&self, name: &str) -> Result<TopicRoutes, i16> {
        if crate::own(name) {
            return Err(error::UNKNOWN_TOPIC_OR_PARTITION);
        }
        self.resolve(name).await
    }

    /// The routes of topic `name`, also of one of the gateways' own.
    async fn resolve(&self, name: &str) -> Result<TopicRoutes, i16> {
        if let Some(routes) = self.cached(name) {
            return Ok(routes);
        }
        let metadata = self.links.topic(name).await;
        let metadata = metadata.map_err(|failure| code(&failure))?;
        let id = metadata.id();
        // Topic IDs are UUIDv7, so a topic that took a name is newer.
        let known = self.ids.borrow().get(name).copied();
        match known {
            // A broker that has not seen the newer topic yet answered.
            Some(known) if id < known => return Err(error::LEADER_NOT_AVAILABLE),
            Some(old) if old != id => self.forget_id(old).await,
            _ => {}
        }
        let routes = match self.links.routes(metadata.clone()).await {
            Err(BrokerLinkError::Partitions { .. }) if self.sweep().await => {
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

    /// The cached routes of `name`, with the partitions its topic has by now.
    fn cached(&self, name: &str) -> Option<TopicRoutes> {
        let mut cache = self.cache.borrow_mut();
        let routes = cache.get_mut(name)?;
        match routes.grown() {
            Ok(None) => {}
            Ok(Some(grown)) => *routes = grown,
            // Topics that are gone still hold the room for them.
            Err(_) => return cache.remove(name).and(None),
        }
        Some(routes.clone())
    }

    /// [`Self::get`], waiting for a broker until `deadline`.
    pub async fn get_by(&self, name: &str, deadline: Instant) -> Result<TopicRoutes, i16> {
        let resolved = tokio::time::timeout_at(deadline, self.get(name));
        resolved.await.map_err(|_| error::LEADER_NOT_AVAILABLE)?
    }

    /// [`Self::get_by`], with the number of partition `index`. The topic may
    /// have got one that is not known here, or another of its name may have
    /// it, so a name whose routes were cached is looked up again.
    pub async fn partition(
        &self,
        name: &str,
        index: i32,
        deadline: Instant,
    ) -> Result<(TopicRoutes, u32), i16> {
        let unknown = error::UNKNOWN_TOPIC_OR_PARTITION;
        let number = u32::try_from(index).map_err(|_| unknown)?;
        let has = |routes: &TopicRoutes| (number as usize) < routes.metadata().partition_count();
        let cached = self.cache.borrow().contains_key(name);
        let mut routes = self.get_by(name, deadline).await?;
        if cached && !has(&routes) {
            self.evict(name);
            routes = self.get_by(name, deadline).await?;
        }
        if !has(&routes) {
            self.evict(name);
            return Err(unknown);
        }
        Ok((routes, number))
    }

    /// The partition of `name`, one of the gateways' own topics, that has what
    /// is said of `key`.
    pub async fn coordinator(&self, name: &str, key: &str, deadline: Instant) -> Result<Led, i16> {
        let resolved = tokio::time::timeout_at(deadline, self.resolve(name));
        let routes = resolved.await.map_err(|_| error::LEADER_NOT_AVAILABLE)??;
        let metadata = routes.metadata();
        Ok(Led {
            topic: metadata.id(),
            number: metadata.coordinator(key).number,
            partitions: metadata.partition_count(),
        })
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

    /// Forget each topic that was deleted or whose name a newer topic
    /// took, to make room for another, from the one after the last
    /// checked. The room is that of the links, so this takes in topics
    /// that only other threads looked up. Whether one was forgotten.
    async fn sweep(&self) -> bool {
        let Ok(mut held) = self.links.routed_topics().await else {
            return false;
        };
        let checked = self.swept.get();
        let next = held.partition_point(|(id, _)| Some(*id) <= checked);
        held.rotate_left(next);
        let mut forgotten = false;
        for (id, name) in held {
            let gone = match self.links.topic(&name).await {
                Ok(metadata) => metadata.id() > id,
                Err(BrokerLinkError::Rejected {
                    code: nack::code::UNKNOWN_TOPIC,
                    ..
                }) => true,
                Err(_) => false,
            };
            self.swept.set(Some(id));
            if gone {
                self.forget(&name, id).await;
                forgotten = true;
            }
        }
        forgotten
    }

    async fn forget_id(&self, id: TopicId) {
        // Closed links hold no routes to give back.
        let _ = self.links.forget_topic(id).await;
    }
}

/// The Kafka code of a failed lookup.
pub fn code(failure: &BrokerLinkError) -> i16 {
    match failure {
        BrokerLinkError::Configuration | BrokerLinkError::Partitions { .. } => {
            error::INVALID_TOPIC_EXCEPTION
        }
        BrokerLinkError::Rejected {
            code: nack::code::UNKNOWN_TOPIC,
            ..
        } => error::UNKNOWN_TOPIC_OR_PARTITION,
        // The gateway itself has no right to it.
        BrokerLinkError::Rejected {
            code: nack::code::UNAUTHORIZED,
            ..
        } => error::TOPIC_AUTHORIZATION_FAILED,
        _ => error::LEADER_NOT_AVAILABLE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ozzy_proto::nack::RetryClass;

    #[test]
    fn a_failed_lookup_tells_a_missing_right_from_a_missing_topic() {
        let rejected = |code| BrokerLinkError::Rejected {
            code,
            retry: RetryClass::Permanent,
            hint: None,
        };
        for (failure, expected) in [
            (
                rejected(nack::code::UNAUTHORIZED),
                error::TOPIC_AUTHORIZATION_FAILED,
            ),
            (
                BrokerLinkError::Configuration,
                error::INVALID_TOPIC_EXCEPTION,
            ),
            (
                rejected(nack::code::UNKNOWN_TOPIC),
                error::UNKNOWN_TOPIC_OR_PARTITION,
            ),
            (rejected(nack::code::CAPACITY), error::LEADER_NOT_AVAILABLE),
        ] {
            assert_eq!(code(&failure), expected, "{failure}");
        }
    }
}
