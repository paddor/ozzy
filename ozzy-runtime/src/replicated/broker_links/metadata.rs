//! Complete, independently validated catalogs from bounded broker attempts.

use futures::{StreamExt, stream::FuturesUnordered};
use ozzy_proto::{directory, nack};

use super::{BrokerLinkError, BrokerLinks, Duration, NodeId, TopicMetadata, driver};

/// The pages of one lookup so far, all of the same topic with the same count.
#[derive(Default)]
struct Pages(Vec<directory::TopicPage>);

impl Pages {
    /// The first partition to ask for next.
    fn next(&self) -> u32 {
        self.0
            .last()
            .map_or(0, |page| page.first + page.partitions.len() as u32)
    }

    /// Whether `page`, which starts at [`Self::next`], is the last one. The
    /// topic may have got more partitions since the page before, or another
    /// one took its name: the lookup starts over then.
    fn complete(&mut self, page: directory::TopicPage) -> bool {
        let same = |known: &directory::TopicPage| (known.id, known.total) == (page.id, page.total);
        if !self.0.first().is_none_or(same) {
            self.0.clear();
            return false;
        }
        let total = page.total;
        self.0.push(page);
        self.next() == total
    }
}

impl BrokerLinks {
    /// Fetch complete numeric partition metadata from any reachable broker.
    /// Attempts share the request deadline and existing control reservations.
    /// A broker that does not hold the topic is passed over while another
    /// connected broker may; one that still brings its topics back is
    /// asked again.
    pub async fn topic(&self, name: &str) -> Result<TopicMetadata, BrokerLinkError> {
        self.topic_with(name, 0).await
    }

    /// [`Self::topic`] by a client that has heard of this many `partitions`. A
    /// broker that has just started may not have heard of them all yet, or has no
    /// room for them: the others get to answer then, also those not connected
    /// yet, and the most count.
    pub(in crate::replicated) async fn topic_with(
        &self,
        name: &str,
        partitions: usize,
    ) -> Result<TopicMetadata, BrokerLinkError> {
        if name.is_empty() || name.len() > 128 {
            return Err(BrokerLinkError::Configuration);
        }
        let deadline = self.request_deadline();
        let mut waiting: Vec<NodeId> = self.0.peers.keys().copied().collect();
        let mut attempts = waiting
            .iter()
            .map(|&broker| async move { (broker, self.topic_from(broker, name, deadline).await) })
            .collect::<FuturesUnordered<_>>();
        let mut failure = BrokerLinkError::Timeout;
        let mut fewer: Option<TopicMetadata> = None;
        while let Some((broker, result)) = attempts.next().await {
            waiting.retain(|other| *other != broker);
            match result {
                Ok(metadata) if metadata.partition_count() >= partitions => return Ok(metadata),
                Ok(metadata) => {
                    let most = fewer.as_ref().map_or(0, TopicMetadata::partition_count);
                    if metadata.partition_count() > most {
                        fewer = Some(metadata);
                    }
                }
                // What a broker answered tells more than a silent one.
                Err(error @ BrokerLinkError::Rejected { .. }) => failure = error,
                Err(error @ (BrokerLinkError::Timeout | BrokerLinkError::Session)) => {
                    if !matches!(failure, BrokerLinkError::Rejected { .. }) {
                        failure = error;
                    }
                }
                Err(error) => return Err(error),
            }
            // What was answered stands once no connected broker is left to ask.
            // A client that has heard of more partitions waits for every broker:
            // another one has them.
            let refused = matches!(failure, BrokerLinkError::Rejected { .. });
            let mut left = waiting.iter();
            if (refused || fewer.is_some())
                && !left.any(|&other| partitions > 0 || self.session(other).is_some())
            {
                break;
            }
        }
        fewer.ok_or(failure)
    }

    async fn topic_from(
        &self,
        broker: NodeId,
        name: &str,
        deadline: Duration,
    ) -> Result<TopicMetadata, BrokerLinkError> {
        let mut pages = Pages::default();
        loop {
            if self.0.config.clock.now() >= deadline {
                return Err(BrokerLinkError::Timeout);
            }
            let first = pages.next();
            let request = directory::TopicRequest {
                name: name.to_owned(),
                first,
                maximum: directory::Limits::default().partitions as u16,
            };
            let Some(message) = self.topic_page(broker, request, deadline).await? else {
                // Fetch the catalog afresh, without extending the deadline
                // or combining pages from canceled requests.
                pages = Pages::default();
                continue;
            };
            let packet =
                driver::packet(&message, broker, self.0.config.parameters.receive.envelope)?;
            let page = directory::decode_topic_page(
                packet,
                self.0.config.parameters.receive.envelope,
                directory::Limits::default(),
            )?;
            if page.name != name || page.first != first {
                return Err(BrokerLinkError::Response);
            }
            let (partitions, maximum) = (page.total as usize, self.0.config.maximum_partitions);
            if partitions > maximum {
                return Err(BrokerLinkError::Partitions {
                    partitions,
                    maximum,
                });
            }
            if pages.complete(page) {
                break;
            }
        }
        Ok(TopicMetadata::from_pages(
            pages.0,
            self.0.config.maximum_partitions,
        )?)
    }

    /// One page of a topic from `broker`. `None` when the topic must be
    /// asked for afresh: the link was fenced, or the broker still brings
    /// its topics back and the wait before the next request is over.
    async fn topic_page(
        &self,
        broker: NodeId,
        request: directory::TopicRequest,
        deadline: Duration,
    ) -> Result<Option<omq_tokio::Message>, BrokerLinkError> {
        let body = driver::Body::Topic(request);
        match self.request_until(broker, body, deadline).await {
            Ok(reply) => reply.message().map(Some),
            Err(BrokerLinkError::Session) => Ok(None),
            Err(
                error @ BrokerLinkError::Rejected {
                    retry: nack::RetryClass::AfterBackoff,
                    ..
                },
            ) => {
                let clock = &self.0.config.clock;
                let again = clock.now().saturating_add(self.0.config.retry_interval);
                if again >= deadline {
                    return Err(error);
                }
                clock.until(again).await;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::topic_metadata::tests::page;

    #[test]
    fn a_topic_that_changes_between_two_pages_is_looked_up_afresh() {
        let mut pages = Pages::default();
        assert!(!pages.complete(page(0, 2)));
        assert_eq!(pages.next(), 2);
        let mut grown = page(2, 2);
        grown.total = 6;
        assert!(!pages.complete(grown.clone()));
        assert_eq!(pages.next(), 0);

        grown.first = 0;
        assert!(!pages.complete(grown));
        let mut other = page(2, 2);
        (other.id, other.total) = (ozzy_proto::TopicId::from_bytes([5; 16]), 6);
        assert!(!pages.complete(other));
        assert_eq!(pages.next(), 0);

        assert!(!pages.complete(page(0, 3)));
        assert!(pages.complete(page(3, 1)));
        assert!(TopicMetadata::from_pages(pages.0, 4).is_ok());
    }
}
