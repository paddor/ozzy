//! Complete, independently validated catalogs from bounded broker attempts.

use futures::{StreamExt, stream::FuturesUnordered};
use ozzy_proto::{Opcode, directory, nack};

use super::{BrokerLinkError, BrokerLinks, Duration, NodeId, TopicMetadata, driver};

impl BrokerLinks {
    /// Fetch complete numeric partition metadata from any reachable broker.
    /// Attempts share the request deadline and existing control reservations.
    /// A broker that does not hold the topic is passed over while another
    /// connected broker may; one that still brings its topics back is
    /// asked again.
    pub async fn topic(&self, name: &str) -> Result<TopicMetadata, BrokerLinkError> {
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
        while let Some((broker, result)) = attempts.next().await {
            waiting.retain(|other| *other != broker);
            match result {
                Ok(metadata) => return Ok(metadata),
                // What a broker answered tells more than a silent one.
                Err(error @ BrokerLinkError::Rejected { .. }) => failure = error,
                Err(error @ (BrokerLinkError::Timeout | BrokerLinkError::Session)) => {
                    if !matches!(failure, BrokerLinkError::Rejected { .. }) {
                        failure = error;
                    }
                }
                Err(error) => return Err(error),
            }
            // A refusal stands once no connected broker is left to answer.
            let refused = matches!(failure, BrokerLinkError::Rejected { .. });
            if refused && !waiting.iter().any(|&other| self.session(other).is_some()) {
                break;
            }
        }
        Err(failure)
    }

    async fn topic_from(
        &self,
        broker: NodeId,
        name: &str,
        deadline: Duration,
    ) -> Result<TopicMetadata, BrokerLinkError> {
        let mut pages = Vec::new();
        let mut first = 0;
        loop {
            if self.0.config.clock.now() >= deadline {
                return Err(BrokerLinkError::Timeout);
            }
            let response = self
                .request_until(
                    broker,
                    driver::Body::Topic(directory::TopicRequest {
                        name: name.to_owned(),
                        first,
                        maximum: directory::Limits::default().partitions as u16,
                    }),
                    deadline,
                )
                .await;
            let message = match response {
                Ok(reply) => reply.message()?,
                Err(BrokerLinkError::Session) => {
                    // Fetch the catalog afresh after fencing without extending
                    // the deadline or combining pages from canceled requests.
                    pages.clear();
                    first = 0;
                    continue;
                }
                Err(error) => return Err(error),
            };
            let packet =
                driver::packet(&message, broker, self.0.config.parameters.receive.envelope)?;
            if packet.envelope.opcode == Opcode::Nack {
                // The broker still brings its topics back: ask it again.
                self.retry_wait(packet, deadline)?.await;
                pages.clear();
                first = 0;
                continue;
            }
            let page = directory::decode_topic_page(
                packet,
                self.0.config.parameters.receive.envelope,
                directory::Limits::default(),
            )?;
            if page.name != name
                || page.first != first
                || page.total as usize > self.0.config.maximum_partitions
            {
                return Err(BrokerLinkError::Response);
            }
            first = first
                .checked_add(page.partitions.len() as u32)
                .ok_or(BrokerLinkError::Response)?;
            let total = page.total;
            pages.push(page);
            if first == total {
                break;
            }
        }
        Ok(TopicMetadata::from_pages(
            pages,
            self.0.config.maximum_partitions,
        )?)
    }

    /// The wait before the broker that refused a topic request is asked
    /// again, within `deadline`. A permanent refusal is the answer.
    fn retry_wait(
        &self,
        refusal: ozzy_proto::Packet<'_>,
        deadline: Duration,
    ) -> Result<impl Future<Output = ()> + use<'_>, BrokerLinkError> {
        let reply = nack::decode(refusal, self.0.config.parameters.receive.envelope)?;
        if reply.retry == nack::RetryClass::Permanent {
            return Err(BrokerLinkError::Rejected {
                code: reply.code,
                retry: reply.retry,
                hint: None,
            });
        }
        let clock = &self.0.config.clock;
        let again = clock.now().saturating_add(self.0.config.retry_interval);
        Ok(clock.until(again.min(deadline)))
    }
}
