//! The gateway's writer of the groups topic and its records in flight.

use super::{Keeping, topic};
use crate::coordinator::Outgoing;
use futures::{StreamExt, stream::FuturesUnordered};
use ozzy::{BrokerLinks, MessageId, RecordInput, RetryPolicy, SharedTopicWriter};
use ozzy::{SharedTopicPendingRecord, SharedTopicWriterConfig};
use std::{pin::Pin, time::Duration};

/// A record's outcome: its partition, the load of the coordinator that
/// made it, its ID, and whether it was confirmed.
pub(super) type Written = (u32, u64, u64, bool);

/// Sends the coordinators' records and waits for their confirmations.
pub(super) struct Writing {
    links: BrokerLinks,
    config: SharedTopicWriterConfig,
    retry: RetryPolicy,
    /// How long a record may wait to be sent, and then to be confirmed.
    wait: Duration,
    /// Opened at the first record, and again after it fails.
    writer: Option<SharedTopicWriter>,
    pending: FuturesUnordered<Pin<Box<dyn Future<Output = Written>>>>,
}

impl Writing {
    /// A writer of the groups topic through `links`, opened when needed.
    pub(super) fn new(links: BrokerLinks, keeping: &Keeping) -> Self {
        Self {
            links,
            config: keeping.writer.clone(),
            retry: keeping.retry,
            wait: keeping.store_wait,
            writer: None,
            pending: FuturesUnordered::new(),
        }
    }

    /// Send `outgoing` to partition `number` for the coordinator of `load`.
    /// A record that cannot be sent, or confirmed, in time is answered as
    /// not confirmed, so the requests waiting on it end. A send that times
    /// out admitted nothing.
    pub(super) async fn send(&mut self, number: u32, load: u64, outgoing: Outgoing) {
        let id = outgoing.id;
        let wait = self.wait;
        let sent = tokio::time::timeout(wait, self.sent(number, outgoing)).await;
        let sent = sent.unwrap_or_else(|_| {
            eprintln!("ozzy-kafka: topic {}: store not sent in time", topic::NAME);
            None
        });
        self.pending.push(Box::pin(async move {
            let confirmed = match sent {
                Some(pending) => {
                    let confirmed = tokio::time::timeout(wait, pending.confirmed()).await;
                    matches!(confirmed, Ok(Ok(_)))
                }
                None => false,
            };
            (number, load, id, confirmed)
        }));
    }

    async fn sent(&mut self, number: u32, outgoing: Outgoing) -> Option<SharedTopicPendingRecord> {
        if self.writer.is_none() {
            let config = self.config.clone();
            match SharedTopicWriter::open(&self.links, topic::NAME, config, self.retry).await {
                Ok(opened) => self.writer = Some(opened),
                Err(failure) => {
                    eprintln!("ozzy-kafka: topic {}: no writer: {failure}", topic::NAME);
                    return None;
                }
            }
        }
        let writer = self.writer.as_mut()?;
        let input = RecordInput::multipart(MessageId::new(), outgoing.parts);
        match writer.send_to_partition(input, number).await {
            Ok(pending) => Some(pending),
            Err(failure) => {
                eprintln!("ozzy-kafka: topic {}: store failed: {failure}", topic::NAME);
                self.writer = None;
                None
            }
        }
    }

    /// The next outcome, or `None` while nothing is in flight.
    pub(super) async fn next(&mut self) -> Option<Written> {
        self.pending.next().await
    }
}

impl std::fmt::Debug for Writing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Writing")
            .field("open", &self.writer.is_some())
            .field("pending", &self.pending.len())
            .finish_non_exhaustive()
    }
}
