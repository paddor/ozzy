//! Reader slots of one client's links.

use super::{
    Arc, BrokerLinkError, BrokerLinksConfig, EnvelopeLimits, Semaphore, StateSignal,
    SubscriptionId, handshake,
    inbox::{self, Inbox},
};

/// Reader slots and delivery signals, shared with application threads.
#[derive(Debug)]
pub(in crate::replicated::broker_links) struct Admission {
    slots: Arc<Semaphore>,
    /// Slots in all, free or not.
    total: usize,
    pub(super) queue: usize,
    pub(super) maximum: usize,
    pub(super) limits: EnvelopeLimits,
    /// Capacity a waiter wanted came free, or a selection ended.
    pub(in crate::replicated::broker_links) freed: Arc<inbox::Freed>,
    /// Reader prefixes or endpoints changed, or an inbox was dropped.
    pub(in crate::replicated::broker_links) interests: Arc<StateSignal>,
}

impl Admission {
    pub(in crate::replicated::broker_links) fn capacity(
        config: &BrokerLinksConfig,
    ) -> Result<(usize, usize), BrokerLinkError> {
        match config.reader {
            None => Ok((0, 0)),
            Some(limits) => {
                let (charge, transport) = limits
                    .costs(config.parameters.receive, config.brokers.len())
                    .ok_or(BrokerLinkError::Configuration)?;
                let slots = limits
                    .subscriptions
                    .min(limits.bytes.saturating_sub(transport) / charge);
                if slots == 0
                    || config.parameters.roles & handshake::CONSUMER == 0
                    || config.parameters.capabilities & handshake::OWNER_READ == 0
                {
                    return Err(BrokerLinkError::Configuration);
                }
                Ok((slots, limits.queue_messages))
            }
        }
    }

    pub(in crate::replicated::broker_links) fn new(
        config: &BrokerLinksConfig,
    ) -> Result<Self, BrokerLinkError> {
        let (slots, queue) = Self::capacity(config)?;
        Ok(Self {
            slots: Arc::new(Semaphore::new(slots)),
            total: slots,
            queue,
            maximum: crate::transport::message_size_limit(config.parameters.receive.envelope)
                .ok_or(BrokerLinkError::Configuration)?,
            limits: config.parameters.receive.envelope,
            freed: Arc::default(),
            interests: Arc::new(StateSignal::default()),
        })
    }

    /// A new inbox holding one reader slot, for the driver to install.
    pub(super) fn inbox(
        &self,
        context: &omq_tokio::Context,
        id: SubscriptionId,
        input: Arc<StateSignal>,
    ) -> Result<Arc<Inbox>, BrokerLinkError> {
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| BrokerLinkError::Configuration)?;
        Ok(Arc::new(Inbox::new(id, context, permit, self, input)))
    }

    /// Whether a reader that holds `held` slots gets another one only later:
    /// a closing subscription keeps its slot until the broker answered, and
    /// records the application keeps do so too. `false` also when these links
    /// can never give it one.
    pub(super) fn later(&self, held: usize) -> bool {
        held < self.total && self.slots.available_permits() == 0
    }

    /// Wait until a slot is free. Another reader may still take it.
    pub(super) async fn free(&self) {
        // The slots are never closed.
        drop(self.slots.acquire().await);
    }
}
