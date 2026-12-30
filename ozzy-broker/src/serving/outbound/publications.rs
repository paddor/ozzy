//! Live publications of one shard on their way to the dispatcher.

use super::failure;
use crate::StartupError;
use omq_tokio::{Message, TrySendError};
use ozzy_runtime::frontend::{PUBLICATION_PATIENCE, Port, PortError};
use std::{collections::VecDeque, time::Duration};

/// How long a publication waits for port capacity before it is dropped. OMQ
/// keeps the frames it queued for a stalled subscriber until that subscriber
/// reads them, and those frames hold the shard's publication budget. Writes
/// must not wait for it: PUB is lossy and PEER repairs what this drops.
pub(super) const WAIT: Duration = Duration::from_secs(1);

/// Publications one queue holds. A shard turn hands them all to the port, so
/// this bounds what one turn publishes. A partition keeps what does not fit.
const QUEUED: usize = 32;

/// Which subscribers a publication is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Audience {
    Followers,
    Readers,
}

/// One queue for each audience, so neither takes the other's places. They
/// never use reply or control slots.
#[derive(Debug, Default)]
pub(super) struct Publications {
    pub(super) queues: [VecDeque<Message>; 2],
    /// When the port started refusing publications. Reset by the next one it
    /// admits, so publications after the wait drop at once.
    pub(super) refused: Option<Duration>,
}

impl Publications {
    pub(super) fn send(
        &mut self,
        audience: Audience,
        message: Message,
    ) -> Result<(), TrySendError> {
        let queue = &mut self.queues[audience as usize];
        if queue.len() >= QUEUED {
            return Err(TrySendError::Full(message));
        }
        queue.push_back(message);
        Ok(())
    }

    /// How many more publications the queue takes.
    pub(super) fn room(&self, audience: Audience) -> usize {
        QUEUED.saturating_sub(self.queues[audience as usize].len())
    }

    /// Hand over what the port has room for, in order. What it refuses stays
    /// for `WAIT`, then drops. Returns whether it refused one.
    pub(super) fn poll(
        &mut self,
        audience: Audience,
        port: &mut Port,
        now: Duration,
    ) -> Result<bool, StartupError> {
        let queue = &mut self.queues[audience as usize];
        let mut refused = false;
        while let Some(message) = queue.pop_front() {
            let bytes = message.max_message_size_len().saturating_add(2048);
            match port.try_publish(message, bytes, now) {
                Ok(()) => self.refused = None,
                Err((PortError::Admission(_), message)) => {
                    refused = true;
                    let since = *self.refused.get_or_insert(now);
                    if now.saturating_sub(since) < WAIT {
                        queue.push_front(message);
                        break;
                    }
                }
                Err((error, _)) => return Err(failure(error)),
            }
        }
        Ok(refused)
    }

    /// When a refused publication is offered again and when its wait ends.
    /// Nothing else announces that the port no longer counts earlier ones.
    pub(super) fn wait_ends(&self) -> impl Iterator<Item = Duration> {
        self.refused
            .filter(|_| self.queues.iter().any(|queue| !queue.is_empty()))
            .into_iter()
            .flat_map(|refused| {
                [PUBLICATION_PATIENCE, WAIT].map(|wait| refused.saturating_add(wait))
            })
    }
}
