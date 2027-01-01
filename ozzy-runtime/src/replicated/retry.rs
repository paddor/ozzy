//! SDK retry deadlines and pacing.

use std::time::Duration;

use super::{BrokerLinkError, Error, TopicRoutes, broker_links::OwnerClock};
use ozzy_proto::{directory::RouteState, nack::RetryClass};

/// Shared retry classification for SDK requests. A selected route also
/// validates authority hints before they influence another attempt. A link
/// transport failure ends the SDK owner, so requests see `Failed`, not
/// `Transport`.
pub(crate) fn classify(
    error: &BrokerLinkError,
    route: Option<&RouteState>,
) -> Result<Option<RetryClass>, BrokerLinkError> {
    let class = match error {
        BrokerLinkError::Timeout | BrokerLinkError::Session => RetryClass::UnknownOutcome,
        BrokerLinkError::Rejected { retry, .. } if *retry != RetryClass::Permanent => *retry,
        _ => return Ok(None),
    };
    if class != RetryClass::AfterBackoff
        && let (BrokerLinkError::Rejected { hint, .. }, Some(route)) = (error, route)
    {
        TopicRoutes::validate_hint(*hint, route)?;
    }
    Ok(Some(class))
}

/// Client failure-detection and retry pacing, independent of replica election timers.
///
/// It paces attempts and does not limit their number: a writer or group reader
/// goes on until it succeeds, is refused for good, or is dropped. No duration
/// may be zero, and `initial_backoff` may not exceed `max_backoff`.
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    /// How long a writer waits for a live link to the partition's leader before
    /// it looks for the leader again. Default: 1 s.
    pub handshake_timeout: Duration,
    /// How long a writer with unconfirmed APPENDs waits for the next
    /// confirmation before it sends them again, under the same identity. Also
    /// the timeout of one producer, membership, or progress request. Default:
    /// 2 s. A slow disk is not packet loss; choose this above expected commit
    /// tails.
    pub response_timeout: Duration,
    /// First delay before a failed request or replay is tried again. Each
    /// further failure doubles it. Default: 50 ms.
    pub initial_backoff: Duration,
    /// Cap on the doubled delay. Default: 1 s.
    pub max_backoff: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            handshake_timeout: Duration::from_secs(1),
            response_timeout: Duration::from_secs(2),
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(1),
        }
    }
}

impl RetryPolicy {
    pub(super) fn validate(self) -> Result<(), Error> {
        let now = tokio::time::Instant::now();
        if [
            self.handshake_timeout,
            self.response_timeout,
            self.initial_backoff,
            self.max_backoff,
        ]
        .iter()
        .any(|&duration| duration.is_zero() || now.checked_add(duration).is_none())
            || self.initial_backoff > self.max_backoff
        {
            return Err(Error::Configuration);
        }
        Ok(())
    }
}

/// The delay before the next attempt of one retried request. Each failure
/// doubles it up to the cap; progress or a broker that asked to try later
/// starts it over.
#[derive(Debug, Clone, Copy)]
pub(in crate::replicated) struct Backoff {
    initial: Duration,
    max: Duration,
    delay: Duration,
}

impl Backoff {
    pub(in crate::replicated) fn new(policy: RetryPolicy) -> Self {
        Self {
            initial: policy.initial_backoff,
            max: policy.max_backoff,
            delay: policy.initial_backoff,
        }
    }

    /// Start over at the initial delay.
    pub(in crate::replicated) fn reset(&mut self) {
        self.delay = self.initial;
    }

    /// The delay before the next attempt. The one after it is doubled.
    pub(in crate::replicated) fn next(&mut self) -> Duration {
        let delay = self.delay;
        self.delay = delay.saturating_mul(2).min(self.max);
        delay
    }

    /// Wait out the next delay.
    pub(in crate::replicated) async fn sleep(&mut self, clock: &OwnerClock) {
        clock.until(clock.now().saturating_add(self.next())).await;
    }

    /// Wait out the next delay on partition `number`, unless another view or
    /// leader than `selected` shows up first. That ends the wait and starts
    /// the delay over. So does `later`, a broker that asked to try later,
    /// because only it knows when it is ready. The refresh answer and other
    /// requests on these links also change the route generation, and a
    /// broker that refused keeps refusing, so neither ends the wait.
    pub(in crate::replicated) async fn wait_route(
        &mut self,
        routes: &TopicRoutes,
        number: u32,
        selected: &RouteState,
        later: bool,
    ) -> Result<(), BrokerLinkError> {
        if later {
            self.reset();
        }
        if routes.wait_retry(number, selected, self.next()).await? || later {
            self.reset();
        }
        Ok(())
    }
}
