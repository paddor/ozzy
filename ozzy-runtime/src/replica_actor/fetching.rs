//! Requests a copy repeats until its peer answers, and the checkpoint it
//! fetches with them, one bounded range at a time.

use super::{ActorError, Duration, NodeId, RecoveryTiming, Scope};
use ozzy_proto::RequestId;
use ozzy_replication::LogSource;
use ozzy_replication::recovery::CheckpointAnchor;
use ozzy_replication::wire::CheckpointRequest;

/// A request and when to send it again. Each time doubles the wait for the
/// next, up to a ceiling.
#[derive(Debug, Clone, Copy)]
pub(super) struct Repeated<R> {
    request: R,
    at: Duration,
    delay: Duration,
}

impl<R: Copy> Repeated<R> {
    /// `request`, due at once.
    pub(super) const fn new(request: R, timing: RecoveryTiming) -> Self {
        Self {
            request,
            at: Duration::ZERO,
            delay: timing.initial,
        }
    }

    pub(super) const fn request(&self) -> R {
        self.request
    }

    /// The request, if it is due at `now`. The caller sends it: it is due
    /// again only after the wait.
    pub(super) fn due(&mut self, now: Duration, timing: RecoveryTiming) -> Option<R> {
        if now < self.at {
            return None;
        }
        self.at = now.saturating_add(self.delay);
        self.delay = self.delay.saturating_mul(2).min(timing.maximum);
        Some(self.request)
    }

    /// When the request is due.
    pub(super) const fn at(&self) -> Duration {
        self.at
    }

    /// Make the request due at `now`: its peer has a new link.
    pub(super) const fn hasten(&mut self, now: Duration) {
        self.at = now;
    }
}

/// The checkpoint a copy fetches from its source. One range is asked for at a
/// time, and the next one only once the journal has stored it.
#[derive(Debug)]
pub(super) struct CheckpointFetch {
    scope: Scope,
    nonce: RequestId,
    source: LogSource,
    max_bytes: u32,
    through: u64,
    range: Option<Repeated<CheckpointRequest>>,
}

impl CheckpointFetch {
    /// Fetch the image that `source` pinned for `nonce` and described by
    /// `anchor`, in ranges of at most `max_body_bytes`.
    pub(super) fn new(
        scope: Scope,
        nonce: RequestId,
        source: LogSource,
        anchor: CheckpointAnchor,
        max_body_bytes: usize,
    ) -> Self {
        Self {
            scope,
            nonce,
            source,
            max_bytes: anchor
                .chunk_bytes
                .min(u32::try_from(max_body_bytes).unwrap_or(u32::MAX)),
            through: 0,
            range: None,
        }
    }

    /// The range to ask for at `now`, if one is due. A new range takes its
    /// request ID from `id`.
    pub(super) fn due(
        &mut self,
        now: Duration,
        timing: RecoveryTiming,
        id: impl FnOnce() -> Result<RequestId, ActorError>,
    ) -> Result<Option<CheckpointRequest>, ActorError> {
        let range = match &mut self.range {
            Some(range) => range,
            none => none.insert(Repeated::new(
                CheckpointRequest {
                    scope: self.scope,
                    request_id: id()?,
                    nonce: self.nonce,
                    source: self.source,
                    offset: self.through,
                    max_bytes: self.max_bytes,
                },
                timing,
            )),
        };
        Ok(range.due(now, timing))
    }

    /// The range that was asked for and is not stored yet.
    pub(super) fn outstanding(&self) -> Option<CheckpointRequest> {
        self.range.as_ref().map(Repeated::request)
    }

    /// The image is stored through `through`: ask for what follows.
    pub(super) const fn stored(&mut self, through: u64) {
        self.through = through;
        self.range = None;
    }

    /// When the outstanding range is due again.
    pub(super) fn at(&self) -> Option<Duration> {
        self.range.as_ref().map(Repeated::at)
    }

    /// Ask at `now` again if `peer`, which has a new link, is the source.
    pub(super) fn hasten(&mut self, peer: NodeId, now: Duration) {
        if self.source.voter == peer
            && let Some(range) = &mut self.range
        {
            range.hasten(now);
        }
    }
}
