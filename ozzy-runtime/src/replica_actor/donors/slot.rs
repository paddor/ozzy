//! What this replica holds and does for one peer that asks for its log.

use super::wire::{self, FetchOps, HistoryPending, RecoveryRequest, RecoveryState};
use super::{NodeId, PinnedRecovery, RequestId};
use ozzy_replication::recovery::RecoveryResponse;
use ozzy_replication::{NormalReplica, Scope, driver::ReplicaDriver};

/// What this replica holds for one peer. A peer votes or does not, so its
/// slot serves one kind of request at a time, and never takes another's.
#[derive(Debug, Default)]
pub(super) struct Slot {
    /// The response and the pin are for a peer that still votes.
    pub(super) voting: bool,
    pub(super) request: Option<RecoveryRequest>,
    pub(super) response: Option<RecoveryResponse>,
    pub(super) pin: Pin,
    pub(super) fetch: Option<FetchOps>,
    pub(super) checkpoint: Option<wire::CheckpointRequest>,
    reply_pending: bool,
    /// The request that the journal reads for, and the last one it read for.
    pub(super) running: Option<RequestId>,
    finished: Option<RequestId>,
    /// A voter asked again for what the journal has yet to do.
    repeated: Option<RequestId>,
}

/// What a peer gets to hear at once.
#[derive(Debug)]
pub(super) enum Answer {
    /// The offer, once its log is pinned.
    State(Box<RecoveryState>),
    /// The journal has yet to pin or read what the peer asked for.
    Pending(HistoryPending),
}

/// Exact admitted work survives replacement of the request that wanted it.
#[derive(Debug, Default, Clone, Copy)]
pub(super) enum Pin {
    #[default]
    Empty,
    Pinning(RecoveryResponse),
    Held(PinnedRecovery),
    Releasing(PinnedRecovery),
}

impl Pin {
    pub(super) fn held(self) -> Option<PinnedRecovery> {
        match self {
            Self::Held(pin) => Some(pin),
            Self::Empty | Self::Pinning(_) | Self::Releasing(_) => None,
        }
    }

    pub(super) fn response(self) -> Option<RecoveryResponse> {
        match self {
            Self::Pinning(response) => Some(response),
            Self::Held(pin) => Some(pin.response()),
            Self::Empty | Self::Releasing(_) => None,
        }
    }
}

/// Whom this replica answers at the moment, and with what.
#[derive(Debug, Clone, Copy)]
pub(super) struct Authority<'a> {
    normal: Option<&'a NormalReplica>,
    /// The normal replica is activated.
    active: bool,
}

impl<'a> Authority<'a> {
    pub(super) fn new(driver: &'a ReplicaDriver, active: bool) -> Self {
        Self {
            normal: driver.normal(),
            active,
        }
    }

    /// The answer to `nonce`, if any. A copy that does not vote needs an
    /// activated replica and gets its view. A voter needs the primary of its
    /// own view, `scope`, which may wait for this voter to become active, and
    /// may suspect the view meanwhile.
    pub(super) fn offer(
        self,
        voting: bool,
        scope: Scope,
        nonce: RequestId,
    ) -> Option<RecoveryResponse> {
        let normal = self.normal?;
        if voting {
            RecoveryResponse::for_voter(normal, scope, nonce)
        } else {
            let response = normal.recovery_response(nonce).ok();
            response.filter(|_| self.active)
        }
    }

    /// Whether what `slot` answers still stands.
    pub(super) fn upholds(self, slot: &Slot) -> bool {
        slot.response.is_some_and(|response| {
            self.offer(slot.voting, response.scope, response.nonce)
                .is_some_and(|current| current.scope == response.scope)
        })
    }

    /// Whether `voter` acknowledged all that `offer` holds.
    pub(super) fn acknowledged(self, voter: NodeId, offer: &RecoveryResponse) -> bool {
        let backups = self.normal.and_then(|normal| normal.snapshot().backups);
        offer.primary.is_some_and(|log| {
            let mut backups = backups.iter().flatten();
            backups.any(|&(backup, through)| backup == voter && through >= log.accepted.op)
        })
    }
}

impl Slot {
    /// Take `request`, which `offer` answers unless the slot answered its
    /// nonce before.
    pub(super) fn ask(&mut self, request: RecoveryRequest, offer: &RecoveryResponse) {
        let voting = !request.nonvoting;
        if self.voting != voting {
            // What the peer was offered before is no answer now. It repeats
            // its request, and by then the old pin is gone.
            self.response = None;
            self.clear_request();
            if !matches!(self.pin, Pin::Empty) {
                return;
            }
            self.voting = voting;
        }
        let same = |response: &RecoveryResponse| {
            response.scope == offer.scope && response.nonce == offer.nonce
        };
        let known = self.response.filter(same);
        if known.is_some_and(|response| response.primary.is_some()) {
            let expired = match self.pin {
                Pin::Empty => self.request.is_none(),
                Pin::Releasing(pin) => same(&pin.response()),
                Pin::Pinning(_) | Pin::Held(_) => false,
            };
            if expired {
                return;
            }
        }
        if known.is_none() {
            self.response = Some(self.pin.response().filter(same).unwrap_or(*offer));
            self.fetch = None;
            self.checkpoint = None;
        }
        let known = self.request.replace(request);
        self.repeat(known.map(|known| known.request_id), request.request_id);
        self.reply_pending = true;
    }

    /// Read what `request` asks for, unless the journal does already.
    pub(super) fn queue_fetch(&mut self, request: FetchOps) {
        let id = request.request_id;
        self.repeat(self.fetch.map(|known| known.request_id), id);
        self.fetch = (self.running != Some(id)).then_some(request);
    }

    /// As [`Self::queue_fetch`], for a part of the checkpoint.
    pub(super) fn queue_checkpoint(&mut self, request: wire::CheckpointRequest) {
        let id = request.request_id;
        self.repeat(self.checkpoint.map(|known| known.request_id), id);
        self.checkpoint = (self.running != Some(id)).then_some(request);
    }

    /// The part of the checkpoint to read now.
    pub(super) fn next_checkpoint(&mut self) -> Option<(PinnedRecovery, wire::CheckpointRequest)> {
        let next = self.pin.held().zip(self.checkpoint.take())?;
        self.running = Some(next.1.request_id);
        Some(next)
    }

    fn repeat(&mut self, queued: Option<RequestId>, id: RequestId) {
        let known = [queued, self.running].contains(&Some(id));
        self.repeated = (known && self.voting).then_some(id);
    }

    /// What to say to the peer. It hears that the journal `works` on a request
    /// only until the first read for it is over. The answer may be lost or
    /// never come, and the peer must not wait for ever.
    pub(super) fn answer(&mut self, works: bool) -> Option<Answer> {
        let (request, response) = (self.request?, self.response?);
        let repeated = self.repeated.take();
        let pinned = (self.pin.held()).is_some_and(|pin| pin.response() == response);
        if self.reply_pending && (response.primary.is_none() || pinned) {
            self.reply_pending = false;
            return Some(Answer::State(Box::new(RecoveryState {
                request_id: request.request_id,
                response,
            })));
        }
        let request_id = repeated.filter(|id| works && self.finished != Some(*id))?;
        Some(Answer::Pending(HistoryPending {
            scope: response.scope,
            request_id,
        }))
    }

    /// The response a current request still needs pinned before serving.
    pub(super) fn wanted_pin(&self) -> Option<RecoveryResponse> {
        self.response.filter(|response| {
            response.primary.is_some() && matches!(self.pin, Pin::Empty) && self.request.is_some()
        })
    }

    /// The journal does one read at a time, and that one is over.
    pub(super) fn finish_read(&mut self) {
        self.finished = self.running.take().or(self.finished);
    }

    pub(super) fn clear_request(&mut self) {
        self.request = None;
        self.fetch = None;
        self.checkpoint = None;
        self.reply_pending = false;
        self.repeated = None;
    }
}
