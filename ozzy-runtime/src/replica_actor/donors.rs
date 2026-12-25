//! Opt-in, nonce-bound donors sharing the actor's bounded journal schedule.

use super::io::FetchPurpose;
use super::{
    ActorError, Bytes, Duration, Message, NodeId, PendingIo, ReplicaActor, SendClass, wire,
};
use crate::replica_journal::{FetchedHistory, PinnedRecovery};
use ozzy_proto::RequestId;
use ozzy_replication::recovery::RecoveryResponse;
use ozzy_replication::wire::{FetchOps, RecoveryRequest, RecoveryState};
use ozzy_replication::{NormalReplica, Prefix, Scope, driver::ReplicaDriver};

#[derive(Debug, Default)]
pub(super) struct Donors {
    slots: [Slot; 3],
    cursor: usize,
    yield_normal: bool,
    /// The last fetch of an election source that met a busy journal. A primary
    /// that waits for its first backup serves it before the next donor turn.
    pub(super) missed: Option<(NodeId, FetchOps)>,
}

/// What this replica holds for one peer. A peer votes or does not, so its
/// slot serves one kind of request at a time, and never takes another's.
#[derive(Debug, Default)]
struct Slot {
    /// The response and the pin are for a peer that still votes.
    voting: bool,
    request: Option<RecoveryRequest>,
    response: Option<RecoveryResponse>,
    pin: Pin,
    fetch: Option<FetchOps>,
    checkpoint: Option<wire::CheckpointRequest>,
    reply_pending: bool,
}

/// Exact admitted work survives replacement of the request that wanted it.
#[derive(Debug, Default, Clone, Copy)]
enum Pin {
    #[default]
    Empty,
    Pinning(RecoveryResponse),
    Held(PinnedRecovery),
    Releasing(PinnedRecovery),
}

impl Pin {
    fn held(self) -> Option<PinnedRecovery> {
        match self {
            Self::Held(pin) => Some(pin),
            Self::Empty | Self::Pinning(_) | Self::Releasing(_) => None,
        }
    }

    fn response(self) -> Option<RecoveryResponse> {
        match self {
            Self::Pinning(response) => Some(response),
            Self::Held(pin) => Some(pin.response()),
            Self::Empty | Self::Releasing(_) => None,
        }
    }
}

/// Whom this replica answers at the moment, and with what.
#[derive(Debug, Clone, Copy)]
struct Authority<'a> {
    normal: Option<&'a NormalReplica>,
    /// The normal replica is activated.
    active: bool,
}

impl<'a> Authority<'a> {
    fn new(driver: &'a ReplicaDriver, active: bool) -> Self {
        Self {
            normal: driver.normal(),
            active,
        }
    }

    /// The answer to `nonce`, if any. A copy that does not vote needs an
    /// activated replica and gets its view. A voter needs the primary of its
    /// own view, `scope`, which may wait for this voter to become active, and
    /// may suspect the view meanwhile.
    fn offer(self, voting: bool, scope: Scope, nonce: RequestId) -> Option<RecoveryResponse> {
        let normal = self.normal?;
        if voting {
            RecoveryResponse::for_voter(normal, scope, nonce)
        } else {
            let response = normal.recovery_response(nonce).ok();
            response.filter(|_| self.active)
        }
    }

    /// Whether what `slot` answers still stands.
    fn upholds(self, slot: &Slot) -> bool {
        slot.response.is_some_and(|response| {
            self.offer(slot.voting, response.scope, response.nonce)
                .is_some_and(|current| current.scope == response.scope)
        })
    }

    /// Whether `voter` acknowledged all that `offer` holds.
    fn acknowledged(self, voter: NodeId, offer: &RecoveryResponse) -> bool {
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
    fn ask(&mut self, request: RecoveryRequest, offer: &RecoveryResponse) {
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
        self.request = Some(request);
        self.reply_pending = true;
    }

    /// The response a current request still needs pinned before serving.
    fn wanted_pin(&self) -> Option<RecoveryResponse> {
        self.response.filter(|response| {
            response.primary.is_some() && matches!(self.pin, Pin::Empty) && self.request.is_some()
        })
    }

    fn clear_request(&mut self) {
        self.request = None;
        self.fetch = None;
        self.checkpoint = None;
        self.reply_pending = false;
    }
}

impl Donors {
    pub(super) fn disconnect(&mut self, index: usize) {
        // Keep the snapshot identity after releasing its backing. A same-nonce
        // retry must wait for a fresh attempt rather than recapture a moving tail.
        self.slots[index].clear_request();
    }

    /// Voter `index` holds the log of `scope` through `prefix`. An offer that
    /// ends there gives it nothing more, and its pin must not last as long as
    /// the view.
    pub(super) fn acknowledged(&mut self, index: usize, scope: Scope, prefix: Prefix) {
        let slot = &mut self.slots[index];
        if slot.voting
            && slot.response.is_some_and(|response| {
                response.scope == scope
                    && response
                        .primary
                        .is_some_and(|log| prefix.op > log.accepted.op || prefix == log.accepted)
            })
        {
            slot.clear_request();
        }
    }

    pub(super) fn evidence(&self) -> ([Option<RecoveryResponse>; 3], [Option<PinnedRecovery>; 3]) {
        (
            self.slots.each_ref().map(|slot| slot.response),
            self.slots.each_ref().map(|slot| match slot.pin {
                Pin::Held(pin) | Pin::Releasing(pin) => Some(pin),
                Pin::Empty | Pin::Pinning(_) => None,
            }),
        )
    }

    pub(super) fn clear_pins(&mut self) {
        self.missed = None;
        for slot in &mut self.slots {
            *slot = Slot::default();
        }
    }
}

impl ReplicaActor {
    /// Enable fixed-voter full-WAL recovery service on the existing endpoint.
    /// Copies that do not vote get an answer only from activated normal
    /// replicas. A voter gets one only from the primary of the view it names,
    /// from the moment that primary installed the view. Source snapshots are
    /// immutable per nonce/view and retained on the journal worker; replies are
    /// never votes.
    /// Configured peers must already be independently authenticated.
    pub fn enable_recovery(&mut self) {
        self.donors.get_or_insert_with(Box::default);
    }

    pub(super) fn receive_recovery(
        &mut self,
        index: usize,
        request: RecoveryRequest,
        now: Duration,
    ) -> Result<(), ActorError> {
        let active = self.application_ready();
        let peer = self.peer(index);
        if request.nonvoting && !active {
            // A nonvoting primary never installs the view this copy elects.
            self.driver
                .observe_recovering(peer, request.newcomer, now)?;
            return Ok(());
        }
        let Some(donors) = &mut self.donors else {
            return Ok(());
        };
        let authority = Authority::new(&self.driver, active);
        let voting = !request.nonvoting;
        if let Some(offer) = authority.offer(voting, request.scope, request.nonce)
            && !(voting && authority.acknowledged(peer, &offer))
        {
            donors.slots[index].ask(request, &offer);
        }
        Ok(())
    }

    pub(super) fn donor_round(&mut self) -> Result<(), ActorError> {
        let active = self.application_ready();
        let Some(donors) = &mut self.donors else {
            return Ok(());
        };
        let authority = Authority::new(&self.driver, active);
        let mut replies = [None; 3];
        for (index, slot) in donors.slots.iter_mut().enumerate() {
            if !authority.upholds(slot) {
                slot.response = None;
                slot.clear_request();
                continue;
            }
            if slot.reply_pending
                && let (Some(request), Some(response)) = (slot.request, slot.response)
                && (response.primary.is_none()
                    || slot
                        .pin
                        .held()
                        .is_some_and(|pin| pin.response() == response))
            {
                replies[index] = Some(RecoveryState {
                    request_id: request.request_id,
                    response,
                });
                slot.reply_pending = false;
            }
        }
        for (index, reply) in replies.into_iter().enumerate() {
            if let Some(reply) = reply {
                let to = self.peer(index);
                let Some(session) = self.session(to) else {
                    continue; // Recovery requester owns its retry schedule.
                };
                let encoded = wire::encode_recovery_state(
                    self.local,
                    session,
                    reply,
                    &mut self.link.metadata,
                    self.link.wire_limits,
                )?;
                self.link.offer_control(to, SendClass::Control, encoded)?;
            }
        }
        Ok(())
    }

    pub(super) fn queue_recovery_fetch(&mut self, from: NodeId, request: FetchOps) -> bool {
        let active = self.application_ready();
        let Some(donors) = &mut self.donors else {
            return false;
        };
        let Some(index) = super::voter_slot(self.configuration, from) else {
            return false;
        };
        let slot = &mut donors.slots[index];
        let authority = Authority::new(&self.driver, active);
        let Some(pin) = (slot.pin.held())
            .filter(|pin| pin.source() == request.source && authority.upholds(slot))
        else {
            return false;
        };
        if slot.response == Some(pin.response())
            && request.scope == self.driver.scope()
            && request.max_operations as usize <= self.config.transfer.max_operations
            && request.max_body_bytes as usize <= self.config.transfer.max_body_bytes
        {
            slot.fetch = Some(request);
        }
        true
    }

    pub(super) fn schedule_donor(&mut self, idle: bool) -> Result<bool, ActorError> {
        let active = self.application_ready();
        let writes_unsettled = self.writes_unsettled() || !self.journal.settled();
        let Some(donors) = &mut self.donors else {
            return Ok(false);
        };
        if !idle && donors.yield_normal {
            donors.yield_normal = false;
            return Ok(false);
        }
        let authority = Authority::new(&self.driver, active);
        for delta in 0..3 {
            let index = (donors.cursor + delta) % 3;
            let slot = &mut donors.slots[index];
            if !authority.upholds(slot) {
                continue;
            }
            let action = if let Some(response) = slot.wanted_pin() {
                if writes_unsettled {
                    // Drain writes and their independent barrier before pinning
                    // authoritative history; busy admission is backpressure.
                    return Ok(true);
                }
                // This candidate has not been pinned or published. Maintenance
                // or commit may have advanced while it waited for the journal.
                // Freeze current authority at pin admission, then keep that
                // exact response across retries and asynchronous completion.
                let Some(response) = authority.offer(slot.voting, response.scope, response.nonce)
                else {
                    continue;
                };
                slot.response = Some(response);
                let pending = self
                    .journal
                    .pin_recovery(self.configuration.voters()[index], response)?;
                slot.pin = Pin::Pinning(response);
                Some(PendingIo::RecoveryPin(pending))
            } else if let (Some(pin), Some(request)) = (slot.pin.held(), slot.checkpoint.take()) {
                Some(PendingIo::RecoveryCheckpoint(
                    self.journal.fetch_checkpoint(pin, request)?,
                    self.configuration.voters()[index],
                ))
            } else if let (Some(pin), Some(request)) = (slot.pin.held(), slot.fetch) {
                // A replay running beside this turn may hold the buffer. The
                // fetch stays queued, and that replay finishing brings another turn.
                let Some(buffer) = self.buffer.take() else {
                    continue;
                };
                slot.fetch = None;
                Some(PendingIo::Fetch(
                    self.journal
                        .fetch_recovery(pin, request, buffer)
                        .map_err(|rejected| rejected.reason)?,
                    FetchPurpose::Recovery(
                        self.configuration.voters()[index],
                        pin.response().nonce,
                    ),
                ))
            } else {
                None
            };
            if let Some(action) = action {
                self.pending = Some(action);
                donors.yield_normal = true;
                donors.cursor = (index + 1) % 3;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Release obsolete sources even while a view change prevents serving.
    /// At most one exact release is admitted per bounded actor round.
    pub(super) fn schedule_donor_release(&mut self) -> Result<bool, ActorError> {
        let Some(donors) = &mut self.donors else {
            return Ok(false);
        };
        for delta in 0..3 {
            let index = (donors.cursor + delta) % 3;
            let slot = &mut donors.slots[index];
            if let Some(pin) = slot
                .pin
                .held()
                .filter(|pin| slot.request.is_none() || slot.response != Some(pin.response()))
            {
                self.pending = Some(PendingIo::RecoveryRelease(
                    self.journal.release_recovery(pin)?,
                ));
                slot.pin = Pin::Releasing(pin);
                donors.yield_normal = true;
                donors.cursor = (index + 1) % 3;
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(super) fn complete_recovery_pin(
        &mut self,
        pin: &PinnedRecovery,
        release: bool,
    ) -> Result<(), ActorError> {
        let index = self
            .voter_slot(pin.requester())
            .ok_or_else(|| ActorError::donor_pin(pin))?;
        let slot = &mut self
            .donors
            .as_mut()
            .ok_or_else(|| ActorError::donor_pin(pin))?
            .slots[index];
        if release {
            if !matches!(slot.pin, Pin::Releasing(expected) if expected == *pin) {
                return Err(ActorError::donor_pin(pin));
            }
            slot.pin = Pin::Empty;
        } else {
            let Pin::Pinning(mut scheduled) = slot.pin else {
                return Err(ActorError::donor_pin(pin));
            };
            // Capturing history may enrich the admitted response with its exact
            // checkpoint. Every other authority field must match that work.
            if let Some(log) = scheduled.primary.as_mut() {
                log.checkpoint = pin.response().primary.and_then(|log| log.checkpoint);
            }
            if scheduled != pin.response() {
                return Err(ActorError::donor_pin(pin));
            }
            if slot.response == slot.pin.response() {
                slot.response = Some(pin.response());
            }
            slot.pin = Pin::Held(*pin);
        }
        Ok(())
    }

    pub(super) fn complete_recovery_fetch(
        &mut self,
        to: NodeId,
        nonce: RequestId,
        fetched: FetchedHistory,
    ) -> Result<(), ActorError> {
        let authority = Authority::new(&self.driver, self.application_ready());
        let current = self.donors.as_ref().is_some_and(|donors| {
            donors.slots.iter().enumerate().any(|(index, slot)| {
                self.peer(index) == to
                    && authority.upholds(slot)
                    && slot.pin.held().is_some_and(|pin| {
                        pin.response().nonce == nonce
                            && pin.source() == fetched.request().source
                            && pin.response().scope == fetched.request().scope
                            && slot.response == Some(pin.response())
                    })
            })
        }) && fetched.request().scope == self.driver.scope();
        if current {
            self.send_ops(to, fetched)
        } else {
            self.recycle(fetched.into_buffer())?;
            Ok(())
        }
    }
}

impl ReplicaActor {
    pub(super) fn queue_recovery_checkpoint(
        &mut self,
        from: NodeId,
        request: wire::CheckpointRequest,
    ) {
        let active = self.application_ready();
        let Some(donors) = &mut self.donors else {
            return;
        };
        let Some(index) = super::voter_slot(self.configuration, from) else {
            return;
        };
        let slot = &mut donors.slots[index];
        let upheld = Authority::new(&self.driver, active).upholds(slot);
        if slot.pin.held().filter(|_| upheld).is_some_and(|pin| {
            request.source == pin.source()
                && request.nonce == pin.response().nonce
                && request.scope == pin.response().scope
                && slot.response == Some(pin.response())
                && pin
                    .response()
                    .primary
                    .and_then(|log| log.checkpoint)
                    .is_some_and(|anchor| request.offset < anchor.state_bytes)
        }) && request.max_bytes as usize <= self.config.transfer.max_body_bytes
        {
            slot.checkpoint = Some(request);
        }
    }

    pub(super) fn complete_recovery_checkpoint(
        &mut self,
        to: NodeId,
        chunk: crate::replica_journal::RecoveryCheckpointRead,
    ) -> Result<(), ActorError> {
        let Some(index) = self.voter_slot(to) else {
            return Ok(());
        };
        let authority = Authority::new(&self.driver, self.application_ready());
        let current = self.donors.as_ref().is_some_and(|donors| {
            let slot = &donors.slots[index];
            authority.upholds(slot)
                && slot.pin.held().is_some_and(|pin| {
                    chunk.request.scope == pin.response().scope
                        && chunk.request.source == pin.source()
                        && chunk.request.nonce == pin.response().nonce
                        && slot.response == Some(pin.response())
                })
        });
        if !current {
            return Ok(());
        }
        let Some(session) = self.session(to) else {
            return Ok(());
        };
        let encoded = wire::encode_checkpoint(
            self.local,
            session,
            wire::CheckpointMessage::Chunk {
                request: chunk.request,
                bytes: &chunk.bytes,
            },
            &mut self.link.metadata,
            self.link.wire_limits,
        )?;
        let message = Message::multipart([
            Bytes::copy_from_slice(&encoded.header),
            Bytes::copy_from_slice(&self.link.metadata[..encoded.metadata_bytes]),
            chunk.bytes,
        ]);
        self.link.offer(to, SendClass::Data, message)?;
        Ok(())
    }
}
