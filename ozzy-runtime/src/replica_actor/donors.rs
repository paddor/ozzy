//! Opt-in, nonce-bound donors sharing the actor's bounded journal schedule.

mod slot;

use super::io::FetchPurpose;
use super::{
    ActorError, Bytes, Duration, Message, NodeId, PendingIo, ReplicaActor, SendClass, wire,
};
use crate::replica_journal::{FetchedHistory, PinnedRecovery};
use ozzy_proto::RequestId;
use ozzy_replication::recovery::RecoveryResponse;
use ozzy_replication::wire::{FetchOps, RecoveryRequest};
use ozzy_replication::{Prefix, Scope};
use slot::{Answer, Authority, Pin, Slot};

#[derive(Debug, Default)]
pub(super) struct Donors {
    slots: [Slot; 3],
    cursor: usize,
    yield_normal: bool,
    /// The last fetch of an election source that met a busy journal. A primary
    /// that waits for its first backup serves it before the next donor turn.
    pub(super) missed: Option<(NodeId, FetchOps)>,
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

    /// The journal does one read at a time, and that one is over.
    fn finish_read(&mut self) {
        for slot in &mut self.slots {
            slot.running = None;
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
        let peer = self.seat.voter(index);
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
        // On a device that hangs, no work of the journal comes to an end.
        let works = !self.driver.storage_stalled();
        let mut answers = [None, None, None];
        for (index, slot) in donors.slots.iter_mut().enumerate() {
            if !authority.upholds(slot) {
                slot.response = None;
                slot.clear_request();
                continue;
            }
            answers[index] = slot.answer(works);
        }
        for (index, answer) in answers.into_iter().enumerate() {
            if let Some(answer) = answer {
                let to = self.seat.voter(index);
                let Some(session) = self.session(to) else {
                    continue; // Recovery requester owns its retry schedule.
                };
                let (metadata, limits) = (&mut self.link.metadata, self.link.wire_limits);
                let encoded = match answer {
                    Answer::State(state) => wire::encode_recovery_state(
                        self.seat.local(),
                        session,
                        *state,
                        metadata,
                        limits,
                    ),
                    Answer::Pending(notice) => wire::encode_history_pending(
                        self.seat.local(),
                        session,
                        notice,
                        metadata,
                        limits,
                    ),
                }?;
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
        let Some(index) = self.seat.slot(from) else {
            return false;
        };
        let slot = &mut donors.slots[index];
        let authority = Authority::new(&self.driver, active);
        let Some(pin) = (slot.pin.held())
            .filter(|pin| pin.source() == request.source && authority.upholds(slot))
        else {
            return false;
        };
        if slot.response == Some(pin.response()) && request.scope == self.driver.scope() {
            slot.queue_fetch(request);
        }
        true
    }

    pub(super) fn schedule_donor(&mut self, idle: bool) -> Result<bool, ActorError> {
        let active = self.application_ready();
        let writes_unsettled = self.jobs.writes.unsettled() || !self.journal.settled();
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
            let (voter, slot) = (self.seat.voter(index), &mut donors.slots[index]);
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
                let pending = self.journal.pin_recovery(voter, response)?;
                slot.pin = Pin::Pinning(response);
                Some(PendingIo::RecoveryPin(pending))
            } else if let Some((pin, request)) = slot.next_checkpoint() {
                Some(PendingIo::RecoveryCheckpoint(
                    self.journal.fetch_checkpoint(
                        pin,
                        request,
                        self.config.transfer.max_body_bytes,
                    )?,
                    voter,
                ))
            } else if let (Some(pin), Some(request)) = (slot.pin.held(), slot.fetch) {
                // A replay running beside this turn may hold the buffer. The
                // fetch stays queued, and that replay finishing brings another turn.
                let Some(buffer) = self.arenas.take() else {
                    continue;
                };
                slot.fetch = None;
                slot.running = Some(request.request_id);
                Some(PendingIo::Fetch(
                    self.journal
                        .fetch_recovery(pin, request, buffer)
                        .map_err(|rejected| rejected.reason)?,
                    FetchPurpose::Recovery(voter, pin.response().nonce),
                ))
            } else {
                None
            };
            if let Some(action) = action {
                self.jobs.start(action);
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
                self.jobs.start(PendingIo::RecoveryRelease(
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
            .seat
            .slot(pin.requester())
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
        if let Some(donors) = &mut self.donors {
            donors.finish_read();
        }
        let authority = Authority::new(&self.driver, self.application_ready());
        let current = self.donors.as_ref().is_some_and(|donors| {
            donors.slots.iter().enumerate().any(|(index, slot)| {
                self.seat.voter(index) == to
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
            self.arenas.recycle(fetched.into_buffer())?;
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
        let Some(index) = self.seat.slot(from) else {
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
        }) {
            slot.queue_checkpoint(request);
        }
    }

    /// Send the peer its part of the checkpoint. Without `chunk` there was no
    /// memory for one, and the peer asks again.
    pub(super) fn complete_recovery_checkpoint(
        &mut self,
        to: NodeId,
        chunk: Option<crate::replica_journal::RecoveryCheckpointRead>,
    ) -> Result<(), ActorError> {
        if let Some(donors) = &mut self.donors {
            donors.finish_read();
        }
        let Some((index, chunk)) = self.seat.slot(to).zip(chunk) else {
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
            self.seat.local(),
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
