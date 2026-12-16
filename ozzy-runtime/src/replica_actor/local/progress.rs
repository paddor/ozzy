use super::{
    ActorError, AdmittedAppend, Live, LocalActor, Pending, PendingSync, ProposalOutcome,
    ProposalValidation, ValidatedAppend, WriteTicket,
};
use crate::replica_actor::HistoryReason;
use crate::replica_actor::io::SyncEvent;
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

impl LocalActor {
    pub(super) fn progress(&mut self, cx: &mut Context<'_>) -> Result<bool, ActorError> {
        if let Poll::Ready(error) = self.journal.poll_stopped(cx) {
            return Err(error.into());
        }
        let mut changed = false;
        if let Some(work) = self.durability.writes.front_mut()
            && let Poll::Ready(result) = Pin::new(&mut work.0).poll(cx)
            && let Some((_, started_at)) = self.durability.writes.pop_front()
        {
            crate::profiling::finish(crate::profiling::Stage::LocalWrite, started_at);
            // `O_DSYNC` made the write durable, and later seals mark it. It
            // confirms now; durable evidence follows off this path.
            self.driver.complete_durable_write(result?)?;
            self.durability.last_persisted = Some(self.now);
            changed = true;
        }
        changed |= self.poll_sync(cx)?;
        if self.journal.available_command_slots() != 0 {
            changed |= self.poll_pending(cx)?;
            changed |= self.poll_release(cx)?;
            changed |= self.poll_held_load(cx)?;
        }
        changed |= self.reply_committed()?;
        changed |= self.schedule()?;
        // Queued ingress cannot move before a maintenance proposal that waits
        // for room, so it asks for no round until journal progress.
        if !self.closing
            && self.pending.is_none()
            && self.proposals.is_idle()
            && self.proposals.maintenance().is_none()
        {
            self.ingress.resume();
            changed |= self.ingress.poll_ready(cx).is_ready();
        }
        Ok(changed)
    }

    /// Advance the barrier: publish its synced prefix, then install it.
    fn poll_sync(&mut self, cx: &mut Context<'_>) -> Result<bool, ActorError> {
        let sync = if self.journal.available_command_slots() == 0 {
            Poll::Pending
        } else {
            self.durability
                .sync
                .as_mut()
                .map_or(Poll::Pending, |sync| std::pin::pin!(sync.wait()).poll(cx))
        };
        let Poll::Ready(result) = sync else {
            return Ok(false);
        };
        self.durability.sync = match result? {
            SyncEvent::Ready(ready) => {
                crate::profiling::finish(
                    crate::profiling::Stage::LocalSyncPublish,
                    self.started.sync.take(),
                );
                let install = self
                    .journal
                    .finish_pipelined_sync(ready)
                    .map_err(|rejected| rejected.reason)?;
                self.started.sync_install = crate::profiling::start();
                Some(PendingSync::Install(install))
            }
            SyncEvent::Installed(ticket) => {
                crate::profiling::finish(
                    crate::profiling::Stage::LocalSyncInstall,
                    self.started.sync_install.take(),
                );
                self.driver.complete_sync(ticket)?;
                None
            }
        };
        Ok(true)
    }

    /// Answer the oldest live proposal once its write applied.
    fn reply_committed(&mut self) -> Result<bool, ActorError> {
        let applied = self.driver.snapshot().applied.op;
        let Some(live) = self
            .live
            .pop_front_if(|front| front.buffer.is_some() && front.through.op <= applied)
        else {
            return Ok(false);
        };
        let Some(buffer) = live.buffer else {
            return Ok(false);
        };
        live.reply.finish(
            buffer.into(),
            ProposalOutcome::Committed {
                scope: self.driver.begin_validation()?.scope(),
                through: live.through,
            },
        );
        Ok(true)
    }

    /// Queue the proposal of a finished release step.
    fn poll_release(&mut self, cx: &mut Context<'_>) -> Result<bool, ActorError> {
        let Some(Poll::Ready(result)) = self.releases.step().map(|step| Pin::new(step).poll(cx))
        else {
            return Ok(false);
        };
        self.releases
            .complete(result, self.now, &mut self.proposals)?;
        Ok(true)
    }

    /// Finish a held-row load.
    fn poll_held_load(&mut self, cx: &mut Context<'_>) -> Result<bool, ActorError> {
        let Some(Poll::Ready(result)) = self
            .releases
            .loads
            .step()
            .map(|load| Pin::new(load).poll(cx))
        else {
            return Ok(false);
        };
        self.releases.loads.complete(result, self.now)?;
        Ok(true)
    }

    fn poll_pending(&mut self, cx: &mut Context<'_>) -> Result<bool, ActorError> {
        let Some(mut pending) = self.pending.take() else {
            return Ok(false);
        };
        let changed = match &mut pending {
            Pending::Retention(work) => match Pin::new(work).poll(cx) {
                Poll::Pending => false,
                Poll::Ready(result) => {
                    self.foreground_turn_due = true;
                    self.retention
                        .complete_turn(result?, self.now, &mut self.proposals);
                    true
                }
            },
            Pending::IdentityRetention(work) => match Pin::new(work).poll(cx) {
                Poll::Pending => false,
                Poll::Ready(result) => {
                    self.foreground_turn_due = true;
                    self.retention
                        .complete_identities(result?, self.now, &mut self.proposals);
                    true
                }
            },
            Pending::Ready(_) => false,
            Pending::Propose(work) => match Pin::new(work).poll(cx) {
                Poll::Pending => false,
                Poll::Ready(result) => {
                    crate::profiling::finish(
                        crate::profiling::Stage::LocalPropose,
                        self.started.propose.take(),
                    );
                    self.complete_proposal(result?)?;
                    true
                }
            },
            Pending::Admit(work) => match Pin::new(work).poll(cx) {
                Poll::Pending => false,
                Poll::Ready(result) => {
                    self.complete_admission(result?)?;
                    true
                }
            },
            Pending::Apply(work) => match Pin::new(work).poll(cx) {
                Poll::Pending => false,
                Poll::Ready(result) => {
                    crate::profiling::finish(
                        crate::profiling::Stage::LocalApply,
                        self.started.apply.take(),
                    );
                    self.driver.apply_through(result?.committed())?;
                    true
                }
            },
        };
        if !changed {
            self.pending = Some(pending);
        }
        Ok(changed)
    }

    fn complete_admission(&mut self, admitted: AdmittedAppend) -> Result<(), ActorError> {
        crate::profiling::finish(
            crate::profiling::Stage::LocalAdmit,
            self.started.admit.take(),
        );
        let (ticket, buffer, persistence) = admitted.into_parts();
        let live = self
            .live
            .back_mut()
            .ok_or_else(|| ActorError::history(HistoryReason::ProposalWindow))?;
        if live.through.op != ticket.through() || live.buffer.is_some() {
            return Err(ActorError::history(HistoryReason::ProposalWindow));
        }
        live.buffer = Some(buffer);
        live.reply.admitted();
        self.durability
            .writes
            .push_back((persistence, crate::profiling::start()));
        Ok(())
    }

    fn complete_proposal(&mut self, proposal: ProposalValidation) -> Result<(), ActorError> {
        let reply = self
            .proposals
            .validated()
            .ok_or_else(|| ActorError::history(HistoryReason::ProposalWindow))?;
        match proposal {
            ProposalValidation::Deferred {
                validation,
                reason,
                buffer,
            } => {
                if self.closing || reply.fenced() {
                    reply.finish(buffer, ProposalOutcome::NotAdmitted);
                } else {
                    self.proposals.defer(
                        super::Submission { buffer, reply },
                        super::ProposalWait { validation, reason },
                    );
                }
            }
            ProposalValidation::Rejected { reason, buffer } => {
                if reply.is_maintenance() {
                    self.releases.back_off(self.now, true);
                }
                reply.finish(buffer, ProposalOutcome::Invalid(reason));
            }
            ProposalValidation::Resolved {
                validation,
                through,
                buffer,
            } => {
                self.complete_resolved(super::Submission { buffer, reply }, validation, through)?;
            }
            ProposalValidation::Ready(validated) if self.closing || reply.fenced() => {
                reply.finish(validated.into_buffer().into(), ProposalOutcome::NotAdmitted);
            }
            ProposalValidation::Ready(validated) => {
                let ticket = self
                    .driver
                    .prepare_validated(validated.validation(), validated.prepared())?;
                self.live.push_back(Live {
                    through: self.driver.snapshot().accepted,
                    reply,
                    buffer: None,
                });
                self.admit_ready(ticket, validated)?;
            }
        }
        Ok(())
    }

    /// A query or retry resolved to an earlier write: answer once that write
    /// applied, or wait for it. A stale validation asks again.
    fn complete_resolved(
        &mut self,
        super::Submission { buffer, reply }: super::Submission,
        validation: ozzy_replication::driver::ValidationTicket,
        through: ozzy_replication::Prefix,
    ) -> Result<(), ActorError> {
        let current = self.driver.begin_validation()?;
        if current != validation {
            if self.closing || reply.fenced() {
                reply.finish(buffer, ProposalOutcome::NotAdmitted);
            } else {
                self.proposals.requeue(super::Submission { buffer, reply });
            }
        } else if through.op <= current.applied().op {
            // A confirmed query or retry must not wait behind a newer
            // live append whose storage work is still pending.
            reply.finish(
                buffer,
                ProposalOutcome::Committed {
                    scope: current.scope(),
                    through,
                },
            );
        } else {
            self.live.push_back(Live {
                through,
                reply,
                buffer: Some(buffer.0),
            });
        }
        Ok(())
    }

    pub(super) fn admit_ready(
        &mut self,
        ticket: WriteTicket,
        validated: ValidatedAppend,
    ) -> Result<bool, ActorError> {
        match self.journal.admit_append(ticket, validated) {
            Ok(completion) => {
                self.pending = Some(Pending::Admit(completion));
                self.started.admit = crate::profiling::start();
                Ok(true)
            }
            Err(rejected) if rejected.reason == crate::replica_journal::SubmitError::Full => {
                self.pending = Some(Pending::Ready(Box::new((ticket, rejected.value))));
                Ok(false)
            }
            Err(rejected) => Err(rejected.reason.into()),
        }
    }
}
