//! What a recovery attempt fetches next from its donors, and the paced
//! metadata, operation and checkpoint requests that carry it.

use super::{Pending, RecoveryActor};
use crate::replica_actor::fetching::Repeated;
use crate::replica_actor::voter_slot;
use crate::replica_actor::{ActorError, Duration, Prefix, SendClass, wire};
use crate::replica_journal::{RecoveryPlan, RecoveryStorage};
use ozzy_replication::recovery::RecoveryTicket;
use ozzy_replication::wire::FetchOps;

impl<J: RecoveryStorage> RecoveryActor<J> {
    /// Fetch the checkpoint, then operations after `staged`, and finish
    /// once the plan's history is staged.
    pub(super) fn transfer(
        &mut self,
        ticket: &RecoveryTicket,
        staged: Prefix,
        now: Duration,
    ) -> Result<(), ActorError> {
        if let Some(checkpoint) = &mut self.checkpoint {
            let due = checkpoint.due(now, self.timing, || self.ids.request())?;
            return match due {
                Some(request) => {
                    self.link
                        .ask_checkpoint(self.configuration, self.local, &self.config, request)
                }
                None => Ok(()),
            };
        }
        if matches!(self.plan, RecoveryPlan::Repair(None))
            || (self.plan == RecoveryPlan::Full && staged == ticket.source().accepted)
        {
            self.pending = Some(Pending::Finish(self.journal.finish_recovery(*ticket)?));
            return Ok(());
        }
        if self.fetch.is_none() {
            let max_operations = match self.plan {
                RecoveryPlan::Repair(Some(range)) => self
                    .config
                    .transfer
                    .max_operations
                    .min((range.through.op_number - range.after.op_number) as usize)
                    as u32,
                _ => self.config.transfer.max_operations as u32,
            };
            let request = FetchOps {
                scope: ticket.scope(),
                request_id: self.ids.request()?,
                source: ticket.source(),
                predecessor: staged,
                max_operations,
                max_body_bytes: self.config.transfer.max_body_bytes as u32,
            };
            self.fetch = Some(Repeated::new(request, self.timing));
        }
        self.request_chunk(now)
    }

    pub(super) fn request_quorum(&mut self, now: Duration) -> Result<(), ActorError> {
        for index in 0..3 {
            let to = self.configuration.voters()[index];
            if to == self.local
                || self.link.bindings[index].is_none()
                || self.replies[index] == Some(self.scope.view)
            {
                continue;
            }
            let Some(request) = self.requests[index].due(now, self.timing) else {
                continue;
            };
            let encoded = wire::encode_recovery(
                self.local,
                self.config.sessions[index],
                request,
                &mut self.link.metadata,
                self.link.wire_limits,
            )?;
            self.link.offer_control(to, SendClass::Control, encoded)?;
        }
        Ok(())
    }

    fn request_chunk(&mut self, now: Duration) -> Result<(), ActorError> {
        let Some(request) = self
            .fetch
            .as_mut()
            .and_then(|fetch| fetch.due(now, self.timing))
        else {
            return Ok(());
        };
        let index = voter_slot(self.configuration, request.source.voter)
            .ok_or(ozzy_replication::recovery::RecoveryError::InvalidResponse)?;
        if self.link.bindings[index].is_none() {
            return Ok(());
        }
        let encoded = wire::encode_fetch(
            self.local,
            self.config.sessions[index],
            request,
            &mut self.link.metadata,
            self.link.wire_limits,
        )?;
        self.link
            .offer_control(request.source.voter, SendClass::Data, encoded)
    }
}
