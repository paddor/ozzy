//! The proposal that creates a partition, and the one for each retention
//! policy the catalog gives it later.

use super::failure;
use crate::{PartitionJournal, StartupError, actors::prepare_partition};
use ozzy_runtime::{
    replica_actor::{PendingProposal, ProposalOutcome, ProposalReply, ProposalSubmitter},
    replica_journal::ProposalBuffer,
};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

/// Proposes a partition as its broker knows it. Only the leader does so, and
/// a proposal the partition already follows changes nothing.
pub(super) struct Bootstrap {
    submitter: ProposalSubmitter,
    buffer: Option<ProposalBuffer>,
    pending: Option<Pin<Box<PendingProposal>>>,
    /// A proposal of this broker was confirmed: the partition exists.
    created: bool,
    /// The partition follows what this broker knows of it.
    done: bool,
    /// The catalog may give the partition another policy, so the buffer
    /// stays.
    lasting: bool,
    /// What to propose from now on.
    changed: Option<Box<PartitionJournal>>,
}

impl Bootstrap {
    /// The bootstrap of `plan`'s partition, with its proposal in `buffer`
    /// not yet submitted.
    pub(super) fn new(
        plan: &PartitionJournal,
        submitter: ProposalSubmitter,
        buffer: ProposalBuffer,
    ) -> Self {
        Self {
            submitter,
            buffer: Some(buffer),
            pending: None,
            created: false,
            done: false,
            lasting: plan.placement.retention_revision.is_some(),
            changed: None,
        }
    }

    /// Whether this broker saw the partition created.
    pub(super) const fn created(&self) -> bool {
        self.created
    }

    /// Whether a proposal is under way or still to make.
    pub(super) const fn wanted(&self) -> bool {
        !self.done
    }

    /// Propose the partition as `plan` has it now.
    pub(super) fn change(&mut self, plan: PartitionJournal) {
        self.changed = Some(Box::new(plan));
        self.done = false;
    }

    /// Take the answer of the proposal under way, then make the one that is
    /// left while this broker `leads`. Call it after each visit of the
    /// partition: that is when either changes.
    pub(super) fn poll(&mut self, cx: &mut Context<'_>, leads: bool) -> Result<(), StartupError> {
        loop {
            if let Some(pending) = &mut self.pending {
                let Poll::Ready(result) = pending.as_mut().poll(cx) else {
                    return Ok(());
                };
                self.pending = None;
                self.answered(result.map_err(failure)?)?;
            }
            if self.done || !leads {
                return Ok(());
            }
            let Some(mut buffer) = self.buffer.take() else {
                return Ok(());
            };
            if let Some(plan) = self.changed.take() {
                buffer.clear();
                prepare_partition(&mut buffer, plan.cluster, &plan.placement, plan.incarnation)?;
            }
            match self.submitter.try_submit(buffer) {
                // The next round asks for the answer, which registers `cx`.
                Ok(pending) => self.pending = Some(Box::pin(pending)),
                Err(unsubmitted) => {
                    self.buffer = Some(unsubmitted.buffer);
                    return Ok(());
                }
            }
        }
    }

    fn answered(&mut self, mut reply: ProposalReply) -> Result<(), StartupError> {
        match reply.outcome {
            ProposalOutcome::Committed { .. } => {
                self.created = true;
                self.done = self.changed.is_none();
                if self.lasting {
                    reply.buffer.clear();
                    reply.buffer.shrink();
                    self.buffer = Some(reply.buffer);
                }
            }
            ProposalOutcome::Invalid(error) => return Err(failure(error)),
            ProposalOutcome::NotAdmitted | ProposalOutcome::Unknown => {
                self.buffer = Some(reply.buffer);
            }
        }
        Ok(())
    }
}
