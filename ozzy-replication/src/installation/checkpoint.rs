//! Replacing a copy's log by the checkpoint and log of its primary, within
//! their view.
//!
//! The primary retired history that the copy still lacks. The copy lost
//! nothing, so it keeps its promise. Its old log stays selected until the new
//! one is published whole, and an installation that a later view ends leaves
//! it to be reported as before.

use ozzy_proto::NodeId;

use super::stage::{Admitted, Suffix};
use super::{InstallTicket, InstallingView, StartView};
use crate::recovery::RecoveryLog;
use crate::{
    JournalGeneration, LogSource, NormalReplica, Prefix, PromiseTicket, ReplicationError, Status,
    ViewChangeError,
};

/// A role that may stop for a checkpoint of its own view, and what that must
/// preserve.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LaggingCopy {
    /// Its promise and old log.
    promise: PromiseTicket,
    /// Its newest writer incarnation.
    generation: JournalGeneration,
    /// The furthest position it knows in the log of its view: the end of its
    /// own part of that log, or of the log it was told to install.
    reached: Prefix,
    /// Every write it admitted is durable.
    settled: bool,
}

impl LaggingCopy {
    pub(crate) fn following(normal: &NormalReplica) -> Result<Self, ViewChangeError> {
        let snapshot = normal.snapshot();
        match snapshot.status {
            Status::Normal => {}
            Status::Fenced => return Err(ReplicationError::NotNormal.into()),
            Status::Faulted => return Err(ViewChangeError::Faulted),
        }
        Ok(Self {
            promise: PromiseTicket::installed(&snapshot),
            generation: snapshot.journal.generation,
            reached: snapshot.accepted,
            settled: snapshot.journal.durable == snapshot.accepted.op,
        })
    }

    pub(crate) fn installing(installing: &InstallingView) -> Result<Self, ViewChangeError> {
        installing.require_pending()?;
        Ok(Self {
            promise: installing.previous_promise,
            generation: installing.ticket.generation,
            reached: installing.ticket.accepted(),
            settled: true,
        })
    }

    /// Check the log that `from`, the primary of this copy's view, offers it.
    pub(crate) fn admit(
        &self,
        from: NodeId,
        log: &RecoveryLog,
        generation: JournalGeneration,
    ) -> Result<Admitted, ViewChangeError> {
        log.validate().map_err(|_| ViewChangeError::InvalidReport)?;
        if [self.promise.generation(), self.generation, log.generation].contains(&generation) {
            return Err(ViewChangeError::ReusedGeneration);
        }
        let old = self.promise.log();
        // The primary may have counted this copy's vote for everything the
        // copy holds of the view, also for what came after it asked. A log
        // that ends earlier would take that back.
        let anchor = log
            .checkpoint
            .filter(|anchor| old.committed.op < anchor.predecessor.op)
            .filter(|_| self.reached.op <= log.accepted.op)
            .ok_or(ViewChangeError::StaleOffer)?;
        if !self.settled {
            return Err(ViewChangeError::StoragePending);
        }
        // The stream proves the positions after the anchor's predecessor.
        if [anchor.predecessor, log.accepted]
            .iter()
            .any(|known| known.op == self.reached.op && *known != self.reached)
        {
            return Err(ViewChangeError::ConflictingHistory);
        }
        let scope = self.promise.scope();
        Ok(Admitted {
            ticket: InstallTicket {
                scope,
                previous_generation: self.promise.generation(),
                generation,
                source: LogSource {
                    voter: from,
                    generation: log.generation,
                    accepted: log.accepted,
                },
                protected_committed: old.committed,
                retained: anchor.predecessor,
                committed: log.committed,
                anchor: Some(anchor),
                rejoin: false,
                view_tail: true,
            },
            // The view starts here with the offered log. The one that
            // START_VIEW named may end before it.
            start: StartView {
                scope,
                generation: log.generation,
                accepted: log.accepted,
                committed: log.committed,
            },
            promise: self.promise,
            reached: self.reached,
            body_bytes: 0,
        })
    }
}

impl InstallingView {
    /// Stop a running copy for the checkpoint it was `admitted` to install.
    pub(crate) fn replacing(mut normal: NormalReplica, admitted: &Admitted) -> Self {
        normal.fence();
        Self::stage(normal, admitted, Suffix::Streamed)
    }

    /// Install the `admitted` checkpoint instead. The old ticket ends here.
    pub(crate) fn replaced(mut self, admitted: &Admitted) -> Result<Self, ViewChangeError> {
        Ok(Self::stage(self.state.take()?, admitted, Suffix::Streamed))
    }
}
