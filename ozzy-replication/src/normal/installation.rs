//! Selected-history installation into a fenced normal core. Only
//! `InstallingView` activates the result.

use super::{NormalReplica, Status};
use crate::lineage::ExpectedLog;
use crate::{OpNumber, Prefix, PreparedOperation, ReplicationError, Voters};
use ozzy_journal::progress::JournalProgress;

impl NormalReplica {
    pub(crate) fn validate_install_chunk(
        &self,
        expected: &ExpectedLog,
        previous: Prefix,
        operations: &[PreparedOperation],
    ) -> Result<(Prefix, usize), ReplicationError> {
        if self.status != Status::Fenced {
            return Err(ReplicationError::NotNormal);
        }
        expected.follow(self.limits, previous, operations)
    }

    /// Prepare private post-install state without exposing durability or votes.
    /// Reuses the original preallocated descriptor ring. Only `InstallingView` can
    /// activate it after exact publication and application completion.
    pub(crate) fn stage_install(
        mut self,
        ticket: &crate::InstallTicket,
        operations: &[PreparedOperation],
        start: crate::StartView,
        body_bytes: usize,
    ) -> Self {
        self.operations.clear();
        self.operations.extend(operations);
        self.body_bytes = body_bytes;
        self.configuration.scope = ticket.scope();
        self.journal = JournalProgress::recover(ticket.generation(), ticket.accepted().op);
        self.accepted = ticket.accepted();
        self.committed = ticket.committed();
        self.applied = ticket.committed();
        self.retained_base = ticket.committed();
        self.known_commit = ticket.committed().op;
        self.acknowledged = Voters::splat(OpNumber(0));
        self.activation_tail = ticket.accepted().op;
        self.installed_view = Some(start);
        self.resume.rejoined = ticket.rejoins();
        self.resume.backup_seen = false;
        self.announced = None;
        self.journal_tail = None;
        self
    }

    pub(crate) fn retain_installed_tail_on_disk(&mut self) {
        debug_assert!(self.operations.is_empty());
        self.journal_tail = (self.accepted.op > self.applied.op).then_some(self.accepted);
    }

    pub(crate) fn activate_installed(&mut self) {
        debug_assert_eq!(self.status, Status::Fenced);
        self.status = Status::Normal;
    }
}
