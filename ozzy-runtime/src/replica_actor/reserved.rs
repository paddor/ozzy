//! Proposal arenas a partition sets aside at startup and makes on demand.

use super::ActorError;
use crate::replica_journal::{ProposalBuffer, ReplicaJournal, ReservedArenas};
use ozzy_replication::PipelineLimits;

/// Arenas of one actor for a service that rarely needs them all. An arena
/// takes memory from its first use on, and is there whenever it is needed.
#[derive(Debug)]
pub struct ProposalArenas {
    reserved: ReservedArenas,
    /// What one proposal of the actor may hold.
    maximum: PipelineLimits,
}

impl ProposalArenas {
    pub(super) fn reserve(
        journal: &ReplicaJournal,
        count: usize,
        maximum: PipelineLimits,
    ) -> Result<Self, ActorError> {
        Ok(Self {
            reserved: journal.reserve_append_buffers(count)?,
            maximum,
        })
    }

    /// Arenas not made yet.
    pub(super) fn available(&self) -> usize {
        self.reserved.available()
    }

    /// Whether an arena of `limits` holds something and fits the actor.
    pub(super) fn fits(&self, limits: PipelineLimits) -> bool {
        let pool = self.reserved.limits();
        limits.max_operations > 0
            && limits.max_body_bytes > 0
            && limits.max_operations <= self.maximum.max_operations.min(pool.max_operations)
            && limits.max_body_bytes <= self.maximum.max_body_bytes.min(pool.max_body_bytes)
    }

    /// Make one arena of `limits`, for reuse through proposal completions.
    /// `None` when all are made, or none may be that large.
    pub(super) fn lease(&mut self, limits: PipelineLimits) -> Option<ProposalBuffer> {
        if !self.fits(limits) {
            return None;
        }
        self.reserved.lease(limits).map(ProposalBuffer)
    }
}
