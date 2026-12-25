//! Recovery-only ownership of a marker-backed replacement journal.

pub(super) mod driver;
pub use driver::{RecoveryStorage, ShardRecoveringJournal};

use super::{AppendBuffer, InstallationConfig, JournalError};
use ozzy_proto::{NodeId, RequestId};
use ozzy_replication::recovery::{Recovery, RecoveryError, RecoveryTicket};
use ozzy_replication::{
    Configuration, FrozenLog, JournalGeneration, OpNumber, PipelineLimits, Prefix,
    PreparedOperation, RecoveredState,
};

/// Owner-selected transfer: full replacement or missing sealed-file ranges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryPlan {
    /// Fetch and replace the full accepted history from genesis.
    Full,
    /// Restore exact sealed ranges. `None` means all ranges have arrived.
    Repair(Option<ozzy_journal_segment::RepairRange>),
    /// Donor history disagrees with the old range. Abort, reopen full recovery,
    /// and obtain fresh authority; this chunk grants no publication evidence.
    RetryFull,
}

impl RecoveryPlan {
    /// What the next fetched operation follows: the start of the damaged
    /// range, or else `staged`.
    pub(crate) const fn predecessor(self, staged: Prefix) -> Prefix {
        match self {
            Self::Repair(Some(range)) => Prefix {
                op: OpNumber(range.after.op_number),
                digest: range.after.digest,
            },
            Self::Repair(None) | Self::Full | Self::RetryFull => staged,
        }
    }
}

/// Owner-verified staged bytes, not a durable publication or vote.
#[derive(Debug)]
pub struct ReceivedChunk {
    pub(super) ticket: RecoveryTicket,
    pub(super) end: Prefix,
    pub(super) buffer: AppendBuffer,
    pub(super) plan: RecoveryPlan,
}

impl ReceivedChunk {
    /// Remaining transfer, including the next missing range after a repaired file.
    pub const fn plan(&self) -> RecoveryPlan {
        self.plan
    }
    /// Exact recovery attempt to which this chunk belongs.
    pub const fn ticket(&self) -> RecoveryTicket {
        self.ticket
    }
    /// Contiguous staged prefix after this chunk.
    pub const fn end(&self) -> Prefix {
        self.end
    }
    /// All verified descriptors, including committed and current-view operations.
    /// For full replacement, feed to the live recovery core before accepting
    /// completion. Physical repair validates original manifest anchors instead.
    pub fn prepared(&self) -> &[PreparedOperation] {
        &self.buffer.prepared
    }
    /// Return the same leased arena for clearing and reuse.
    pub fn into_buffer(self) -> AppendBuffer {
        self.buffer
    }
}

/// Exact durable replacement plus private semantic replay. Grants no voting authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublishedRecovery {
    pub(super) ticket: RecoveryTicket,
    pub(super) applied: Prefix,
    pub(super) repaired: Option<RecoveredState>,
}

impl PublishedRecovery {
    /// Core-issued attempt authorizing the replacement or physical repair.
    pub const fn ticket(self) -> RecoveryTicket {
        self.ticket
    }
    /// Privately rebuilt committed state, never accepted-only state or consumer processing.
    pub const fn applied(self) -> Prefix {
        self.applied
    }

    /// The state in which the store must reopen: a repair keeps its own, a
    /// replacement has the state of the history it took.
    pub(super) const fn recovered(self) -> RecoveredState {
        if let Some(repaired) = self.repaired {
            return repaired;
        }
        let scope = self.ticket.scope();
        RecoveredState {
            scope,
            log: FrozenLog {
                last_normal_view: scope.view,
                accepted: self.ticket.source().accepted,
                committed: self.applied,
            },
        }
    }
}

/// Nonvoting startup evidence. Never supplies bootstrap or normal-voter authority.
#[derive(Debug)]
pub struct RecoveryStartup {
    pub(super) configuration: Configuration,
    pub(super) local: NodeId,
    pub(super) generation: JournalGeneration,
    /// The view the recovering store last promised, when its metadata says.
    pub(super) promised: Option<u64>,
    /// The expansion view this newcomer may take the source's history in.
    pub(super) expansion: Option<u64>,
}

impl RecoveryStartup {
    /// Let this copy, of a newcomer to an expansion whose group leads its
    /// expansion view `view`, take the source's history on its response
    /// alone. A store that promised a later view may have voted there, so it
    /// recovers as any copy does.
    pub fn join_expansion(&mut self, view: u64) {
        if self.promised.is_some_and(|promised| promised <= view) {
            self.expansion = Some(view);
        }
    }

    /// Whether this copy recovers as a newcomer of an expansion.
    pub const fn newcomer(&self) -> bool {
        self.expansion.is_some()
    }
    /// Exact configuration bound to the on-disk recovery marker.
    pub const fn configuration(&self) -> Configuration {
        self.configuration
    }
    /// Configured voter whose missing history is being replaced.
    pub const fn local(&self) -> NodeId {
        self.local
    }
    /// Fresh identity for this owner, its arenas, and the recovery attempt.
    pub const fn generation(&self) -> JournalGeneration {
        self.generation
    }
    /// Start nonvoting recovery with a fresh, nonzero attempt nonce.
    pub fn into_recovery(
        self,
        nonce: RequestId,
        limits: PipelineLimits,
    ) -> Result<Recovery, RecoveryError> {
        let mut recovery = Recovery::new(
            self.configuration,
            self.local,
            self.generation,
            nonce,
            limits,
        )?;
        if let Some(view) = self.expansion {
            recovery.allow_expansion(view);
        }
        Ok(recovery)
    }
}

/// Private checkpoint byte progress, granting no voting or publication authority.
#[derive(Debug, Clone, Copy)]
pub struct CheckpointProgress {
    /// Next expected logical state byte.
    pub through: u64,
    /// Exact canonical revision, only after complete validation.
    pub revision: Option<u64>,
}
