//! Fresh-quorum admission for a fixed voter that lost its previous state.
//!
//! Recovery never contributes its own vote. Only normal replicas answer; the
//! highest observed view's primary supplies the complete accepted history.
//! Descriptors are not proof of retained bytes, completed I/O, or application
//! recovery. The adapter authenticates peers and pins the exact selected source.

mod offer;
mod transfer;

use ozzy_proto::{NodeId, RequestId};

use crate::{
    Configuration, JournalGeneration, LogSource, NormalReplica, PipelineLimits, Prefix,
    ReplicationError, Scope, Status, VoterIndex, VoterSet, Voters,
};

/// Primary's immutable full-log snapshot for one recovery nonce.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryLog {
    /// Pinned source writer incarnation, never mixed with a replacement writer.
    pub generation: JournalGeneration,
    /// Complete accepted prefix, including unsynced or uncommitted prepares.
    /// An active primary's offer to a voter ends at its commit instead; see
    /// [`RecoveryResponse::for_voter`].
    pub accepted: Prefix,
    /// Known commit floor in this snapshot, not a truncation boundary.
    pub committed: Prefix,
    /// Canonical state and retained-chain anchor when older operations expired.
    pub checkpoint: Option<CheckpointAnchor>,
}

impl RecoveryLog {
    /// Validate coordinates; the log itself requires its transfer.
    pub(crate) fn validate(self) -> Result<(), RecoveryError> {
        if self.generation.0 == 0
            || !crate::view_change::valid_prefix(self.accepted)
            || !crate::view_change::valid_prefix(self.committed)
            || self.committed.op > self.accepted.op
            || (self.committed.op == self.accepted.op && self.committed != self.accepted)
        {
            return Err(RecoveryError::InvalidResponse);
        }
        self.checkpoint
            .map_or(Ok(()), |anchor| anchor.validate(self.committed))
    }
}

/// Exact pinned checkpoint and the predecessor of required retained operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointAnchor {
    /// Hash anchor before the first retained operation, possibly before state.
    pub predecessor: Prefix,
    /// Original confirmed operation prefix represented by canonical state.
    pub position: Prefix,
    /// Exact canonical state schema digest.
    pub schema: crate::Digest,
    /// Integrity digest over all checkpoint state bytes.
    pub state_digest: crate::Digest,
    /// Bounded logical state size, independently checked by the storage adapter.
    pub state_bytes: u64,
    /// Maximum bytes in each immutable source chunk.
    pub chunk_bytes: u32,
}

impl CheckpointAnchor {
    /// Validate coordinates; bytes and canonical state require separate checks.
    pub fn validate(self, committed: Prefix) -> Result<(), RecoveryError> {
        if !crate::view_change::valid_prefix(self.predecessor)
            || !crate::view_change::valid_prefix(self.position)
            || self.position.op.0 == 0
            || self.predecessor.op > self.position.op
            || self.position.op > committed.op
            || (self.predecessor.op == self.position.op && self.predecessor != self.position)
            || (self.position.op == committed.op && self.position != committed)
            || self.schema == crate::Digest::ZERO
            || self.state_digest == crate::Digest::ZERO
            || self.state_bytes == 0
            || self.chunk_bytes == 0
        {
            return Err(RecoveryError::InvalidResponse);
        }
        Ok(())
    }
}

/// Fresh response from an authenticated normal replica, not a durable vote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryResponse {
    /// Exact configuration and responder's normal view.
    pub scope: Scope,
    /// Globally fresh request nonce echoed unchanged across retransmissions.
    pub nonce: RequestId,
    /// Present exactly when the responder is primary in `scope.view`.
    pub primary: Option<RecoveryLog>,
}

impl RecoveryResponse {
    /// Whether the primary that sent `previous` restarted since, resumed its
    /// view, and sent this one as a new writer. It then holds at least the log
    /// it named before. Both answer the same fresh nonce, so either is
    /// evidence, but only the new writer still serves its log.
    fn resumes(&self, previous: &Self) -> bool {
        let (Some(log), Some(before)) = (self.primary, previous.primary) else {
            return false;
        };
        log.generation != before.generation
            && (log.accepted == before.accepted || log.accepted.op > before.accepted.op)
    }
}

impl NormalReplica {
    /// Capture a recovery response without adding I/O to normal commit.
    ///
    /// The adapter pins this exact accepted prefix, including in-flight writes,
    /// before offering its bytes. An unsent candidate may be refreshed before
    /// pin admission. Once pinning starts, retain/retransmit that exact response
    /// for this nonce. A durable-prefix-only snapshot is unsafe: an earlier ACK
    /// from the lost voter may still commit an unsynced accepted operation.
    pub fn recovery_response(&self, nonce: RequestId) -> Result<RecoveryResponse, RecoveryError> {
        let snapshot = self.snapshot();
        if snapshot.status != Status::Normal || !snapshot.ready_for_appends {
            return Err(RecoveryError::NotReady);
        }
        if nonce.as_bytes() == &[0; 16] {
            return Err(RecoveryError::InvalidIdentity);
        }
        let (_, local) = self.driver_identity();
        Ok(RecoveryResponse {
            scope: snapshot.scope,
            nonce,
            primary: (local == VoterIndex::primary(snapshot.scope.view)).then_some(RecoveryLog {
                generation: snapshot.journal.generation,
                accepted: snapshot.accepted,
                committed: snapshot.committed,
                checkpoint: None,
            }),
        })
    }
}

/// Quorum-authorized full-history transfer. No voting or storage-completion proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryTicket {
    checkpoint: Option<CheckpointAnchor>,
    local: NodeId,
    generation: JournalGeneration,
    nonce: RequestId,
    scope: Scope,
    source: LogSource,
    committed: Prefix,
    voters: VoterSet,
    expansion: bool,
}

impl RecoveryTicket {
    /// Pinned state/retained-chain source authorized by the recovery quorum.
    pub const fn checkpoint(self) -> Option<CheckpointAnchor> {
        self.checkpoint
    }

    /// Existing fixed voter being recovered, never a new membership entry.
    pub const fn local(self) -> NodeId {
        self.local
    }
    /// Fresh replacement writer incarnation; binds every completion.
    pub const fn generation(self) -> JournalGeneration {
        self.generation
    }
    /// Recovery attempt identity, independent of transient transport sessions.
    pub const fn nonce(self) -> RequestId {
        self.nonce
    }
    /// Highest observed view, with a matching normal primary response.
    pub const fn scope(self) -> Scope {
        self.scope
    }
    /// Complete immutable accepted lineage to transfer, not only committed data.
    pub const fn source(self) -> LogSource {
        self.source
    }
    /// Application state must be rebuilt through this exact snapshot commit floor.
    pub const fn committed(self) -> Prefix {
        self.committed
    }
    /// Configured response participants. Never contains the recovering voter.
    pub const fn voter_mask(self) -> u8 {
        self.voters.mask()
    }
    /// A newcomer's transfer, authorized by the expansion view's primary
    /// alone; see [`Recovery::allow_expansion`].
    pub const fn expansion(self) -> bool {
        self.expansion
    }
}

/// Bounded nonvoting recovery role. Owns no normal or view-change voting state.
#[derive(Debug)]
pub struct Recovery {
    configuration: Configuration,
    local: VoterIndex,
    /// Writer of the replacement store.
    generation: JournalGeneration,
    nonce: RequestId,
    /// Highest view that any response or observation showed. A transfer of a
    /// lower one is stale.
    view: u64,
    limits: PipelineLimits,
    /// Latest answer of each voter. The own slot stays empty.
    responses: Voters<Option<RecoveryResponse>>,
    pending: Option<Transfer>,
    /// The evidence went into a fenced restart. Nothing more is accepted.
    completed: bool,
    /// Conflicting answers or a storage error ended this attempt. The next one
    /// needs a fresh nonce.
    faulted: bool,
    /// The expansion view of a newcomer's group: its primary's response
    /// alone authorizes a transfer there.
    expansion: Option<u64>,
}

/// The one transfer under way, and how much of it is validated.
#[derive(Debug, Clone, Copy)]
struct Transfer {
    ticket: RecoveryTicket,
    /// End of the validated chain. It starts at genesis, or at the predecessor
    /// of the checkpoint's position.
    through: Prefix,
    /// No operation is validated before this. True from the start without a
    /// checkpoint.
    checkpoint_ready: bool,
}

impl Recovery {
    /// Start explicit lost-state recovery under an externally trusted configuration.
    /// `nonce` and `generation` must be globally fresh, including after process
    /// restart. The caller must not have another live incarnation of this voter.
    pub fn new(
        configuration: Configuration,
        local: NodeId,
        generation: JournalGeneration,
        nonce: RequestId,
        limits: PipelineLimits,
    ) -> Result<Self, RecoveryError> {
        let local = configuration.voter_index(local)?;
        if generation.0 == 0 || nonce.as_bytes() == &[0; 16] {
            return Err(RecoveryError::InvalidIdentity);
        }
        if limits.max_operations == 0 || limits.max_body_bytes == 0 {
            return Err(ReplicationError::InvalidLimits.into());
        }
        Ok(Self {
            configuration,
            local,
            generation,
            nonce,
            view: 0,
            limits,
            responses: Voters::splat(None),
            pending: None,
            completed: false,
            faulted: false,
            expansion: None,
        })
    }

    /// Let a newcomer of an expansion, a copy that never voted in this group,
    /// begin its transfer on the response of `view`'s primary alone when no
    /// response or observation shows a later view. `view` is the expansion
    /// view: the source of the expansion leads it and no other copy votes in
    /// it. Every later view needs the source, or a newcomer that already
    /// voted, so that primary's accepted history is then complete.
    ///
    /// The caller asserts that this copy never voted in the group.
    pub const fn allow_expansion(&mut self, view: u64) {
        self.expansion = Some(view);
    }

    /// The expansion view `allow_expansion` named, for the next attempt.
    pub const fn expansion(&self) -> Option<u64> {
        self.expansion
    }

    /// Record one authenticated normal response. Duplicate replies count once.
    /// The answer of a primary that resumed its view replaces its earlier one.
    pub fn receive(
        &mut self,
        from: NodeId,
        response: RecoveryResponse,
    ) -> Result<(), RecoveryError> {
        self.require_active()?;
        let voter = self.configuration.voter_index(from)?;
        if voter == self.local {
            return Err(RecoveryError::SelfResponse);
        }
        if response.nonce != self.nonce {
            return Err(RecoveryError::StaleNonce);
        }
        if response.scope
            != (Scope {
                view: response.scope.view,
                ..self.configuration.scope()
            })
        {
            return Err(ReplicationError::ScopeMismatch.into());
        }
        if response.primary.is_some() != (from == self.configuration.primary(response.scope.view)) {
            return Err(RecoveryError::InvalidResponse);
        }
        if let Some(log) = response.primary {
            log.validate()?;
        }
        if let Some(previous) = self.responses[voter] {
            if response.scope.view < previous.scope.view {
                return Ok(());
            }
            if response.scope.view == previous.scope.view
                && response != previous
                && !response.resumes(&previous)
            {
                self.faulted = true;
                return Err(RecoveryError::ConflictingResponse);
            }
        }
        self.view = self.view.max(response.scope.view);
        self.responses[voter] = Some(response);
        Ok(())
    }

    /// Observe configured peer authority outside the recovery response exchange.
    /// A higher election/normal view supersedes pending recovery but grants no
    /// vote. Drain/settle its worker action, then start a fresh nonce-scoped
    /// recovery attempt. A timeout alone must not invent higher-view evidence.
    pub fn observe_view(&mut self, from: NodeId, scope: Scope) -> Result<(), RecoveryError> {
        self.require_active()?;
        if self.configuration.voter_index(from)? == self.local {
            return Err(RecoveryError::SelfResponse);
        }
        if scope
            != (Scope {
                view: scope.view,
                ..self.configuration.scope()
            })
        {
            return Err(ReplicationError::ScopeMismatch.into());
        }
        self.view = self.view.max(scope.view);
        Ok(())
    }

    /// Freeze the highest-view primary's source after two distinct other
    /// responses, or a newcomer's after that primary's alone in the
    /// expansion view.
    /// Older-view normal responses with this fresh nonce may witness the quorum.
    pub fn begin_transfer(&mut self) -> Result<RecoveryTicket, RecoveryError> {
        self.require_active()?;
        if self.pending.is_some() {
            return Err(RecoveryError::TransferPending);
        }
        let voters: VoterSet = self
            .responses
            .iter()
            .filter_map(|(voter, response)| response.is_some().then_some(voter))
            .collect();
        let alone = self.expansion == Some(self.view) && voters.len() == 1;
        if voters.len() < 2 && !alone {
            return Err(RecoveryError::QuorumMissing);
        }
        let primary = VoterIndex::primary(self.view);
        let response = self.responses[primary]
            .filter(|response| response.scope.view == self.view)
            .ok_or(RecoveryError::PrimaryMissing)?;
        let log = response.primary.ok_or(RecoveryError::PrimaryMissing)?;
        if log.generation == self.generation {
            return Err(RecoveryError::InvalidIdentity);
        }
        let ticket = RecoveryTicket {
            checkpoint: log.checkpoint,
            local: self.configuration.voter(self.local),
            generation: self.generation,
            nonce: self.nonce,
            scope: response.scope,
            source: LogSource {
                voter: self.configuration.voter(primary),
                generation: log.generation,
                accepted: log.accepted,
            },
            committed: log.committed,
            voters,
            expansion: alone,
        };
        self.pending = Some(Transfer {
            ticket,
            through: log
                .checkpoint
                .map_or(Prefix::GENESIS, |anchor| anchor.predecessor),
            checkpoint_ready: log.checkpoint.is_none(),
        });
        Ok(ticket)
    }

    fn require_active(&self) -> Result<(), RecoveryError> {
        if self.faulted {
            Err(RecoveryError::Faulted)
        } else if self.completed {
            Err(RecoveryError::Completed)
        } else {
            Ok(())
        }
    }
}

/// Rejected recovery evidence. No error grants a vote or replaces valid history.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RecoveryError {
    /// Existing configuration, membership, or bounds validation failed.
    #[error(transparent)]
    Replication(#[from] ReplicationError),
    /// Nonces and replacement writer incarnations must be nonzero and fresh.
    #[error("invalid recovery identity")]
    InvalidIdentity,
    /// Only an activated normal replica may respond to recovery.
    #[error("replica is not ready to answer recovery")]
    NotReady,
    /// Lost state cannot contribute evidence about its own past votes.
    #[error("recovering replica cannot count itself")]
    SelfResponse,
    /// Response belongs to another recovery attempt.
    #[error("stale recovery nonce")]
    StaleNonce,
    /// Invalid role, source incarnation, or prefix coordinates.
    #[error("invalid recovery response")]
    InvalidResponse,
    /// Same writer changed a frozen response within one view and nonce, or a
    /// new writer of that view lacks a part of the log.
    #[error("conflicting recovery response")]
    ConflictingResponse,
    /// Two distinct other normal replicas have not responded.
    #[error("recovery quorum missing")]
    QuorumMissing,
    /// No response from the primary of the highest observed view.
    #[error("recovery primary missing")]
    PrimaryMissing,
    /// Previous transfer must settle before another can be admitted.
    #[error("recovery transfer already pending")]
    TransferPending,
    /// Callback or chunk belongs to another writer, nonce, source, or attempt.
    #[error("stale recovery transfer")]
    StaleTransfer,
    /// A newer configured view superseded this transfer's recovery authority.
    #[error("recovery view superseded")]
    StaleView,
    /// The entire selected full-WAL chain has not been validated.
    #[error("recovery history missing")]
    HistoryMissing,
    /// Actual durable publication does not cover the selected accepted prefix.
    #[error("recovery storage publication pending")]
    StoragePending,
    /// Canonical committed state has not been rebuilt at the selected commit floor.
    #[error("recovery application validation pending")]
    ApplicationPending,
    /// Recovery evidence has already been consumed by a fenced restart handoff.
    #[error("recovery already completed")]
    Completed,
    /// Conflicting evidence or uncertain publication requires a new recovery attempt.
    #[error("recovery faulted")]
    Faulted,
}
