//! Recovery source ownership, independent of election/replay pins.

use ozzy_proto::NodeId;
use ozzy_replication::LogSource;
use ozzy_replication::recovery::RecoveryResponse;
use ozzy_replication::wire::{CheckpointRequest, FetchOps};

use super::commands::Gate;
use super::shard::{jobs, work};
use super::{
    AppendBuffer, FetchedHistory, JournalCompletion, Rejected, ReplicaJournal, SubmitError,
};

/// Exact donor snapshot retained on an owner for one voter that recovers or
/// fell behind.
///
/// Explicitly release after transfer or abandonment. Dropping a completion does
/// not release the pin; retrying the same request recovers this token. A durable
/// view change invalidates all recovery pins. This token is not a normal vote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PinnedRecovery {
    pub(super) requester: NodeId,
    pub(super) response: RecoveryResponse,
    pub(super) donor: NodeId,
    /// The primary log the response names, fixed when the pin was taken.
    pub(super) source: LogSource,
}

impl PinnedRecovery {
    /// Configured recovering voter, distinct from this donor.
    pub const fn requester(self) -> NodeId {
        self.requester
    }

    /// Immutable nonce/view-scoped response whose history is retained.
    pub const fn response(self) -> RecoveryResponse {
        self.response
    }

    /// Exact source for independently correlated `FETCH_OPS` exchanges.
    pub const fn source(self) -> LogSource {
        self.source
    }
}

impl ReplicaJournal {
    /// Queue synchronization and capture of a primary's exact accepted snapshot.
    ///
    /// Obtain `response` from the normal core before submitting. The owner must
    /// have installed its view, but need not have activated it. Its writes must
    /// already be submitted, but later writes need not be stopped.
    /// The owner synchronizes its submitted prefix and pins only the requested
    /// export range. Completion supplies no normal sync/quorum evidence. Recheck
    /// the live role/view before advertising it. One pin per other voter is held;
    /// changing an occupied slot requires an exact release first.
    pub fn pin_recovery(
        &mut self,
        requester: NodeId,
        response: RecoveryResponse,
    ) -> Result<JournalCompletion<PinnedRecovery>, SubmitError> {
        self.command(Gate::Settled, async move |state, done, _| {
            done.finish_read(state.owner.pin_recovery(requester, response).await)
        })
    }

    /// Retire only the matching donor nonce/view/source, never a newer pin.
    pub fn release_recovery(
        &mut self,
        pin: PinnedRecovery,
    ) -> Result<JournalCompletion<PinnedRecovery>, SubmitError> {
        self.command(Gate::Free, async move |state, done, _| {
            done.finish_read(state.owner.release_recovery(pin))
        })
    }

    /// Read one bounded chunk from an exact retained donor pin into a leased arena.
    /// New link request IDs are allowed; source, scope, and pin ownership must match.
    #[expect(
        clippy::result_large_err,
        reason = "return the leased arena on backpressure"
    )]
    pub fn fetch_recovery(
        &mut self,
        pin: PinnedRecovery,
        request: FetchOps,
        buffer: AppendBuffer,
    ) -> Result<JournalCompletion<FetchedHistory>, Rejected<AppendBuffer>> {
        self.submit(
            buffer,
            |_| Gate::Free,
            async move |state, (buffer, done), _| {
                let prepared = state.owner.prepare_recovery_read(pin, request, buffer);
                work::detach(prepared, done, jobs::donation)
            },
        )
    }
}

/// One bounded, source-bound checkpoint chunk supplied by a retained donor.
#[derive(Debug)]
pub struct RecoveryCheckpointRead {
    /// Exact request echoed to the receiver.
    pub request: CheckpointRequest,
    /// Verified immutable state bytes, bounded by the request.
    pub bytes: bytes::Bytes,
}

impl ReplicaJournal {
    /// Queue one detached chunk read of at most `maximum` bytes from an exact
    /// recovery checkpoint pin.
    pub fn fetch_checkpoint(
        &mut self,
        pin: PinnedRecovery,
        request: CheckpointRequest,
        maximum: usize,
    ) -> Result<JournalCompletion<RecoveryCheckpointRead>, SubmitError> {
        self.command(Gate::Free, async move |state, done, _| {
            let prepared = state.owner.prepare_checkpoint_read(pin, request, maximum);
            work::detach(prepared, done, jobs::checkpoint)
        })
    }
}
