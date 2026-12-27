//! Source-bound selection lookup and replica history export on the journal owner.

use futures::future::LocalBoxFuture;
use ozzy_replication::wire::{FetchOps, Operation};
use ozzy_replication::{LogSource, OpNumber, Prefix};

use super::commands::Gate;
use super::shard::{jobs, work};
use super::{AppendBuffer, JournalCompletion, Rejected, ReplicaJournal, SubmitError};

/// Result for an exact source/op selection-cache key. No vote or nonexistence proof.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoryPosition {
    /// Frozen voter, writer incarnation, and authoritative tail.
    pub source: LogSource,
    /// Requested operation number.
    pub op: OpNumber,
    /// Exact predecessor of the frozen retained range. Missing older positions
    /// supply no ancestry evidence and must not fault an intact requester.
    pub retained_predecessor: Prefix,
    /// Exact position, or `None` only outside this captured retained range.
    pub position: Option<Prefix>,
}

/// Two exact normal-history lookups, retaining the authority captured before I/O.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplicationPositions {
    /// Physical retained-chain predecessor, not a claim of remote history.
    pub retained_predecessor: Prefix,
    /// Scope, writer generation, and image against which this read was submitted.
    pub ticket: ozzy_replication::driver::ValidationTicket,
    /// Base and receipt positions requested by the protocol actor.
    pub requested: [OpNumber; 2],
    /// Independently read canonical prefixes; missing positions are not evidence.
    pub positions: [Option<Prefix>; 2],
}

impl ReplicationPositions {
    /// Whether this journal's own log is, or continues, that of `source`,
    /// whose end was read second and must be `durable`. A leader that resumes
    /// its view after a clean stop continues the log of its incarnation
    /// before. The digest of the exact end stands for everything up to it, so
    /// the generation proves nothing more. A peer's late message may name an
    /// end that is not here.
    pub(crate) fn cover(&self, source: LogSource, durable: OpNumber) -> bool {
        source.accepted.op <= durable
            && (source.accepted.op < self.retained_predecessor.op
                || self.positions[1] == Some(source.accepted))
    }
}

/// One bounded response retaining its request correlation and leased payload arena.
#[derive(Debug)]
pub struct FetchedHistory {
    pub(super) request: FetchOps,
    pub(super) end: Prefix,
    pub(super) buffer: AppendBuffer,
    pub(super) empty: Option<Empty>,
}

/// Why a response has no operations. It ends at the request's predecessor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Empty {
    /// The next operation needs this many body bytes.
    Budget(usize),
    /// The source starts after this prefix.
    Retired(Prefix),
    /// The shard has no memory for the bodies now, which take this much.
    Memory(usize),
}

impl FetchedHistory {
    pub(super) const fn empty(request: FetchOps, buffer: AppendBuffer, why: Empty) -> Self {
        Self {
            request,
            end: request.predecessor,
            buffer,
            empty: Some(why),
        }
    }

    /// Whether no operations follow.
    pub(crate) const fn is_empty(&self) -> bool {
        self.empty.is_some()
    }

    /// Whether the shard had no memory for the bodies. A read never waits for
    /// some: it could keep this copy from its next view, or from stopping. Ask
    /// again later.
    pub(crate) const fn out_of_memory(&self) -> bool {
        matches!(self.empty, Some(Empty::Memory(_)))
    }

    /// Ends once there was memory for a read that found none. It holds
    /// nothing, so another read may still find it gone.
    pub(crate) fn memory_returned(&self) -> Option<LocalBoxFuture<'static, ()>> {
        let Some(Empty::Memory(bytes)) = self.empty else {
            return None;
        };
        let allocator = self.buffer.allocator()?;
        Some(Box::pin(async move { drop(allocator.arena(bytes).await) }))
    }

    /// The boundary to fetch from instead: the request predecessor is retired
    /// or, for election serving, not in the source. No operations follow.
    pub(crate) const fn retired_predecessor(&self) -> Option<Prefix> {
        match self.empty {
            Some(Empty::Retired(before)) => Some(before),
            _ => None,
        }
    }

    pub(crate) fn shared_bodies(&mut self) -> bytes::Bytes {
        self.buffer.shared_bodies()
    }

    /// Normal replay found a verified next operation larger than current credit.
    /// Such a response has no operations and leaves the end at the predecessor.
    /// It is local backpressure and must never be encoded as an empty OPS packet.
    pub const fn minimum_body_bytes(&self) -> Option<usize> {
        match self.empty {
            Some(Empty::Budget(required)) => Some(required),
            _ => None,
        }
    }

    /// Exact request/session-exchange ID, scope, predecessor, and source echoed by OPS.
    pub const fn request(&self) -> FetchOps {
        self.request
    }

    /// Last complete operation returned. A segment boundary may end a chunk early.
    pub const fn end(&self) -> Prefix {
        self.end
    }

    /// Encode OPS with owner-computed body digests; never rehash payload on the actor.
    pub fn wire_operations(&self) -> impl ExactSizeIterator<Item = Operation<'_>> {
        self.buffer.wire_operations()
    }

    /// Borrow canonical bytes without mutating the verified response.
    pub const fn buffer(&self) -> &AppendBuffer {
        &self.buffer
    }

    /// Recover the arena after transport releases the response; clear before reuse.
    pub fn into_buffer(self) -> AppendBuffer {
        self.buffer
    }
}

impl ReplicaJournal {
    /// Verify base/receipt hints on the journal owner, independent of election pins.
    /// Requires synchronized normal history and reuses its bounded frozen reader.
    /// The actor must recheck generation and live flow correlation after completion.
    pub fn replication_positions(
        &mut self,
        ticket: ozzy_replication::driver::ValidationTicket,
        requested: [OpNumber; 2],
    ) -> Result<JournalCompletion<ReplicationPositions>, SubmitError> {
        self.command(Gate::Free, async move |state, done, _| {
            done.finish_read(state.owner.replication_positions(ticket, requested).await)
        })
    }

    /// Read stable normal history for one lagging replica without replacing the
    /// separately pinned election source. Capture includes only completed physical
    /// writes; background reservations may continue beyond that stable prefix.
    /// The predecessor is a hint until checked against the actual local journal.
    /// One detached job runs on the shard reader. The owner restores its verified
    /// segment/index for subsequent chunks until the tail or authority changes.
    /// The returned source may precede the current journal tail.
    /// One encoded segment and its operation index stay cached; refreshing a source
    /// and decoding response bodies still allocate bounded storage.
    #[expect(
        clippy::result_large_err,
        reason = "return the leased arena on backpressure"
    )]
    pub fn fetch_replication(
        &mut self,
        ticket: ozzy_replication::driver::ValidationTicket,
        predecessor: Prefix,
        limits: ozzy_replication::PipelineLimits,
        buffer: AppendBuffer,
    ) -> Result<JournalCompletion<FetchedHistory>, Rejected<AppendBuffer>> {
        self.submit(
            buffer,
            |_| Gate::Free,
            async move |state, (buffer, done), _| {
                let prepared = state.next_request().and_then(|request_id| {
                    let request = super::OwnedReplayRequest {
                        predecessor,
                        limits,
                        request_id,
                    };
                    state.owner.prepare_replay(ticket, request, buffer)
                });
                work::detach(prepared, done, jobs::replay)
            },
        )
    }

    /// Pin the exact stable source before publishing its `DO_VIEW_CHANGE`/`START_VIEW`
    /// descriptor. One captured source is allowed; identical captures are idempotent.
    /// Release it explicitly before capturing a different one. No files leave the owner.
    pub fn capture_history(
        &mut self,
        source: LogSource,
    ) -> Result<JournalCompletion<LogSource>, SubmitError> {
        self.command(Gate::Settled, async move |state, done, _| {
            done.finish_read(state.owner.capture_history(source))
        })
    }

    /// Retire the exact source after all consumers no longer require its files.
    /// A stale release cannot unpin a different source. Already released is harmless.
    pub fn release_history(
        &mut self,
        source: LogSource,
    ) -> Result<JournalCompletion<LogSource>, SubmitError> {
        self.command(Gate::Free, async move |state, done, _| {
            done.finish_read(state.owner.release_history(source))
        })
    }

    /// Populate a bounded actor-owned digest cache asynchronously for core selection.
    /// Every cache key must include the full returned source, not only the op number.
    pub fn history_position(
        &mut self,
        source: LogSource,
        op: OpNumber,
    ) -> Result<JournalCompletion<HistoryPosition>, SubmitError> {
        self.command(Gate::Free, async move |state, done, _| {
            done.finish_read(state.owner.history_position(source, op).await)
        })
    }

    /// Fetch into an empty leased arena. Scope/source/predecessor and request bounds
    /// are checked on the owner. Read corruption fences the owner; invalid requests
    /// do not. Queue backpressure returns the unchanged arena for retry.
    #[expect(
        clippy::result_large_err,
        reason = "return arena ownership without allocating on backpressure"
    )]
    pub fn fetch_history(
        &mut self,
        request: FetchOps,
        buffer: AppendBuffer,
    ) -> Result<JournalCompletion<FetchedHistory>, Rejected<AppendBuffer>> {
        self.submit(
            buffer,
            |_| Gate::Free,
            async move |state, (buffer, done), _| {
                let fetched = state.owner.fetch_history(request, buffer).await;
                done.finish_read(fetched)
            },
        )
    }
}
