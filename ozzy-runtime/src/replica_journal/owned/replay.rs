//! One detached normal replication-history read, separate from election history.

use super::{
    AppendBuffer, JournalError, JournalHistory, OwnedJournal, PipelineLimits, Scope, history,
};
use crate::replica_journal::{FetchedHistory, ReplicationPositions, commands::read_fault};
use ozzy_journal::progress::JournalGeneration;
use ozzy_journal_segment::OperationRun;
use ozzy_proto::RequestId;
use ozzy_replication::{OpNumber, Prefix, driver::ValidationTicket, wire::FetchOps};
use std::{cell::Cell, rc::Rc};

mod indexed;

#[derive(Debug, Default)]
pub(super) struct Replay {
    cached: Option<(Scope, JournalHistory)>,
    busy: Rc<Cell<bool>>,
}
impl Replay {
    pub(super) fn clear(&mut self) {
        self.cached = None;
    }
}

#[derive(Debug)]
struct Slot(Rc<Cell<bool>>);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// One normal replay fetch: operations after `predecessor` within `limits`,
/// correlated by the actor's `request_id`.
#[derive(Debug, Clone, Copy)]
pub struct ReplayRequest {
    /// Last prefix the follower holds.
    pub predecessor: Prefix,
    /// Operation and body bounds of the response.
    pub limits: PipelineLimits,
    /// Nonzero correlation ID chosen by the actor.
    pub request_id: RequestId,
}

/// Captured installed history. This job borrows no application/journal owner;
/// writes may continue beyond its immutable prefix while file jobs execute.
#[derive(Debug)]
pub struct PreparedReplay {
    key: Rc<()>,
    source: Source,
    request: FetchOps,
    buffer: AppendBuffer,
    slot: Slot,
}

/// Where a replay reads.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "one replay per partition at a time; each source moves once"
)]
enum Source {
    /// The run the partition's selectors locate.
    Indexed(OperationRun),
    /// A captured history, for predecessors the selectors do not reach.
    History(JournalHistory),
}

/// Read result and reusable source cache awaiting its originating owner.
/// Cancellation discards the cache and releases the single replay slot.
#[derive(Debug)]
pub struct CompletedReplay {
    key: Rc<()>,
    /// The history read, to cache again; none for an indexed run.
    history: Option<JournalHistory>,
    generation: JournalGeneration,
    scope: Scope,
    result: Result<FetchedHistory, JournalError>,
    _slot: Slot,
}

impl PreparedReplay {
    /// Fetch exact-source bytes with digest proofs, not replication authority.
    pub async fn read(self) -> CompletedReplay {
        let Self {
            key,
            source,
            request,
            buffer,
            slot,
        } = self;
        let (history, result) = match source {
            Source::Indexed(run) => (None, indexed::fetch(run, request, buffer).await),
            Source::History(mut history) => {
                let answer = history::Answer::Backpressure;
                let result = history::fetch(&mut history, request, buffer, answer).await;
                (Some(history), result)
            }
        };
        CompletedReplay {
            key,
            history,
            generation: request.source.generation,
            scope: request.scope,
            result,
            _slot: slot,
        }
    }
}

impl OwnedJournal {
    fn normal_history(&self) -> Result<JournalHistory, JournalError> {
        let journal = self.journal.readable()?;
        Ok(journal.freeze_history(self.limits.io.max_segment_bytes as usize)?)
    }

    fn refreshed_history(&mut self, scope: Scope) -> Result<JournalHistory, JournalError> {
        let mut history = self.normal_history()?;
        if let Some((old_scope, mut old)) = self.replay.cached.take()
            && old_scope == scope
        {
            history.reuse_checked_prefix(&mut old)?;
        }
        Ok(history)
    }

    fn primary_history(&self, ticket: ValidationTicket) -> Result<(), JournalError> {
        self.healthy()?;
        self.validate_image(ticket)?;
        if self.configuration.primary(ticket.scope().view)
            != self.journal.readable()?.manifest().identity.replica_node_id
        {
            return Err(JournalError::AppendMismatch);
        }
        Ok(())
    }

    /// Reserve the single replay job, independently of election-history capture.
    /// Correlation IDs come from the actor so deterministic simulation controls
    /// them. Insufficient body credit returns a size hint, never an empty packet.
    pub fn prepare_replay(
        &mut self,
        ticket: ValidationTicket,
        request: ReplayRequest,
        buffer: AppendBuffer,
    ) -> Result<PreparedReplay, JournalError> {
        let ReplayRequest {
            predecessor,
            limits,
            request_id,
        } = request;
        self.primary_history(ticket)?;
        if self.replay.busy.get() {
            return Err(JournalError::AppendCapacity);
        }
        if !self.arenas.pool().owns(&buffer)
            || !buffer.is_empty()
            || limits.max_operations == 0
            || limits.max_operations > buffer.limits().max_operations
            || limits.max_body_bytes == 0
            || limits.max_body_bytes > buffer.limits().max_body_bytes
            || request_id.as_bytes() == &[0; 16]
        {
            return Err(JournalError::AppendMismatch);
        }
        let max_body_bytes =
            u32::try_from(limits.max_body_bytes).map_err(|_| JournalError::AppendCapacity)?;
        let journal = self.journal.readable()?;
        let indexed = indexed::capture(journal, self.reader.as_ref(), predecessor, limits);
        let (source, origin) = if let Some((run, origin)) = indexed {
            (Source::Indexed(run), origin)
        } else {
            let reusable = self.replay.cached.as_ref().is_some_and(|(scope, history)| {
                *scope == ticket.scope()
                    && history.generation() == ticket.generation()
                    && predecessor.op.0 >= history.predecessor().op_number
                    && predecessor.op.0 < history.through().op_number
            });
            let history = match self.replay.cached.take() {
                Some((_, history)) if reusable => history,
                stale => {
                    self.replay.cached = stale;
                    self.refreshed_history(ticket.scope())?
                }
            };
            let origin = history::source(&history);
            (Source::History(history), origin)
        };
        let request = FetchOps {
            scope: ticket.scope(),
            request_id,
            source: origin,
            predecessor,
            max_operations: limits.max_operations as u32,
            max_body_bytes,
        };
        self.replay.busy.set(true);
        Ok(PreparedReplay {
            key: self.read_key.clone(),
            source,
            request,
            buffer,
            slot: Slot(self.replay.busy.clone()),
        })
    }

    /// Install only a live-source result. An older completion cannot replace a
    /// newer cache populated by a flow-position lookup. Caller correlation and
    /// replication-core checks still precede sending these bytes to a follower.
    pub fn complete_replay(
        &mut self,
        done: CompletedReplay,
    ) -> Result<FetchedHistory, JournalError> {
        self.healthy()?;
        if !Rc::ptr_eq(&done.key, &self.read_key) {
            return Err(JournalError::HistorySourceMismatch);
        }
        self.active_scope(done.scope, done.generation)?;
        self.faulted |= done.result.as_ref().err().is_some_and(read_fault);
        if !self.faulted
            && let Some(history) = done.history
            && self
                .replay
                .cached
                .as_ref()
                .is_none_or(|(_, newer)| newer.through().op_number <= history.through().op_number)
        {
            self.replay.cached = Some((done.scope, history));
        }
        done.result
    }

    /// Resolve bounded normal-history flow hints. The ticket is echoed, never
    /// extended to a newer image. Payload reads and digest verification are async.
    pub async fn replication_positions(
        &mut self,
        ticket: ValidationTicket,
        requested: [OpNumber; 2],
    ) -> Result<ReplicationPositions, JournalError> {
        self.primary_history(ticket)?;
        let journal = self.journal.readable()?;
        let indexed = indexed::positions(journal, self.reader.as_mut(), requested).await;
        if let Some(result) = indexed {
            self.faulted |= result.as_ref().err().is_some_and(read_fault);
            let (retained_predecessor, positions) = result?;
            return Ok(ReplicationPositions {
                retained_predecessor,
                ticket,
                requested,
                positions,
            });
        }
        let reusable = self.replay.cached.as_ref().is_some_and(|(scope, history)| {
            *scope == ticket.scope()
                && history.generation() == ticket.generation()
                && requested.iter().all(|op| {
                    op.0 >= history.predecessor().op_number && op.0 <= history.through().op_number
                })
        });
        let cached = match self.replay.cached.take() {
            Some(cached) if reusable => cached,
            stale => {
                self.replay.cached = stale;
                (ticket.scope(), self.refreshed_history(ticket.scope())?)
            }
        };
        let (_, history) = self.replay.cached.insert(cached);
        let result = async {
            let positions = [
                history.position(requested[0].0).await?.map(super::prefix),
                history.position(requested[1].0).await?.map(super::prefix),
            ];
            Ok(ReplicationPositions {
                retained_predecessor: super::prefix(history.predecessor()),
                ticket,
                requested,
                positions,
            })
        }
        .await;
        self.faulted |= result.as_ref().err().is_some_and(read_fault);
        result
    }
}
