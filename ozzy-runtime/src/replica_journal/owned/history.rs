//! Source-bound election history with asynchronous reads and deletion protection.

use super::{
    AppendBuffer, GroupJournal, JournalError, JournalHistory, OwnedJournal, prefix,
    replay::indexed, served,
};
use crate::replica_journal::{
    FetchedHistory, HistoryPosition, authority::position, history::Empty,
};
use ozzy_journal_segment::HistoryError;
use ozzy_replication::{LogSource, OpNumber, Prefix, wire::FetchOps};

pub(super) fn source(history: &JournalHistory) -> LogSource {
    LogSource {
        voter: history.identity().replica_node_id,
        generation: history.generation(),
        accepted: prefix(history.through()),
    }
}

/// This copy's own log as the source of an election. It keeps its files,
/// also of a log that is no longer selected, until it is released.
#[derive(Debug, Default)]
pub(super) struct ElectionSource(Option<JournalHistory>);

impl ElectionSource {
    pub(super) fn source(&self) -> Option<LogSource> {
        self.0.as_ref().map(source)
    }

    /// Let cleanup have its files. Returns the source it was.
    pub(super) fn release(&mut self) -> Option<LogSource> {
        self.0.take().as_ref().map(source)
    }

    /// The captured log, if it is exactly `requested`.
    fn exact(&mut self, requested: LogSource) -> Result<&mut JournalHistory, JournalError> {
        self.0
            .as_mut()
            .filter(|history| source(history) == requested)
            .ok_or(JournalError::HistorySourceMismatch)
    }
}

impl OwnedJournal {
    /// Capture settled history before publishing its election descriptor. This
    /// is memory-only. Exact files stay protected through later installation.
    pub fn capture_history(&mut self, requested: LogSource) -> Result<LogSource, JournalError> {
        self.healthy()?;
        if let Some(source) = self.history.source() {
            return if source == requested {
                Ok(requested)
            } else {
                Err(JournalError::HistorySourceMismatch)
            };
        }
        let journal = self.journal.ready()?;
        if requested.voter != journal.manifest().identity.replica_node_id
            || requested.generation != journal.writer().durable_position().generation()
            || requested.accepted != prefix(journal.accepted_position()?)
        {
            return Err(JournalError::HistorySourceMismatch);
        }
        let segment = self.limits.io.max_segment_bytes as usize;
        self.history = ElectionSource(Some(journal.freeze_history(segment)?));
        Ok(requested)
    }

    /// A stale release cannot remove another source's deletion protection.
    pub fn release_history(&mut self, requested: LogSource) -> Result<LogSource, JournalError> {
        self.healthy()?;
        let captured = self.history.source();
        if captured.is_some_and(|source| source != requested) {
            return Err(JournalError::HistorySourceMismatch);
        }
        self.history.release();
        Ok(requested)
    }

    /// Read a bounded source-scoped digest. A stale response supplies no authority.
    /// Dropped reads do not mutate the journal. Corrupt/unreadable sources fence
    /// further use; request errors do not.
    pub async fn history_position(
        &mut self,
        source: LogSource,
        op: OpNumber,
    ) -> Result<HistoryPosition, JournalError> {
        self.healthy()?;
        let retained_predecessor = prefix(self.history.exact(source)?.predecessor());
        let located = served::position_before(self, source.accepted, op).await;
        let result = if let Some(position) = located {
            position.map(Some)
        } else {
            let position = self.history.exact(source)?.position(op.0).await;
            position
                .map(|it| it.map(prefix))
                .map_err(JournalError::from)
        };
        self.faulted |= result
            .as_ref()
            .err()
            .is_some_and(crate::replica_journal::commands::read_fault);
        Ok(HistoryPosition {
            source,
            op,
            retained_predecessor,
            position: result?,
        })
    }

    /// Read one exact-source chunk into a leased arena. Metadata checks precede
    /// file jobs; a canceled read releases no installation or voting authority.
    pub async fn fetch_history(
        &mut self,
        request: FetchOps,
        buffer: AppendBuffer,
    ) -> Result<FetchedHistory, JournalError> {
        self.healthy()?;
        if request.scope != self.scope
            || !self.arenas.pool().owns(&buffer)
            || !buffer.is_empty()
            || request.max_operations == 0
            || request.max_body_bytes == 0
            || request.max_operations as usize > buffer.limits().max_operations
            || request.max_body_bytes as usize > buffer.limits().max_body_bytes
        {
            return Err(JournalError::HistorySourceMismatch);
        }
        let result = if let Some(run) = served::run(self, &request).await {
            match run {
                Ok(run) => indexed::fetch(run, request, buffer).await,
                Err(error) => Err(error),
            }
        } else if let Ok(history) = self.history.exact(request.source) {
            fetch(history, request, buffer, Answer::Rescan).await
        } else {
            // The capture holds the exact end of the requested source, or
            // fails. Then it holds the same operations before it, whichever
            // incarnation of this voter wrote them.
            let journal = self.journal.readable()?;
            if request.source.voter != journal.manifest().identity.replica_node_id {
                return Err(JournalError::HistorySourceMismatch);
            }
            // The end was here when the leader checked the request. A retirement
            // may have ended since, which is no damage.
            let retained = retained_predecessor(journal);
            if request.source.accepted.op < retained.op {
                let why = Empty::Retired(retained);
                return Ok(FetchedHistory::empty(request, buffer, why));
            }
            let mut history = journal
                .freeze_history_through(
                    position(request.source.accepted),
                    self.limits.io.max_segment_bytes as usize,
                )
                .await?;
            fetch(&mut history, request, buffer, Answer::Rescan).await
        };
        self.faulted |= result
            .as_ref()
            .err()
            .is_some_and(crate::replica_journal::commands::read_fault);
        result
    }
}

/// The operation before the first one that `journal` still holds.
pub(super) fn retained_predecessor(journal: &GroupJournal) -> Prefix {
    let first = journal.manifest().segments[0].first_chain;
    Prefix {
        op: OpNumber(first.next_op_number() - 1),
        digest: first.previous_digest(),
    }
}

/// How a fetch answers a predecessor outside its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    /// It fails: validated local state named the predecessor.
    Exact,
    /// A peer may have named it, which is no fault here. The answer is the
    /// retained boundary, so a lookup that started at its expected prefix
    /// rescans from there.
    Rescan,
}

pub(super) async fn fetch(
    history: &mut JournalHistory,
    request: FetchOps,
    mut buffer: AppendBuffer,
    answer: Answer,
) -> Result<FetchedHistory, JournalError> {
    let retired = Empty::Retired(prefix(history.predecessor()));
    if request.predecessor.op.0 < history.predecessor().op_number {
        return Ok(FetchedHistory::empty(request, buffer, retired));
    }
    let read = history
        .read_after(
            position(request.predecessor),
            request.max_operations as usize,
            request.max_body_bytes as usize,
        )
        .await;
    let chunk = match read {
        Ok(chunk) => chunk,
        // A body larger than the credit returns its size for a retry.
        Err(HistoryError::BodyBudget { required, .. }) => {
            let why = Empty::Budget(required);
            return Ok(FetchedHistory::empty(request, buffer, why));
        }
        Err(HistoryError::Predecessor) if answer == Answer::Rescan => {
            return Ok(FetchedHistory::empty(request, buffer, retired));
        }
        Err(error) => return Err(error.into()),
    };
    let bytes = chunk
        .operations()
        .map(|operation| operation.body.len())
        .sum();
    if !buffer.reserve_incoming(bytes)? {
        return Ok(FetchedHistory::empty(request, buffer, Empty::Memory(bytes)));
    }
    for (operation, digest) in chunk.verified_operations() {
        buffer.push(operation)?;
        buffer.body_digests.push(digest);
    }
    Ok(FetchedHistory {
        request,
        end: prefix(chunk.end()),
        buffer,
        empty: None,
    })
}
