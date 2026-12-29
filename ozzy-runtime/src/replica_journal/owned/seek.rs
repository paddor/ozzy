//! Captured seek execution cannot install visibility or move a live cursor.

use super::{JournalError, OwnedJournal};
use crate::replica_journal::PartitionReadCursor;
use ozzy_core::reader::seek::resolve;
use ozzy_journal_segment::{JournalIndexSnapshot, PreparedOperationRecords, SeekOrder, SeekQuery};
use ozzy_proto::reader::{IdPolicy, Start};
use ozzy_proto::{MessageId, Offset, PartitionIncarnation};
use ozzy_replication::driver::ValidationTicket;
use std::rc::Rc;

#[derive(Debug)]
pub(in crate::replica_journal) struct PreparedSeek {
    key: Rc<()>,
    cursor: PartitionReadCursor,
    start: Start,
    query: SeekQuery,
    /// Captured for a start that names records, not a position.
    history: Option<History>,
}

/// The history a seek searches: stored operations, then newer ones whose
/// writes were not complete.
#[derive(Debug)]
struct History {
    stored: JournalIndexSnapshot,
    memory: Vec<PreparedOperationRecords>,
}

#[derive(Debug)]
pub(in crate::replica_journal) struct CompletedSeek {
    key: Rc<()>,
    cursor: PartitionReadCursor,
    result: Result<Offset, JournalError>,
}

/// The first and the last record found.
type Matched = Option<(Offset, Offset)>;

impl History {
    /// The first record appended at `timestamp` or later.
    async fn find_time(self, query: SeekQuery, timestamp: u64) -> Result<Matched, JournalError> {
        let found = self.stored.find_time(query, timestamp).await?.or_else(|| {
            self.memory
                .iter()
                .find_map(|records| records.find_time(query, timestamp))
        });
        Ok(found.map(|offset| (offset, offset)))
    }

    /// The records with `id` that `policy` decides on. The search of stored
    /// records may take minutes, so the records in memory come first and their
    /// buffers go back.
    async fn find_id(
        self,
        query: SeekQuery,
        id: MessageId,
        policy: IdPolicy,
    ) -> Result<Matched, JournalError> {
        let Self { stored, memory } = self;
        let mut newer: Matched = None;
        for records in memory {
            if let Some((first, last)) = records.find_id(query, id).await {
                newer = Some((newer.map_or(first, |(first, _)| first), last));
            }
        }
        if policy == IdPolicy::LastRetained {
            if newer.is_some() {
                return Ok(newer);
            }
            let last = stored.find_id(query, id, SeekOrder::Newest).await?;
            return Ok(last.map(|last| (last, last)));
        }
        let Some(first) = stored.find_id(query, id, SeekOrder::Oldest).await? else {
            return Ok(newer);
        };
        if let Some((_, last)) = newer {
            return Ok(Some((first, last)));
        }
        if policy == IdPolicy::FirstRetained {
            return Ok(Some((first, first)));
        }
        let after = SeekQuery {
            retained_from: Offset::new(first.get().saturating_add(1)),
            ..query
        };
        let last = stored.find_id(after, id, SeekOrder::Newest).await?;
        Ok(Some((first, last.unwrap_or(first))))
    }
}

impl PreparedSeek {
    pub(in crate::replica_journal) async fn execute(self) -> CompletedSeek {
        let (start, query) = (self.start, self.query);
        let matched = match (start, self.history) {
            (Start::Timestamp(timestamp), Some(history)) => {
                history.find_time(query, timestamp).await
            }
            (Start::RecordId { id, policy }, Some(history)) => {
                history.find_id(query, id, policy).await
            }
            _ => Ok(None),
        };
        CompletedSeek {
            key: self.key,
            cursor: self.cursor,
            result: matched.and_then(|matched| {
                Ok(resolve(
                    start,
                    query.retained_from,
                    query.confirmed_end,
                    matched,
                )?)
            }),
        }
    }
}

impl OwnedJournal {
    pub(in crate::replica_journal) async fn prepare_seek(
        &mut self,
        ticket: ValidationTicket,
        partition: PartitionIncarnation,
        start: Start,
    ) -> Result<PreparedSeek, JournalError> {
        let cursor = self.open_reader(ticket, partition, None)?;
        let query = SeekQuery {
            partition,
            retained_from: cursor.retained_from(),
            confirmed_end: cursor.committed_end(),
            through: ticket.applied().op.0,
        };
        let history = if matches!(start, Start::Timestamp(_) | Start::RecordId { .. }) {
            Some(History {
                memory: self.writeback.seek_records(),
                stored: self.journal.retry_snapshot(self.recovery.index).await?,
            })
        } else {
            None
        };
        Ok(PreparedSeek {
            key: self.read_key.clone(),
            cursor,
            start,
            query,
            history,
        })
    }

    pub(in crate::replica_journal) fn complete_seek(
        &mut self,
        completed: CompletedSeek,
    ) -> Result<PartitionReadCursor, JournalError> {
        if !Rc::ptr_eq(&self.read_key, &completed.key) {
            return Err(crate::replica_journal::PartitionReadError::Fenced.into());
        }
        let mut cursor = completed.cursor;
        cursor.next = completed.result?;
        self.check_reader(cursor)?;
        Ok(cursor)
    }
}
