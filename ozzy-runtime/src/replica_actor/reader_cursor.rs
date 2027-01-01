//! Partition-local cursor over confirmed journal records.

use ozzy_proto::nack::code;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use ozzy_proto::Offset;
use ozzy_proto::reader::{RecordsEncoder, Source};
use ozzy_replication::Scope;
use ozzy_replication::driver::ValidationTicket;

use crate::reader_service::{Failure, ReadState};
use crate::replica_journal::{
    JournalCompletion, JournalError, PartitionReadBuffer, PartitionReadCursor, PartitionReadError,
    PartitionReadLimits, ReadDelivery, ReplicaJournal, SubmitError,
};

/// Reads one partition in order for one reader. It finds its start first, and
/// does one read at a time.
#[derive(Debug)]
pub(crate) struct Cursor {
    pool: PartitionReadBuffer,
    /// None starts at the applied end: only later records are read.
    from: Option<Offset>,
    /// A start that needs a search, such as a time. It replaces `from`.
    selector: Option<ozzy_proto::reader::Start>,
    /// That search.
    seeking: Option<JournalCompletion<PartitionReadCursor>>,
    /// Where the next read goes on. `None` until the start is found.
    position: Option<PartitionReadCursor>,
    reading: Option<JournalCompletion<ReadDelivery>>,
    read_started: Option<std::time::Instant>,
}

impl Cursor {
    pub(crate) const fn new(pool: PartitionReadBuffer, from: Option<Offset>) -> Self {
        Self {
            pool,
            from,
            selector: None,
            seeking: None,
            position: None,
            reading: None,
            read_started: None,
        }
    }

    pub(super) fn select(pool: PartitionReadBuffer, selector: ozzy_proto::reader::Start) -> Self {
        let mut cursor = Self::new(pool, None);
        cursor.selector = Some(selector);
        cursor
    }

    /// A new cursor for the same start: one at the `resolved` offset, or one
    /// that goes on with this cursor's search.
    pub(super) fn repeat(&mut self, resolved: Option<u64>) -> Self {
        if let Some(offset) = resolved {
            return Self::select(self.pool.clone(), ozzy_proto::reader::Start::Offset(offset));
        }
        Self {
            selector: self.selector,
            seeking: self.seeking.take(),
            ..Self::new(self.pool.clone(), self.from)
        }
    }

    /// This cursor with its read on the way, if that starts at `offset`.
    pub(super) fn take_read(&mut self, offset: u64) -> Option<Self> {
        let here = (self.position).is_some_and(|position| position.next_offset().get() == offset);
        (here && self.is_reading()).then(|| {
            let empty = Self::new(self.pool.clone(), None);
            std::mem::replace(self, empty)
        })
    }

    /// Resolve the start once. The position names the next offset and owner epoch.
    pub(super) fn poll_open(
        &mut self,
        partition: ozzy_proto::PartitionIncarnation,
        ticket: ValidationTicket,
        journal: &mut ReplicaJournal,
        cx: &mut Context<'_>,
    ) -> Poll<Result<PartitionReadCursor, Failure>> {
        if let Some(position) = self.position {
            return Poll::Ready(Ok(position));
        }
        if let Some(selector) = self.selector {
            let seeking = match &mut self.seeking {
                Some(seeking) => seeking,
                None => match journal.seek_reader(ticket, partition, selector) {
                    Ok(completion) => self.seeking.insert(completion),
                    Err(SubmitError::Full) => return Poll::Pending,
                    Err(_) => return Poll::Ready(Err(Failure::new(code::UNCERTAIN))),
                },
            };
            let result = std::task::ready!(Pin::new(seeking).poll(cx));
            self.seeking = None;
            let position = result.map_err(|error| failure(&error))?;
            self.position = Some(position);
            return Poll::Ready(Ok(position));
        }
        let Some(position) = journal
            .open_reader(ticket, partition, self.from)
            .map_err(|error| failure(&error))?
        else {
            return Poll::Pending;
        };
        self.position = Some(position);
        Poll::Ready(Ok(position))
    }

    /// Whether an open cursor of `partition` stands at the applied end, where
    /// a read finds nothing. It then needs no arena and no output buffer.
    pub(super) fn caught_up(
        &self,
        partition: ozzy_proto::PartitionIncarnation,
        ticket: ValidationTicket,
        journal: &ReplicaJournal,
    ) -> bool {
        let (None, Some(position)) = (&self.reading, self.position) else {
            return false;
        };
        position.scope() == ticket.scope()
            && position.generation() == ticket.generation()
            && matches!(journal.open_reader(ticket, partition, None),
                Ok(Some(end)) if end.next_offset() == position.next_offset()
                    && end.owner_epoch() == position.owner_epoch())
    }

    /// Whether a read is on its way, which has the arena.
    pub(super) const fn is_reading(&self) -> bool {
        self.reading.is_some()
    }

    /// Read the next records of the log `output` carries, within its limits.
    pub(crate) fn poll(
        &mut self,
        ticket: ValidationTicket,
        journal: &mut ReplicaJournal,
        output: &mut RecordsEncoder<'_>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ReadState, Failure>> {
        let cursor = std::task::ready!(self.poll_position(output.source(), ticket, journal, cx))?;
        let reading = if let Some(reading) = &mut self.reading {
            reading
        } else {
            let Some(buffer) = self.pool.try_lease() else {
                return Poll::Pending;
            };
            let limits = output.remaining();
            match journal.read_delivery(
                cursor,
                PartitionReadLimits {
                    max_records: limits.max_records,
                    max_parts: limits.max_parts,
                    max_payload_bytes: limits.envelope.max_payload_bytes,
                },
                buffer,
            ) {
                Ok(completion) => {
                    self.read_started = crate::profiling::start();
                    self.reading.insert(completion)
                }
                // The arena goes back to the pool. All readers of the partition
                // share it, and this one may find that it is at the end by now
                // and wait for the next record.
                Err(rejected) => {
                    return if rejected.reason == SubmitError::Full {
                        Poll::Pending
                    } else {
                        Poll::Ready(Err(Failure::new(code::UNCERTAIN)))
                    };
                }
            }
        };
        let result = std::task::ready!(Pin::new(reading).poll(cx));
        self.reading = None;
        crate::profiling::finish(
            crate::profiling::Stage::ReaderJournal,
            self.read_started.take(),
        );
        let maximum = output.limits();
        match result.and_then(|records| records.encode(output, maximum)) {
            Ok(cursor) => {
                self.position = Some(cursor);
                Poll::Ready(Ok(if cursor.next_offset() == cursor.committed_end() {
                    ReadState::CaughtUp
                } else {
                    ReadState::More
                }))
            }
            Err(error) => Poll::Ready(Err(failure(&error))),
        }
    }

    /// The cursor position for `source`, still under `ticket`'s authority.
    fn poll_position(
        &mut self,
        source: Source,
        ticket: ValidationTicket,
        journal: &mut ReplicaJournal,
        cx: &mut Context<'_>,
    ) -> Poll<Result<PartitionReadCursor, Failure>> {
        validate_source(source, ticket.scope())?;
        let Source {
            partition,
            owner_epoch,
            ..
        } = source;
        let cursor = std::task::ready!(self.poll_open(partition, ticket, journal, cx))?;
        if cursor.scope() != ticket.scope()
            || cursor.generation() != ticket.generation()
            || cursor.owner_epoch().get() != owner_epoch
        {
            return Poll::Ready(Err(Failure::new(code::STALE_AUTHORITY)));
        }
        Poll::Ready(Ok(cursor))
    }
}

fn validate_source(source: Source, scope: Scope) -> Result<(), Failure> {
    let Source { authority, .. } = source;
    if authority.group_id != scope.group_id
        || authority.config_epoch != scope.configuration_epoch
        || authority.view != scope.view
    {
        return Err(Failure::new(code::STALE_AUTHORITY));
    }
    Ok(())
}

fn failure(error: &JournalError) -> Failure {
    match error {
        JournalError::Seek(ozzy_core::reader::seek::SeekError::NotFound { earliest }) => {
            Failure::position(code::RECORD_MISSING, earliest.get())
        }
        JournalError::Seek(ozzy_core::reader::seek::SeekError::Ambiguous { first, last }) => {
            Failure::ambiguous(first.get(), last.get())
        }
        JournalError::WouldBlock => Failure::new(code::CAPACITY),
        JournalError::Read(PartitionReadError::RetentionGap { earliest }) => {
            Failure::position(code::RETENTION_GAP, earliest.get())
        }
        JournalError::Read(PartitionReadError::Ahead { committed_end }) => {
            Failure::position(code::BEYOND_END, committed_end.get())
        }
        JournalError::Read(PartitionReadError::RecordTooLarge { bytes, parts }) => {
            Failure::record_too_large(*bytes, *parts)
        }
        JournalError::Read(PartitionReadError::Fenced) => Failure::new(code::STALE_AUTHORITY),
        JournalError::Read(PartitionReadError::Unavailable) => Failure::new(code::NOT_ADMITTED),
        JournalError::Read(PartitionReadError::Partition) => Failure::new(code::FENCED),
        JournalError::Read(PartitionReadError::Limits) => Failure::new(code::MALFORMED),
        _ => Failure::new(code::UNCERTAIN),
    }
}
