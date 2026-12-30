//! Leader-only, applied-record publication without a partition-owned socket.

use super::{
    ActorError, Buffers, Cursor, SharedReaderConfig, Visit, outgoing::Outgoing, output::flush,
};
use crate::{
    replica_actor::response,
    replica_journal::{PartitionReadBuffer, PartitionReadLimits, ReplicaJournal},
};
use futures::task::AtomicWaker;
use omq_tokio::{Message, TrySendError};
use ozzy_core::reader::{ReadOutcome, ReadScheduler};
use ozzy_proto::{
    Envelope, Opcode, PartitionIncarnation,
    reader::{self, PublicationHeader, RecordsEncoder, Source},
};
use ozzy_replication::{PipelineLimits, driver::ValidationTicket};
use std::{
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

/// Messages one poll publishes. A shard turn takes several appends for a
/// partition, so one message each would leave its live readers behind.
const MAX_MESSAGES: usize = 8;
/// Message bytes after which a poll leaves the rest to the next one.
const MAX_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug)]
pub(super) struct Publication {
    pool: PartitionReadBuffer,
    cursor: Cursor,
    schedule: ReadScheduler,
    outgoing: Outgoing,
    buffers: Buffers,
    pending: Option<Message>,
}

impl Publication {
    pub(super) fn new(
        journal: &mut ReplicaJournal,
        config: SharedReaderConfig,
        buffers: Buffers,
        wake: Arc<AtomicWaker>,
    ) -> Result<Self, ActorError> {
        let buffer = journal.lease_append_buffer_with_limits(PipelineLimits {
            max_operations: 1,
            max_body_bytes: config.limits.envelope.max_payload_bytes,
        })?;
        let pool = PartitionReadBuffer::new(
            buffer,
            PartitionReadLimits {
                max_records: config.limits.max_records,
                max_parts: config.limits.max_parts,
                max_payload_bytes: config.limits.envelope.max_payload_bytes,
            },
            wake.clone(),
        );
        Ok(Self {
            cursor: Cursor::new(pool.clone(), None),
            pool,
            schedule: ReadScheduler::new(),
            outgoing: Outgoing::publications(wake),
            buffers,
            pending: None,
        })
    }

    /// A framed publication still waits for the shard's dispatcher slot.
    /// A sent frame that a slow SUB retains does not count.
    pub(super) fn waiting(&self) -> bool {
        self.pending.is_some()
    }

    /// When the next message goes although an earlier one is still out.
    pub(super) fn next_deadline(&self) -> Option<Duration> {
        self.outgoing.next_deadline()
    }

    pub(super) fn changed(&mut self, fenced: bool, active: bool) {
        if fenced {
            self.reset(active);
        } else {
            self.schedule.source_changed();
        }
    }

    fn reset(&mut self, active: bool) {
        self.cursor = Cursor::new(self.pool.clone(), None);
        self.pending = None;
        self.schedule = if active {
            ReadScheduler::new()
        } else {
            ReadScheduler::waiting()
        };
    }

    pub(super) fn poll(
        &mut self,
        visit: &mut Visit<'_>,
        config: SharedReaderConfig,
        cx: &mut Context<'_>,
        send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Result<bool, ActorError> {
        let mut advanced = false;
        let mut bytes = 0_usize;
        for _ in 0..MAX_MESSAGES {
            if let Some(message) = &self.pending {
                bytes = bytes.saturating_add(message.max_message_size_len());
                advanced |= flush(&mut self.pending, cx, send)?;
                if self.pending.is_none() {
                    crate::profiling::event(crate::profiling::Event::ReaderPublication);
                }
            }
            if self.pending.is_some() || bytes >= MAX_BYTES || !self.schedule.is_runnable() {
                break;
            }
            if !self.publish(visit, config, cx)? {
                break;
            }
            advanced = true;
        }
        Ok(advanced)
    }

    /// Where the next frame starts: the cursor's open position under the
    /// current authority. A failed open restarts the cursor.
    fn start(
        &mut self,
        visit: &mut Visit<'_>,
        partition: PartitionIncarnation,
        cx: &mut Context<'_>,
    ) -> Option<(ValidationTicket, PublicationHeader)> {
        let ticket = visit.ticket?;
        let position = match self.cursor.poll_open(partition, ticket, visit.journal, cx) {
            Poll::Pending => return None,
            Poll::Ready(Err(_)) => {
                self.reset(false);
                return None;
            }
            Poll::Ready(Ok(position)) => position,
        };
        let source = Source {
            authority: response::authority(ticket.scope()),
            partition,
            owner_epoch: position.owner_epoch().get(),
        };
        let first_offset = position.next_offset().get();
        Some((
            ticket,
            PublicationHeader {
                source,
                first_offset,
            },
        ))
    }

    /// Frame the next applied records for publication. A failed read
    /// restarts the cursor and reports no progress.
    fn publish(
        &mut self,
        visit: &mut Visit<'_>,
        config: SharedReaderConfig,
        cx: &mut Context<'_>,
    ) -> Result<bool, ActorError> {
        let Some((ticket, header)) = self.start(visit, config.partition, cx) else {
            return Ok(false);
        };
        if (self.cursor).caught_up(config.partition, ticket, visit.journal) {
            assert!(self.schedule.begin_poll());
            return Ok(self
                .schedule
                .complete(ReadOutcome::CaughtUp)
                .unwrap_or(false));
        }
        if !self.outgoing.ready(visit.now) {
            return Ok(false);
        }
        let buffers = self.buffers.clone();
        let buffers = &mut *buffers.take(config.limits.envelope);
        let source = header.source;
        let mut output = RecordsEncoder::publication(
            Envelope {
                opcode: Opcode::RecordsPub,
                response: false,
                request_id: None,
                sender: visit.local,
                session: None,
            },
            header,
            &mut buffers.metadata,
            &mut buffers.payload,
            config.limits,
        )
        .map_err(|_| ActorError::Limits)?;
        output.allow_shared_payload();
        assert!(self.schedule.begin_poll());
        let more = match self.cursor.poll(ticket, visit.journal, &mut output, cx) {
            Poll::Pending => false,
            Poll::Ready(Err(_)) => {
                self.reset(false);
                return Ok(false);
            }
            // A read completing without one pending asks for no further turn.
            Poll::Ready(Ok(outcome)) => self.schedule.complete(outcome).unwrap_or(false),
        };
        if output.is_empty() {
            return Ok(more);
        }
        let decoded = output.decoded_payload_bytes();
        let (header, shared) = output
            .finish_with_payload()
            .map_err(|_| ActorError::Limits)?;
        let payload = self.outgoing.publish(buffers, shared, decoded, visit.now);
        self.pending = Some(crate::native_frames::message(
            &reader::publication_topic(source),
            header,
            &buffers.metadata,
            payload,
        ));
        Ok(true)
    }
}
