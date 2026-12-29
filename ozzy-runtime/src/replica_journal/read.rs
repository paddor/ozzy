//! Generation-fenced partition reads. Cursors contain metadata only; disk
//! execution owns indexes and short-lived source access, never subscribers.

use std::ops::Range;

use ozzy_proto::{MessageId, Offset, OwnerEpoch, PartitionIncarnation, reader::Start};
use ozzy_replication::driver::ValidationTicket;
use ozzy_replication::{JournalGeneration, Prefix, Scope};

use super::commands::{Gate, finish_read};
use super::shard::{jobs, work};
use super::{JournalCompletion, Rejected, ReplicaJournal, SubmitError};

mod buffer;
pub(super) mod capacity;
pub(crate) mod delivery;
pub(crate) use buffer::PartitionReadBuffer;
pub use buffer::PartitionReadLease;
pub(super) use buffer::Room;

/// Output bounds for one disk read, independent of writer grouping.
#[derive(Debug, Clone, Copy)]
pub struct PartitionReadLimits {
    /// Maximum whole records. Nonzero; no larger than the owner's operation
    /// record limit. A delivery may span any number of stored operations.
    pub max_records: usize,
    /// Maximum total multipart descriptors, including empty parts. Nonzero;
    /// no larger than the owner's operation part limit.
    pub max_parts: usize,
    /// Maximum opaque bytes. Zero admits only empty payloads.
    pub max_payload_bytes: usize,
}

/// Normal read rejection. These never silently seek or skip expired records.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum PartitionReadError {
    /// Journal replacement, authority or partition ownership invalidated the cursor.
    #[error("partition reader's journal generation or authority changed")]
    Fenced,
    /// No active applied image is available to answer this read.
    #[error("partition reader requires an active applied journal image")]
    Unavailable,
    /// The partition has not been created in applied state.
    #[error("partition is absent from the applied journal image")]
    Partition,
    /// Policy expiration passed the requested offset; never skip implicitly.
    #[error("requested records expired; earliest retained offset is {earliest:?}")]
    RetentionGap {
        /// Earliest offset still visible under the committed retention policy.
        earliest: Offset,
    },
    /// The requested position is later than this broker's applied partition end.
    #[error("requested offset exceeds the applied end {committed_end:?}")]
    Ahead {
        /// Exclusive applied end at the rejected request.
        committed_end: Offset,
    },
    /// Invalid output bounds or a request exceeding its preallocated payload arena.
    #[error("record and part bounds must be nonzero and payload must fit the leased arena")]
    Limits,
    /// A whole record cannot fit the current record/part/payload allowance.
    #[error("next record exceeds read bounds: {bytes} bytes, {parts} parts")]
    RecordTooLarge {
        /// Exact opaque payload size of the next record.
        bytes: usize,
        /// Number of multipart descriptors, including empty parts.
        parts: usize,
    },
}

/// Seek position tied to one active journal generation and partition owner.
/// Copying this value neither pins a file nor allocates a payload buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartitionReadCursor {
    pub(super) scope: Scope,
    pub(super) generation: JournalGeneration,
    pub(super) partition: PartitionIncarnation,
    pub(super) owner_epoch: OwnerEpoch,
    pub(super) next: Offset,
    pub(super) observed: Prefix,
    pub(super) end: Offset,
    pub(super) retained_from: Offset,
}

impl PartitionReadCursor {
    /// Captured group authority; callers must recheck live authority on completion.
    pub const fn scope(self) -> Scope {
        self.scope
    }
    /// Journal writer incarnation, invalidated by replacement or reopen.
    pub const fn generation(self) -> JournalGeneration {
        self.generation
    }
    /// Selected partition incarnation.
    pub const fn partition(self) -> PartitionIncarnation {
        self.partition
    }
    /// Captured partition ownership fence.
    pub const fn owner_epoch(self) -> OwnerEpoch {
        self.owner_epoch
    }
    /// Next undelivered offset. This is not application-processing progress.
    pub const fn next_offset(self) -> Offset {
        self.next
    }
    /// Applied end captured by the latest completed command, not a latest read proof.
    pub const fn committed_end(self) -> Offset {
        self.end
    }
    /// Logical retention floor captured with that applied end.
    pub const fn retained_from(self) -> Offset {
        self.retained_from
    }
}

#[derive(Debug)]
pub(super) struct ReadRecord {
    pub(super) encoding: ozzy_proto::data::Encoding,
    pub(super) id: MessageId,
    pub(super) time_millis: u64,
    pub(super) parts: Range<usize>,
}

/// Bounded payload delivery retaining the original arena lease.
/// Empty output means caught up to the captured applied end. A late completion
/// still requires the caller's subscription and authority-generation checks.
#[derive(Debug)]
pub struct ReadPartition {
    pub(super) cursor: PartitionReadCursor,
    pub(super) first: Offset,
    pub(super) buffer: PartitionReadLease,
}

impl ReadPartition {
    /// Resume only after this delivery is admitted to the subscriber's queue.
    pub const fn cursor(&self) -> PartitionReadCursor {
        self.cursor
    }
    /// First returned partition offset, or the unchanged cursor for caught up.
    pub const fn first_offset(&self) -> Offset {
        self.first
    }
    /// Exact IDs and parts borrowing the bounded lease. No full operation pin.
    pub fn records(
        &self,
    ) -> impl ExactSizeIterator<
        Item = (
            MessageId,
            ozzy_proto::data::Encoding,
            impl ExactSizeIterator<Item = &[u8]> + Clone,
        ),
    > + Clone {
        self.buffer.records().iter().map(|record| {
            (
                record.id,
                record.encoding,
                self.buffer.parts()[record.parts.clone()]
                    .iter()
                    .map(|range| &self.buffer.read_bytes()[range.clone()]),
            )
        })
    }
    /// Append time of each returned record's batch, in Unix milliseconds, in
    /// record order.
    pub fn times(&self) -> impl ExactSizeIterator<Item = u64> + '_ {
        self.buffer
            .records()
            .iter()
            .map(|record| record.time_millis)
    }
    /// Clear the delivery and recover its original arena and admission lease.
    pub fn into_buffer(mut self) -> PartitionReadLease {
        self.buffer.clear();
        self.buffer
    }
}

impl ReplicaJournal {
    /// Resolve a confirmed history selector through detached bounded file jobs.
    /// Dropping the completion ends a search for a message ID.
    pub fn seek_reader(
        &mut self,
        ticket: ValidationTicket,
        partition: PartitionIncarnation,
        start: Start,
    ) -> Result<JournalCompletion<PartitionReadCursor>, SubmitError> {
        let permit = match start {
            Start::RecordId { .. } => Some(self.read_capacity.search()?),
            _ => None,
        };
        self.command(Gate::Free, async move |state, done, _| {
            let prepared = state.owner.prepare_seek(ticket, partition, start).await;
            work::detach(prepared, done, |prepared, done| match permit {
                Some(permit) => jobs::search(prepared, done, permit),
                None => jobs::seek(prepared, done),
            })
        })
    }

    /// Resolve a cursor directly against the owner's applied state, without I/O.
    /// `None` selects the applied end. Returns `Ok(None)` while the owner is busy;
    /// opening retains no subscriber slot, snapshot, or command completion.
    pub fn open_reader(
        &self,
        ticket: ValidationTicket,
        partition: PartitionIncarnation,
        from: Option<Offset>,
    ) -> Result<Option<PartitionReadCursor>, super::JournalError> {
        if self.execution.is_closed() {
            return Err(super::JournalError::Stopped);
        }
        if self.available_command_slots() == 0 {
            return Ok(None);
        }
        match &self.execution {
            super::execution::Execution::Normal(owner) => {
                owner.open_reader(ticket, partition, from).map(Some)
            }
            super::execution::Execution::Recovery(_) => Err(PartitionReadError::Unavailable.into()),
        }
    }

    /// The next offset of `partition` at the commit point `view` was
    /// installed with. `None` for a view this journal did not install, or
    /// while a command holds the owner.
    pub fn installed_end(&self, view: u64, partition: PartitionIncarnation) -> Option<Offset> {
        match &self.execution {
            super::execution::Execution::Normal(owner) => owner.installed_end(view, partition),
            super::execution::Execution::Recovery(_) => None,
        }
    }

    /// Read one committed coordinator image directly from the owner's applied
    /// state, without I/O or a command slot. A busy owner returns `WouldBlock`;
    /// the caller retries on its next turn.
    pub fn coordinator_group(
        &self,
        ticket: ValidationTicket,
        coordinator: PartitionIncarnation,
        name: &str,
    ) -> Result<Option<std::sync::Arc<ozzy_core::state::CoordinatorGroup>>, super::JournalError>
    {
        if self.execution.is_closed() {
            return Err(super::JournalError::Stopped);
        }
        if self.available_command_slots() == 0 {
            return Err(super::JournalError::WouldBlock);
        }
        match &self.execution {
            super::execution::Execution::Normal(owner) => {
                owner.coordinator_group(ticket, coordinator, name)
            }
            super::execution::Execution::Recovery(_) => Err(PartitionReadError::Unavailable.into()),
        }
    }

    /// Summarize committed partition state for diagnostics, without I/O.
    /// `None` while a command holds the owner, during recovery, or after a
    /// fault; the caller asks again later.
    pub fn facts(&self, partition: PartitionIncarnation) -> Option<super::PartitionFacts> {
        match &self.execution {
            super::execution::Execution::Normal(owner) if !self.execution.is_closed() => {
                owner.facts(partition).ok().flatten()
            }
            _ => None,
        }
    }

    /// Read available confirmed records into an empty leased arena.
    /// Backpressure returns that arena unchanged. Dropping an admitted completion
    /// does not cancel disk execution; it releases the finished output safely.
    pub fn read_partition(
        &mut self,
        cursor: PartitionReadCursor,
        limits: PartitionReadLimits,
        buffer: impl Into<PartitionReadLease>,
    ) -> Result<JournalCompletion<ReadPartition>, Rejected<PartitionReadLease>> {
        self.submit_partition_read(cursor, limits, buffer.into(), delivery::ReadReply::Copied)
    }

    /// Resident selections go straight to the application thread. Cold reads
    /// run as a bounded detached read job and keep arena ownership.
    pub(crate) fn read_delivery(
        &mut self,
        cursor: PartitionReadCursor,
        limits: PartitionReadLimits,
        buffer: PartitionReadLease,
    ) -> Result<JournalCompletion<delivery::ReadDelivery>, Rejected<PartitionReadLease>> {
        self.submit_partition_read(cursor, limits, buffer, delivery::ReadReply::Direct)
    }

    fn submit_partition_read<T: 'static>(
        &mut self,
        cursor: PartitionReadCursor,
        limits: PartitionReadLimits,
        buffer: PartitionReadLease,
        reply: impl FnOnce(
            crate::completion::Sender<Result<T, super::JournalError>>,
        ) -> delivery::ReadReply
        + 'static,
    ) -> Result<JournalCompletion<T>, Rejected<PartitionReadLease>> {
        let read_permit = match self.read_capacity.read() {
            Ok(permit) => permit,
            Err(reason) => {
                return Err(Rejected {
                    reason,
                    value: buffer,
                });
            }
        };
        self.submit(
            buffer,
            |_| Gate::Free,
            async move |state, (buffer, done), _| {
                let (done, permit) = done.into_parts();
                let done = reply(done);
                let read = match state.owner.prepare_read(cursor, limits, buffer) {
                    Ok(read) => read,
                    Err(error) => return work::Outcome::done(done.finish(Err(error), permit)),
                };
                // Records in memory need no job, so the caller gets them now.
                let (read, done) = match done {
                    delivery::ReadReply::Direct(done) => match read.read_resident() {
                        Ok(read) => {
                            let read = state.owner.complete_delivery(read);
                            let read = read.map(super::OwnedPartitionDelivery::into_native);
                            drop(read_permit);
                            return work::Outcome::done(finish_read(done, read, permit));
                        }
                        Err(cold) => (cold, delivery::ReadReply::Direct(done)),
                    },
                    copied @ delivery::ReadReply::Copied(_) => (read, copied),
                };
                work::Outcome::job(jobs::read(read, done, permit, read_permit))
            },
        )
    }
}
