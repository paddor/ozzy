//! One read arena per reader, returned even when a queued completion is canceled.

use std::ops::{Deref, DerefMut};
use std::{cell::RefCell, rc::Rc, sync::Arc};

use super::{PartitionReadLimits, ReadRecord};
use crate::replica_journal::{AppendBuffer, JournalError};
use crate::returning::{Lent, LentSlot, Returning};
use futures::task::AtomicWaker;

/// Descriptors an arena keeps between reads. Each reader of each partition has an
/// arena, and most of them copy little or nothing.
const KEPT: usize = 64;

#[derive(Debug)]
struct Arena {
    buffer: AppendBuffer,
    records: Vec<ReadRecord>,
    parts: Vec<std::ops::Range<usize>>,
    bounds: Option<(usize, usize)>,
}

impl Arena {
    fn new(buffer: AppendBuffer) -> Self {
        Self {
            buffer,
            records: Vec::new(),
            parts: Vec::new(),
            bounds: None,
        }
    }

    fn clear(&mut self) {
        self.buffer.clear();
        empty(&mut self.records);
        empty(&mut self.parts);
    }

    fn check(&self, limits: PartitionReadLimits) -> Result<(), JournalError> {
        if self.bounds.is_some_and(|(records, parts)| {
            limits.max_records > records || limits.max_parts > parts
        }) {
            return Err(super::PartitionReadError::Limits.into());
        }
        Ok(())
    }
}

fn empty<T>(descriptors: &mut Vec<T>) {
    descriptors.clear();
    descriptors.shrink_to(KEPT);
}

/// What the records of one stored group take in an arena.
#[derive(Debug, Clone, Copy, Default)]
pub(in crate::replica_journal) struct Room {
    pub(in crate::replica_journal) records: usize,
    pub(in crate::replica_journal) parts: usize,
    pub(in crate::replica_journal) bytes: usize,
}

/// The pool a leased arena returns to. A standalone arena has none. Boxed: the
/// return lane has places for many.
type Pooled = Option<LentSlot<Box<Arena>, AtomicWaker>>;

/// Shared handle to exactly one read arena. Cloning the handle
/// does not create another arena or permit concurrent use of its mutable bytes.
#[derive(Debug, Clone)]
pub(crate) struct PartitionReadBuffer(Rc<RefCell<Lent<Box<Arena>, AtomicWaker>>>);

impl PartitionReadBuffer {
    pub(crate) fn new(
        buffer: AppendBuffer,
        limits: PartitionReadLimits,
        wake: Arc<AtomicWaker>,
    ) -> Self {
        let mut arena = Box::new(Arena::new(buffer));
        arena.bounds = Some((limits.max_records, limits.max_parts));
        Self(Rc::new(RefCell::new(Lent::new(arena, wake))))
    }

    /// Whether [`Self::try_lease`] would get the arena. If not, its return wakes
    /// the owner.
    pub(crate) fn is_free(&self) -> bool {
        self.0.borrow_mut().is_home()
    }

    /// Take the existing arena when no disk command or delivery still owns it.
    /// The lease reserves its return slot now, so dropping it cannot fail.
    pub(crate) fn try_lease(&self) -> Option<PartitionReadLease> {
        let (arena, slot) = self.0.borrow_mut().try_lend()?;
        Some(PartitionReadLease(Returning::new(arena, Some(slot))))
    }
}

/// Exclusive arena ownership through command, completion and delivery. Dropping
/// a pooled lease empties the arena, returns it, and wakes its owner. Its payload
/// memory is free again then, not when the reader reads next, which may be never.
/// Payload and descriptors are reserved for the records a read copies.
#[derive(Debug)]
pub struct PartitionReadLease(Returning<Box<Arena>, Pooled>);

impl Drop for PartitionReadLease {
    fn drop(&mut self) {
        self.0.clear();
    }
}

impl From<AppendBuffer> for PartitionReadLease {
    fn from(buffer: AppendBuffer) -> Self {
        Self(Returning::new(Box::new(Arena::new(buffer)), None))
    }
}

impl Deref for PartitionReadLease {
    type Target = AppendBuffer;
    fn deref(&self) -> &Self::Target {
        &self.0.buffer
    }
}

impl DerefMut for PartitionReadLease {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.0.buffer
    }
}

impl PartitionReadLease {
    /// Clear payload and descriptors for another read.
    pub fn clear(&mut self) {
        self.0.clear();
    }

    pub(in crate::replica_journal) fn records(&self) -> &[ReadRecord] {
        &self.0.records
    }

    pub(super) fn parts(&self) -> &[std::ops::Range<usize>] {
        &self.0.parts
    }

    /// Whether the arena may take a read within `limits`.
    pub(in crate::replica_journal) fn check(
        &self,
        limits: PartitionReadLimits,
    ) -> Result<(), JournalError> {
        self.0.check(limits)
    }

    /// Reserve room for the records about to be copied from one stored group.
    pub(in crate::replica_journal) fn reserve(&mut self, room: Room) -> Result<(), JournalError> {
        let arena = &mut *self.0;
        arena
            .records
            .try_reserve(room.records)
            .and_then(|()| arena.parts.try_reserve(room.parts))
            .map_err(|_| JournalError::AppendCapacity)?;
        arena.buffer.reserve_read_parts(room.bytes)
    }

    pub(in crate::replica_journal) fn push_view(
        &mut self,
        record: &ozzy_journal_segment::RecordView<'_>,
        time_millis: u64,
    ) -> Result<(), JournalError> {
        let arena = &mut *self.0;
        let first = arena.parts.len();
        for part in record.parts() {
            arena.parts.push(arena.buffer.push_read_part(part)?);
        }
        arena.records.push(ReadRecord {
            encoding: record.encoding(),
            id: record.message_id(),
            time_millis,
            parts: first..arena.parts.len(),
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ozzy_replication::{JournalGeneration, PipelineLimits};

    #[tokio::test]
    async fn a_canceled_completion_returns_the_arena_without_its_contents() {
        let permit = Arc::new(tokio::sync::Semaphore::new(1))
            .acquire_owned()
            .await
            .unwrap();
        let buffer = AppendBuffer::new(
            JournalGeneration(1),
            PipelineLimits {
                max_operations: 1,
                max_body_bytes: 4096,
            },
            permit,
        );
        let limits = PartitionReadLimits {
            max_records: 1000,
            max_parts: 2000,
            max_payload_bytes: 4096,
        };
        let pool = PartitionReadBuffer::new(buffer, limits, Arc::new(AtomicWaker::new()));
        let mut lease = pool.try_lease().unwrap();
        lease.check(limits).unwrap();
        // Only the records of a read take room, not its limits.
        assert_eq!(lease.0.records.capacity(), 0);
        lease
            .reserve(Room {
                records: 500,
                parts: 900,
                bytes: 13,
            })
            .unwrap();
        lease.push_read_part(b"pending bytes").unwrap();
        assert!(pool.try_lease().is_none());
        let (done, completion) = crate::completion::channel();
        drop(completion);
        drop(done.send(lease));
        // Seen before another lease clears it.
        let (arena, slot) = pool.0.borrow_mut().try_lend().unwrap();
        assert_eq!(arena.buffer.body_bytes(), 0);
        assert!(arena.records.capacity() <= KEPT && arena.parts.capacity() <= KEPT);
        drop(Returning::new(arena, Some(slot)));
        let returned = pool.try_lease().unwrap();
        assert!(
            returned
                .check(PartitionReadLimits {
                    max_records: 1001,
                    ..limits
                })
                .is_err()
        );
    }
}
