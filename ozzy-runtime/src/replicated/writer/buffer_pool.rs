//! Reused buffers for copied record payloads.

use bytes::{Bytes, BytesMut};
use std::collections::VecDeque;

/// Copies payloads into shared 64 KiB buffers, so a copied record is a slice
/// of a buffer instead of its own allocation. The owner thread that drops a
/// confirmed record then only lowers the buffer's reference count, and the
/// caller reuses a buffer once every record in it is gone.
///
/// The pool holds at most `max_buffers`. With all of them in use, or for a
/// record over a quarter buffer, a copy gets its own allocation as before.
/// One record left in a buffer keeps that whole buffer, so the pool bounds
/// this retained memory, not the pending budget.
#[derive(Debug)]
pub(crate) struct BufferPool {
    /// Buffer that takes the next copies; `None` while every buffer is in use.
    current: Option<BytesMut>,
    /// Used buffers in rotation order. Records mostly leave in that order.
    used: VecDeque<BytesMut>,
    buffers: usize,
    max_buffers: usize,
}

impl BufferPool {
    pub(crate) const BUFFER_BYTES: usize = 64 * 1024;
    /// Largest record copied into a pool buffer.
    pub(crate) const MAX_RECORD_BYTES: usize = Self::BUFFER_BYTES / 4;
    /// Pool size for a producer handle without a pending budget.
    const UNBOUNDED_BYTES: usize = 4 * 1024 * 1024;

    /// A pool that can hold `pending_bytes` of records, or 4 MiB without a
    /// pending budget.
    pub(crate) fn new(pending_bytes: Option<usize>) -> Self {
        let bytes = pending_bytes.unwrap_or(Self::UNBOUNDED_BYTES);
        Self {
            current: None,
            used: VecDeque::new(),
            buffers: 0,
            max_buffers: bytes.div_ceil(Self::BUFFER_BYTES).max(1),
        }
    }

    /// An immutable copy of a record's `parts`, one after the other, of `bytes`
    /// in total.
    pub(crate) fn copy(&mut self, parts: &[&[u8]], bytes: usize) -> Bytes {
        if bytes <= Self::MAX_RECORD_BYTES
            && let Some(buffer) = self.buffer(bytes)
        {
            for part in parts {
                buffer.extend_from_slice(part);
            }
            return buffer.split().freeze();
        }
        super::record::concat(parts, bytes)
    }

    /// A buffer with room for `len` bytes, if the pool has one.
    fn buffer(&mut self, len: usize) -> Option<&mut BytesMut> {
        if self
            .current
            .as_ref()
            .is_none_or(|buffer| buffer.capacity() < len)
        {
            self.rotate();
        }
        self.current
            .as_mut()
            .filter(|buffer| buffer.capacity() >= len)
    }

    /// Retire the current buffer and take the oldest free one, or a new one
    /// while the pool has room. A used buffer at the front goes to the back,
    /// so one long-held record cannot block the buffers behind it.
    fn rotate(&mut self) {
        if let Some(full) = self.current.take() {
            self.used.push_back(full);
        }
        if let Some(mut oldest) = self.used.pop_front() {
            if oldest.try_reclaim(Self::BUFFER_BYTES) {
                self.current = Some(oldest);
                self.trim();
                return;
            }
            self.used.push_back(oldest);
        }
        if self.buffers < self.max_buffers {
            self.buffers += 1;
            self.current = Some(BytesMut::with_capacity(Self::BUFFER_BYTES));
        }
    }

    /// Free one more idle buffer, so the pool shrinks back after a burst.
    fn trim(&mut self) {
        if self
            .used
            .front_mut()
            .is_some_and(|buffer| buffer.try_reclaim(Self::BUFFER_BYTES))
        {
            self.used.pop_front();
            self.buffers -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RECORD: usize = 1000;
    const PER_BUFFER: usize = BufferPool::BUFFER_BYTES / RECORD;

    fn copy(pool: &mut BufferPool, record: &[u8]) -> Bytes {
        pool.copy(&[record], record.len())
    }

    fn within(record: &Bytes, buffer: &Bytes) -> bool {
        let start = buffer.as_ptr() as usize;
        let at = record.as_ptr() as usize;
        at >= start && at + record.len() <= start + BufferPool::BUFFER_BYTES
    }

    #[test]
    fn copies_fill_one_buffer_in_order() {
        let mut pool = BufferPool::new(None);
        let records: Vec<Bytes> = (0..PER_BUFFER)
            .map(|i| copy(&mut pool, &[i as u8; RECORD]))
            .collect();
        for (i, record) in records.iter().enumerate() {
            assert_eq!(record.as_ref(), &[i as u8; RECORD]);
            assert!(within(record, &records[0]));
        }
        assert_eq!(pool.buffers, 1);
        let next = copy(&mut pool, &[9; RECORD]);
        assert!(!within(&next, &records[0]));
        assert_eq!(pool.buffers, 2);
    }

    #[test]
    fn a_buffer_returns_once_its_records_are_gone() {
        let mut pool = BufferPool::new(Some(2 * BufferPool::BUFFER_BYTES));
        let first: Vec<Bytes> = (0..PER_BUFFER)
            .map(|_| copy(&mut pool, &[1; RECORD]))
            .collect();
        let start = first[0].clone();
        let second: Vec<Bytes> = (0..PER_BUFFER)
            .map(|_| copy(&mut pool, &[2; RECORD]))
            .collect();
        drop(first);
        // `start` still holds the first buffer: the pool is full, so copies
        // get their own allocations and keep their bytes.
        let own = copy(&mut pool, &[3; RECORD]);
        assert!(!within(&own, &start) && !within(&own, &second[0]));
        assert_eq!(own.as_ref(), &[3; RECORD]);
        let start_address = start.as_ptr();
        drop(start);
        // Each copy checks the next buffer in turn, so the first comes back
        // within one rotation over the pool.
        let copies: Vec<Bytes> = (0..2).map(|_| copy(&mut pool, &[4; RECORD])).collect();
        assert!(copies.iter().any(|copy| copy.as_ptr() == start_address));
        assert!(copies.iter().all(|copy| copy.as_ref() == [4; RECORD]));
        assert_eq!(pool.buffers, 2);
        assert!(second.iter().all(|record| record.as_ref() == [2; RECORD]));
    }

    #[test]
    fn a_held_buffer_does_not_block_the_ones_behind_it() {
        let mut pool = BufferPool::new(Some(3 * BufferPool::BUFFER_BYTES));
        let held = copy(&mut pool, &[1; RECORD]);
        for _ in 1..PER_BUFFER {
            drop(copy(&mut pool, &[1; RECORD]));
        }
        let second: Vec<Bytes> = (0..PER_BUFFER)
            .map(|_| copy(&mut pool, &[2; RECORD]))
            .collect();
        let second_address = second[0].as_ptr();
        drop(second);
        let third: Vec<Bytes> = (0..PER_BUFFER)
            .map(|_| copy(&mut pool, &[3; RECORD]))
            .collect();
        // The first buffer is held, so the rotation moves past it.
        let reused = copy(&mut pool, &[4; RECORD]);
        assert_eq!(reused.as_ptr(), second_address);
        assert_eq!(held.as_ref(), &[1; RECORD]);
        assert!(third.iter().all(|record| record.as_ref() == [3; RECORD]));
    }

    #[test]
    fn idle_buffers_are_freed_one_per_rotation() {
        let mut pool = BufferPool::new(None);
        let burst: Vec<Bytes> = (0..4 * PER_BUFFER)
            .map(|_| copy(&mut pool, &[1; RECORD]))
            .collect();
        assert_eq!(pool.buffers, 4);
        drop(burst);
        for _ in 0..4 * PER_BUFFER {
            drop(copy(&mut pool, &[2; RECORD]));
        }
        assert!(pool.buffers <= 2, "{} buffers", pool.buffers);
    }

    #[test]
    fn large_records_get_their_own_allocation() {
        let mut pool = BufferPool::new(None);
        let input = vec![5; BufferPool::MAX_RECORD_BYTES + 1];
        assert_eq!(copy(&mut pool, &input), input);
        assert_eq!(pool.buffers, 0);
        let input = vec![6; BufferPool::MAX_RECORD_BYTES];
        assert_eq!(copy(&mut pool, &input), input);
        assert_eq!(pool.buffers, 1);
    }
}
