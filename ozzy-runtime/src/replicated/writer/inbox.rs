//! Unbatched inbox bounded by records and owned body/table bytes. Capacity returns at
//! request preparation, never ACK.

use crate::signal::StateSignal;
#[cfg(all(test, ozzy_loom))]
use loom::sync::atomic::{AtomicUsize, Ordering, fence};
use std::sync::Arc;
#[cfg(not(all(test, ozzy_loom)))]
use std::sync::atomic::{AtomicUsize, Ordering, fence};

#[derive(Debug)]
pub(super) struct Inbox {
    queued: AtomicUsize,
    queued_bytes: AtomicUsize,
    pub(super) capacity: usize,
    pub(super) capacity_bytes: usize,
    changed: Arc<StateSignal>,
    /// What fills the batch that the driver collects, see [`Self::collect`].
    /// No records: it collects none.
    full_records: AtomicUsize,
    full_bytes: AtomicUsize,
}

impl Inbox {
    pub(super) fn new(capacity: usize, capacity_bytes: usize, changed: Arc<StateSignal>) -> Self {
        Self {
            queued: AtomicUsize::new(0),
            queued_bytes: AtomicUsize::new(0),
            capacity,
            capacity_bytes,
            changed,
            full_records: AtomicUsize::new(0),
            full_bytes: AtomicUsize::new(0),
        }
    }

    /// The driver has a partial batch and an APPEND on its way. Until that is
    /// confirmed it can send nothing before `records` or `bytes` are queued,
    /// so no record before those needs to wake it.
    pub(super) fn collect(&self, records: usize, bytes: usize) {
        self.full_bytes.store(bytes, Ordering::Relaxed);
        self.full_records.store(records, Ordering::Release);
    }

    /// The driver wants every record again. Call this before looking for
    /// records: the fence pairs with the one of [`crate::signal::DataSignal`],
    /// so the driver finds each record that did not wake it.
    pub(super) fn collected(&self) {
        if self.full_records.load(Ordering::Relaxed) != 0 {
            self.full_records.store(0, Ordering::Relaxed);
            fence(Ordering::SeqCst);
        }
    }

    /// Whether the driver can do something with what is queued.
    pub(super) fn useful(&self) -> bool {
        let records = self.full_records.load(Ordering::Acquire);
        records == 0
            || self.queued.load(Ordering::Acquire) >= records
            || self.queued_bytes.load(Ordering::Acquire) >= self.full_bytes.load(Ordering::Relaxed)
    }

    /// Reserve one record of `bytes`. An empty inbox admits any permitted
    /// record, so a record larger than the byte bound still progresses.
    #[allow(
        deprecated,
        reason = "Atomic::try_update requires Rust 1.95; MSRV is 1.93"
    )]
    pub(super) fn reserve(&self, bytes: usize) -> Option<Reservation<'_>> {
        let previous = self
            .queued
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |queued| {
                (queued < self.capacity).then(|| queued + 1)
            })
            .ok()?;
        let fits = self
            .queued_bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |queued| {
                let total = queued.checked_add(bytes)?;
                (queued == 0 || total <= self.capacity_bytes).then_some(total)
            });
        if fits.is_err() {
            self.queued.fetch_sub(1, Ordering::AcqRel);
            // Only a reservation that filled the count bound can have turned
            // another sender away. Waking every waiter here would let two
            // senders over the byte bound wake each other without end.
            if previous + 1 == self.capacity {
                self.changed.notify_changed();
            }
            return None;
        }
        Some(Reservation {
            inbox: self,
            bytes,
            published: false,
        })
    }

    pub(super) fn available(&self, bytes: usize) -> bool {
        let queued_bytes = self.queued_bytes.load(Ordering::Acquire);
        self.queued.load(Ordering::Acquire) < self.capacity
            && (queued_bytes == 0
                || queued_bytes
                    .checked_add(bytes)
                    .is_some_and(|total| total <= self.capacity_bytes))
    }

    pub(super) fn release(&self, count: usize, bytes: usize) {
        if count != 0 {
            let previous = self.queued.fetch_sub(count, Ordering::AcqRel);
            assert!(previous >= count, "inbox release exceeds admission");
            let previous = self.queued_bytes.fetch_sub(bytes, Ordering::AcqRel);
            assert!(previous >= bytes, "inbox byte release exceeds admission");
            self.changed.notify_changed();
        }
    }

    #[cfg(test)]
    pub(super) fn used(&self) -> usize {
        self.queued.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(super) fn used_bytes(&self) -> usize {
        self.queued_bytes.load(Ordering::Acquire)
    }
}

pub(super) struct Reservation<'a> {
    inbox: &'a Inbox,
    bytes: usize,
    published: bool,
}

impl Reservation<'_> {
    pub(super) fn publish(mut self) {
        self.published = true;
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if !self.published {
            self.inbox.release(1, self.bytes);
        }
    }
}
