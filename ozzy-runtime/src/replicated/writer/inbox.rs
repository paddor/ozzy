//! Unbatched inbox bounded by records and owned body/table bytes. Capacity returns at
//! request preparation, never ACK.

use crate::signal::StateSignal;
#[cfg(all(test, ozzy_loom))]
use loom::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};
use std::sync::Arc;
#[cfg(not(all(test, ozzy_loom)))]
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering, fence};

/// What fills the batch that the driver collects: so many records or bytes in
/// the queue, or a record of the other kind, since no batch mixes scheduled
/// records with immediate ones.
#[derive(Clone, Copy, Debug)]
pub(super) struct Fill {
    pub(super) records: usize,
    pub(super) bytes: usize,
    pub(super) scheduled: bool,
}

#[derive(Debug)]
pub(super) struct Inbox {
    queued: AtomicUsize,
    queued_bytes: AtomicUsize,
    pub(super) capacity: usize,
    pub(super) capacity_bytes: usize,
    changed: Arc<StateSignal>,
    /// The [`Fill`] of the batch that the driver collects. No records: it
    /// collects none.
    full_records: AtomicUsize,
    full_bytes: AtomicUsize,
    scheduled: AtomicBool,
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
            scheduled: AtomicBool::new(false),
        }
    }

    /// The driver has a partial batch and an APPEND on its way. Until that is
    /// confirmed it can send nothing before `fill` is queued, so no record
    /// before that needs to wake it.
    pub(super) fn collect(&self, fill: Fill) {
        self.full_bytes.store(fill.bytes, Ordering::Relaxed);
        self.scheduled.store(fill.scheduled, Ordering::Relaxed);
        self.full_records.store(fill.records, Ordering::Release);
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

    /// Whether the driver can do something with what is queued, now that a
    /// record was added that is `scheduled` or not.
    pub(super) fn useful(&self, scheduled: bool) -> bool {
        let records = self.full_records.load(Ordering::Acquire);
        records == 0
            || self.scheduled.load(Ordering::Relaxed) != scheduled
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
