//! One producer handle's bound on admitted, unconfirmed bytes across all its
//! partitions. Per-partition intake bounds multiply with the partition count;
//! this caps the sum, so a saturated SDK owner makes producers wait in `send`
//! instead of queueing ever more records behind it.

use crate::signal::StateSignal;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Debug)]
pub(crate) struct PendingBudget {
    used: AtomicUsize,
    capacity: usize,
    changed: StateSignal,
}

impl PendingBudget {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            used: AtomicUsize::new(0),
            capacity,
            changed: StateSignal::default(),
        }
    }

    /// Charge `bytes`. An empty budget admits any record, so a record larger
    /// than the bound still progresses.
    #[allow(
        deprecated,
        reason = "Atomic::try_update requires Rust 1.95; MSRV is 1.93"
    )]
    fn try_acquire(&self, bytes: usize) -> bool {
        self.used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                let total = used.checked_add(bytes)?;
                (used == 0 || total <= self.capacity).then_some(total)
            })
            .is_ok()
    }

    /// Charge `bytes` if they fit now.
    pub(crate) fn try_charge(&self, bytes: usize) -> Option<Charge<'_>> {
        // Lazily: a charge built for a failed attempt would release on drop.
        self.try_acquire(bytes).then(|| Charge {
            budget: self,
            bytes,
        })
    }

    /// Wait until `bytes` fit, then charge them. Dropping the charge before
    /// [`Charge::admitted`] returns the bytes.
    pub(crate) async fn acquire(&self, bytes: usize) -> Charge<'_> {
        loop {
            let seen = self.changed.generation();
            if self.try_acquire(bytes) {
                return Charge {
                    budget: self,
                    bytes,
                };
            }
            self.changed.changed_after(seen).await;
        }
    }

    /// Return bytes of confirmed, failed, or abandoned records.
    pub(crate) fn release(&self, bytes: usize) {
        if bytes != 0 {
            let previous = self.used.fetch_sub(bytes, Ordering::AcqRel);
            debug_assert!(previous >= bytes, "pending release exceeds admission");
            self.changed.notify_changed();
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    #[cfg(test)]
    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Acquire)
    }
}

/// Bytes charged for one record until its admission takes them over.
#[must_use]
pub(crate) struct Charge<'a> {
    budget: &'a PendingBudget,
    bytes: usize,
}

impl Charge<'_> {
    /// The record was admitted; its queue entry now owns the charge.
    pub(crate) fn admitted(self) {
        std::mem::forget(self);
    }
}

impl Drop for Charge<'_> {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

/// Sums releases per budget, so a confirmation returns one release per
/// producer handle instead of one per record.
#[derive(Default)]
pub(super) struct Releases {
    current: Option<(Arc<PendingBudget>, usize)>,
}

impl Releases {
    pub(super) fn add(&mut self, budget: &Arc<PendingBudget>, bytes: usize) {
        match &mut self.current {
            Some((current, sum)) if Arc::ptr_eq(current, budget) => *sum += bytes,
            _ => {
                self.flush();
                self.current = Some((budget.clone(), bytes));
            }
        }
    }

    pub(super) fn flush(&mut self) {
        if let Some((budget, bytes)) = self.current.take() {
            budget.release(bytes);
        }
    }
}

impl Drop for Releases {
    fn drop(&mut self) {
        self.flush();
    }
}

#[cfg(all(test, not(ozzy_loom)))]
mod tests {
    use super::*;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    fn poll<T>(future: std::pin::Pin<&mut impl Future<Output = T>>) -> Poll<T> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn budget_bounds_pending_bytes_but_admits_one_oversized_record() {
        let budget = PendingBudget::new(100);
        let Poll::Ready(first) = poll(pin!(budget.acquire(60))) else {
            panic!("an empty budget admits");
        };
        first.admitted();
        let mut blocked = pin!(budget.acquire(50));
        assert!(poll(blocked.as_mut()).is_pending());
        budget.release(60);
        let Poll::Ready(charge) = poll(blocked) else {
            panic!("released bytes admit the waiter");
        };
        assert_eq!(budget.used(), 50);
        // A dropped charge returns its bytes.
        drop(charge);
        assert_eq!(budget.used(), 0);
        let Poll::Ready(large) = poll(pin!(budget.acquire(500))) else {
            panic!("an empty budget admits an oversized record");
        };
        large.admitted();
        assert_eq!(budget.used(), 500);
    }

    #[test]
    fn failed_try_charge_takes_and_returns_nothing() {
        let budget = PendingBudget::new(10);
        budget.try_charge(10).unwrap().admitted();
        assert!(budget.try_charge(1).is_none());
        assert_eq!(budget.used(), 10);
    }

    #[test]
    fn releases_sum_per_budget() {
        let (first, second) = (
            Arc::new(PendingBudget::new(1000)),
            Arc::new(PendingBudget::new(1000)),
        );
        for budget in [&first, &second] {
            if let Poll::Ready(charge) = poll(pin!(budget.acquire(300))) {
                charge.admitted();
            }
        }
        let mut releases = Releases::default();
        releases.add(&first, 100);
        releases.add(&first, 50);
        releases.add(&second, 300);
        assert_eq!(first.used(), 150);
        drop(releases);
        assert_eq!((first.used(), second.used()), (150, 0));
    }
}
