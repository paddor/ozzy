//! A turn that comes due once per interval.

use std::time::Duration;

/// When a periodic turn is next due, and the interval that sets it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Periodic {
    interval: Duration,
    next: Duration,
}

impl Periodic {
    /// The first turn is due one interval after start.
    pub(super) const fn new(interval: Duration) -> Self {
        Self {
            interval,
            next: interval,
        }
    }

    pub(super) const fn next(&self) -> Duration {
        self.next
    }

    /// A turn started at `now`; the next is due one interval later.
    pub(super) fn restart(&mut self, now: Duration) {
        self.next = now.saturating_add(self.interval);
    }

    /// Turns come once per `interval` from now on.
    pub(super) fn pace(&mut self, interval: Duration, now: Duration) {
        self.interval = interval;
        self.next = self.next.min(now.saturating_add(interval));
    }

    /// The next turn is not due before `next`.
    pub(super) fn defer(&mut self, next: Duration) {
        self.next = self.next.max(next);
    }

    /// The next turn is due at `next` if it was due later.
    pub(super) fn hasten(&mut self, next: Duration) {
        self.next = self.next.min(next);
    }

    /// The turn left work behind: due again right away.
    pub(super) fn repeat(&mut self, now: Duration) {
        self.next = now;
    }
}
