//! Wakes that reach an owner only while it waits for them.

#[cfg(all(test, ozzy_loom))]
use loom::sync::atomic::{AtomicU8, Ordering};
#[cfg(not(all(test, ozzy_loom)))]
use std::sync::atomic::{AtomicU8, Ordering};

const WANTED: u8 = 1;
const PUBLISHED: u8 = 2;

/// Whether an owner waits for work that other threads publish. A producer
/// publishes its work, then calls `publish`, and wakes the owner only if it
/// waits. An owner that starts to wait calls `want`, then checks for work.
/// Both change one word with a read-modify-write, so one of them sees the
/// other: the producer sees the wait, or the owner's check sees the work.
/// While the owner does not wait, published work costs no wake and waits for
/// the owner's next check.
#[derive(Debug, Default)]
pub(crate) struct Wanted(AtomicU8);

impl Wanted {
    /// Start waiting, then check for work.
    pub(crate) fn want(&self) {
        self.0.fetch_or(WANTED, Ordering::AcqRel);
    }

    /// Stop waiting. Work published from now on waits for the next check.
    pub(crate) fn ignore(&self) {
        if self.0.load(Ordering::Relaxed) & WANTED != 0 {
            self.0.fetch_and(!WANTED, Ordering::Relaxed);
        }
    }

    /// After publishing work: whether to wake the owner.
    pub(crate) fn publish(&self) -> bool {
        self.0.fetch_or(PUBLISHED, Ordering::AcqRel) & WANTED != 0
    }

    /// Whether work was published since the last call. The owner takes this
    /// before it checks for work, so later work sets it again.
    pub(crate) fn take_published(&self) -> bool {
        self.0.fetch_and(!PUBLISHED, Ordering::AcqRel) & PUBLISHED != 0
    }

    /// After publishing work: whether to wake the owners that wait, which
    /// ends their wait. Each raises it again before its next check.
    pub(crate) fn take(&self) -> bool {
        self.0.fetch_and(!WANTED, Ordering::AcqRel) & WANTED != 0
    }
}
