//! Only the unique owner publishes progress or seals terminal failure.

use super::{ProcessingIdentity, ProgressError};
use crate::{signal::StateSignal, wanted::Wanted};
use std::{mem::size_of, sync::Arc, time::Duration};
use tokio::sync::OwnedSemaphorePermit;

#[cfg(all(test, ozzy_loom))]
use loom::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(not(all(test, ozzy_loom)))]
use std::sync::{
    OnceLock,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
#[cfg(all(test, ozzy_loom))]
#[path = "../writer/progress/once_lock.rs"]
mod once_lock;
#[cfg(all(test, ozzy_loom))]
use once_lock::OnceLock;

/// What a window, its owner, and its observers share. The three cursors are
/// exclusive ends.
#[derive(Debug)]
struct Shared {
    identity: ProcessingIdentity,
    /// The broker has stored progress up to here.
    confirmed: AtomicU64,
    /// Every record before it was processed, so it may be committed.
    submitted: AtomicU64,
    delivered: AtomicU64,
    /// The source is draining: commit without the pacing interval.
    flushing: AtomicBool,
    /// The submitted cursor that ends the owner's current pacing interval.
    early: AtomicU64,
    /// The owner waits for a submission, or paces for one past `early`; only
    /// then does one ring `changed`. Observers wait for confirmations, which
    /// always ring.
    submissions: Wanted,
    /// Why the window should end, as its caller asked. The owner then drops
    /// what it does and sets `failure`. A commit it has already sent may still
    /// take effect at the broker.
    closing: OnceLock<ProgressError>,
    /// Why it ended. The owner sets it after its last confirmation, so what is
    /// unconfirmed then stays so.
    failure: OnceLock<ProgressError>,
    changed: StateSignal,
    // A token or pending confirmation keeps this reservation until its last alias.
    _permit: Option<OwnedSemaphorePermit>,
}

pub(super) const RESERVATION_BYTES: usize = size_of::<Shared>() + 2 * size_of::<usize>();

/// Mutable publisher is never cloned or shared. Confirmation and failure are
/// ordered by its owner; observers cannot race another writer into the prefix.
#[derive(Debug)]
pub(crate) struct Publisher {
    shared: Arc<Shared>,
    activity: Option<Arc<StateSignal>>,
    interval: Duration,
    batch: u64,
}

/// The caller owns this single cumulative intent writer. Tokens and futures
/// hold only observers, so neither can submit or close another window.
#[derive(Debug)]
pub(super) struct Submission {
    shared: Arc<Shared>,
    cursor: u64,
}

/// Immutable identity plus independently readable published state.
#[derive(Debug, Clone)]
pub(crate) struct Observer(Arc<Shared>);

impl Publisher {
    /// A window's owner and its single submission writer.
    pub(super) fn new(
        identity: ProcessingIdentity,
        cursor: u64,
        permit: Option<OwnedSemaphorePermit>,
    ) -> (Self, Submission) {
        let shared = Arc::new(Shared {
            identity,
            confirmed: AtomicU64::new(cursor),
            submitted: AtomicU64::new(cursor),
            delivered: AtomicU64::new(cursor),
            flushing: AtomicBool::new(false),
            early: AtomicU64::new(u64::MAX),
            submissions: Wanted::default(),
            closing: OnceLock::new(),
            failure: OnceLock::new(),
            changed: StateSignal::default(),
            _permit: permit,
        });
        let submission = Submission {
            shared: shared.clone(),
            cursor,
        };
        let publisher = Self {
            shared,
            activity: None,
            interval: Duration::ZERO,
            batch: u64::MAX,
        };
        (publisher, submission)
    }

    /// Fan confirmations and closure into one reader/membership wakeup.
    pub(crate) fn notify_on(&mut self, activity: Arc<StateSignal>) {
        self.activity = Some(activity);
    }

    /// Start commit requests `interval` apart while fewer than `batch`
    /// submitted records wait for one, and at once when the window flushes.
    /// A zero interval, the default, sends whenever the last one confirmed.
    pub(crate) fn pace_every(&mut self, interval: Duration, batch: u64) {
        self.interval = interval;
        self.batch = batch.max(1);
    }

    pub(super) fn interval(&self) -> Duration {
        self.interval
    }

    /// Generation of the owner's wakeup, for models of its waits.
    #[cfg(all(test, ozzy_loom))]
    pub(super) fn changes(&self) -> u64 {
        self.shared.changed.generation()
    }

    fn notify(&self) {
        self.shared.changed.notify_changed();
        if let Some(activity) = &self.activity {
            activity.notify_changed();
        }
    }

    pub(super) fn observer(&self) -> Observer {
        Observer(self.shared.clone())
    }

    pub(super) fn submitted(&self) -> u64 {
        self.shared.submitted.load(Ordering::Acquire)
    }

    /// A ready prefix stays visible until its broker confirmation. Capture the
    /// generation before reading intent, including intent published before poll.
    pub(super) async fn ready(&self) -> Result<u64, ProgressError> {
        // Raise the wait before the check, so a submission is either seen
        // there or rings `changed`.
        self.shared.submissions.want();
        let ready = self
            .shared
            .changed
            .wait_for(|| self.observe_submission())
            .await;
        self.shared.submissions.ignore();
        ready
    }

    pub(super) fn observe_submission(&self) -> Option<Result<u64, ProgressError>> {
        if let Some(error) = self
            .shared
            .closing
            .get()
            .or_else(|| self.shared.failure.get())
        {
            return Some(Err(*error));
        }
        let cursor = self.submitted();
        (cursor > self.shared.confirmed.load(Ordering::Relaxed)).then_some(Ok(cursor))
    }

    /// Wait for `timer` unless the source drains, the window stops, or a
    /// batch of submitted records waits for a commit.
    pub(super) async fn paced(&self, timer: impl Future<Output = ()>) {
        let early = self.arm_early();
        tokio::select! {
            biased;
            () = self.shared.changed.wait_for(|| self.unpaced(early).then_some(())) => {}
            () = timer => {}
        }
        self.shared.submissions.unpace();
    }

    /// Ask the submitter to ring once a batch waits for a commit, and return
    /// that cursor. The mark is stored before the pace request, so a
    /// submitter that sees the request reads it (see `Wanted::pace`).
    pub(super) fn arm_early(&self) -> u64 {
        let early = self
            .shared
            .confirmed
            .load(Ordering::Relaxed)
            .saturating_add(self.batch);
        self.shared.early.store(early, Ordering::Relaxed);
        self.shared.submissions.pace();
        early
    }

    /// Whether the pacing interval armed for `early` ends before its timer.
    pub(super) fn unpaced(&self, early: u64) -> bool {
        self.shared.flushing.load(Ordering::Acquire)
            || self.shared.closing.get().is_some()
            || self.shared.failure.get().is_some()
            || self.submitted() >= early
    }

    /// The owner validates the authenticated response and supplies its greatest
    /// submitted contiguous cursor. Neither delivery nor submission is proof.
    pub(crate) fn confirm(&mut self, cursor: u64, submitted: u64) -> Result<(), ProgressError> {
        if let Some(error) = self.shared.failure.get() {
            return Err(*error);
        }
        let prior = self.shared.confirmed.load(Ordering::Relaxed);
        if cursor > submitted {
            return Err(ProgressError::Response);
        }
        if cursor > prior {
            self.shared.confirmed.store(cursor, Ordering::Release);
            self.notify();
        }
        Ok(())
    }

    pub(crate) fn fail(&mut self, error: ProgressError) {
        if self.shared.failure.get().is_none() {
            self.shared.failure.get_or_init(|| error);
            self.notify();
        }
    }
}

impl Drop for Publisher {
    fn drop(&mut self) {
        self.fail(ProgressError::Closed);
    }
}

impl Submission {
    pub(super) fn record_delivery(&mut self, cursor: u64) {
        self.shared.delivered.store(cursor, Ordering::Release);
    }
    pub(super) fn publish(&mut self, cursor: u64) -> Result<(), ProgressError> {
        if let Some(error) = self
            .shared
            .closing
            .get()
            .or_else(|| self.shared.failure.get())
        {
            return Err(*error);
        }
        if cursor < self.cursor {
            return Err(ProgressError::Response);
        }
        if cursor > self.cursor {
            self.shared.submitted.store(cursor, Ordering::Release);
            self.cursor = cursor;
            // While the owner sends a commit, it reads the cursor when it
            // next waits. While it paces one, only a cursor at its early mark
            // rings, until it stops pacing.
            let (wanted, paced) = self.shared.submissions.publish_paced();
            if wanted || (paced && cursor >= self.shared.early.load(Ordering::Relaxed)) {
                self.shared.changed.notify_changed();
            }
        }
        Ok(())
    }

    /// Commit what remains without waiting for the pacing interval.
    pub(super) fn flush(&mut self) {
        if !self.shared.flushing.swap(true, Ordering::AcqRel) {
            self.shared.changed.notify_changed();
        }
    }

    /// The SDK owner orders this request against its last confirmation, then
    /// seals failure. Requesting closure does not create another publisher.
    pub(super) fn close(&mut self, error: ProgressError) {
        if self.shared.closing.get().is_none() {
            self.shared.closing.get_or_init(|| error);
            self.shared.changed.notify_changed();
        }
    }
}

impl Drop for Submission {
    fn drop(&mut self) {
        self.close(ProgressError::Closed);
    }
}

impl Observer {
    pub(super) fn identity(&self) -> ProcessingIdentity {
        self.0.identity
    }

    pub(super) fn same_window(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(crate) fn confirmed(&self) -> u64 {
        self.0.confirmed.load(Ordering::Acquire)
    }

    pub(crate) fn delivered(&self) -> u64 {
        self.0.delivered.load(Ordering::Acquire)
    }

    pub(super) fn failure(&self) -> Option<ProgressError> {
        self.0.failure.get().copied()
    }

    pub(crate) fn stopping(&self) -> Option<ProgressError> {
        self.0
            .closing
            .get()
            .or_else(|| self.0.failure.get())
            .copied()
    }

    pub(super) fn observe(&self, cursor: u64) -> Option<Result<(), ProgressError>> {
        if cursor <= self.confirmed() {
            return Some(Ok(()));
        }
        let error = self.failure()?;
        // Failure follows the owner's last confirmation. Reacquire that prefix
        // before returning an error so a racing earlier confirmation stays valid.
        Some(if cursor <= self.confirmed() {
            Ok(())
        } else {
            Err(error)
        })
    }

    pub(super) async fn wait(&self, cursor: u64) -> Result<(), ProgressError> {
        self.0.changed.wait_for(|| self.observe(cursor)).await
    }

    pub(super) async fn closing(&self) -> ProgressError {
        self.0
            .changed
            .wait_for(|| {
                self.0
                    .closing
                    .get()
                    .or_else(|| self.0.failure.get())
                    .copied()
            })
            .await
    }
}
