//! Poll a reader until it returns a record or stops waking itself.
//!
//! A poll that stages a received frame wakes its task and returns
//! pending, so the record arrives on the next poll. Draining ready records
//! has to poll again while that happens.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};

/// Whether a poll woke the task it ran for.
#[derive(Debug, Default)]
struct Woke(AtomicBool);

impl Wake for Woke {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

thread_local! {
    /// One flag per thread, so a drain allocates nothing. A wake from a
    /// future that kept the waker only costs a later drain one more poll.
    static WOKE: Arc<Woke> = Arc::default();
}

/// Poll with a waker that notes being woken, again while a poll woke it,
/// at most `most` times. `None` once a poll is pending without waking
/// itself: nothing is ready now.
pub(super) fn ready<T>(
    most: usize,
    mut poll: impl FnMut(&mut Context<'_>) -> Poll<T>,
) -> Option<T> {
    let woke = WOKE.with(Arc::clone);
    let waker = Waker::from(Arc::clone(&woke));
    let mut cx = Context::from_waker(&waker);
    for _ in 0..most {
        woke.0.store(false, Ordering::Relaxed);
        if let Poll::Ready(value) = poll(&mut cx) {
            return Some(value);
        }
        if !woke.0.load(Ordering::Relaxed) {
            return None;
        }
    }
    None
}
