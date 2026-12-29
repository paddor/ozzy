//! A waker for callers that poll an SDK future on their own thread.

use std::{
    sync::Arc,
    task::{Wake, Waker},
    thread::{self, Thread},
};

struct Caller(Thread);

impl Wake for Caller {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

thread_local! {
    static CALLER: Waker = Waker::from(Arc::new(Caller(thread::current())));
}

/// The waker that unparks the calling thread. Each thread makes it once.
#[must_use]
pub fn unpark() -> Waker {
    CALLER.with(Waker::clone)
}
