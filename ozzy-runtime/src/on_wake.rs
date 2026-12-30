//! Futures that their owner polls again only after they woke it.

#[cfg(not(all(test, ozzy_loom)))]
use futures::task::AtomicWaker;
#[cfg(all(test, ozzy_loom))]
use loom::{future::AtomicWaker, sync::atomic::AtomicBool, sync::atomic::Ordering};
#[cfg(not(all(test, ozzy_loom)))]
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
};

/// Whether the kept future woke since its last poll, and whom to wake.
#[derive(Debug)]
struct Fired {
    fired: AtomicBool,
    owner: AtomicWaker,
}

impl Wake for Fired {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.fired.store(true, Ordering::Release);
        self.owner.wake();
    }
}

/// One future kept across its owner's turns, such as the receive of a queue.
/// It runs under a waker of its own, so a turn that something else caused
/// costs one load here instead of a poll.
pub struct OnWake<F> {
    future: Option<F>,
    fired: Arc<Fired>,
    waker: Waker,
}

impl<F> fmt::Debug for OnWake<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OnWake")
            .field("waits", &self.waits())
            .finish_non_exhaustive()
    }
}

impl<F> Default for OnWake<F> {
    fn default() -> Self {
        let fired = Arc::new(Fired {
            fired: AtomicBool::new(false),
            owner: AtomicWaker::new(),
        });
        Self {
            future: None,
            waker: Waker::from(fired.clone()),
            fired,
        }
    }
}

impl<F> OnWake<F> {
    /// The future was polled and has not woken since: nothing it waits for
    /// has come.
    pub fn waits(&self) -> bool {
        self.future.is_some() && !self.fired.fired.load(Ordering::Acquire)
    }
}

impl<F: Future + Unpin> OnWake<F> {
    /// Poll the future if it woke, or make one if there is none. A pending
    /// result always leaves `cx` registered.
    pub fn poll(&mut self, cx: &Context<'_>, make: impl FnOnce() -> F) -> Poll<F::Output> {
        // Before the check, so a later wake reaches this owner.
        #[cfg(not(all(test, ozzy_loom)))]
        self.fired.owner.register(cx.waker());
        #[cfg(all(test, ozzy_loom))]
        self.fired.owner.register_by_ref(cx.waker());
        if self.waits() {
            return Poll::Pending;
        }
        // The swap sees what every wake so far published. A wake from here
        // on marks the future again.
        self.fired.fired.swap(false, Ordering::AcqRel);
        let future = self.future.get_or_insert_with(make);
        let polled = Pin::new(future).poll(&mut Context::from_waker(&self.waker));
        if polled.is_ready() {
            self.future = None;
        }
        polled
    }
}

#[cfg(all(test, not(ozzy_loom)))]
mod tests {
    use super::OnWake;
    use std::{
        cell::Cell,
        future::poll_fn,
        rc::Rc,
        task::{Context, Poll, Waker},
    };

    #[test]
    fn a_future_is_polled_again_only_after_it_woke() {
        let polls = Rc::new(Cell::new(0));
        let waker = Rc::new(Cell::new(None::<Waker>));
        let make = || {
            let (polls, waker) = (polls.clone(), waker.clone());
            poll_fn(move |cx| {
                polls.set(polls.get() + 1);
                waker.set(Some(cx.waker().clone()));
                if polls.get() < 3 {
                    Poll::Pending
                } else {
                    Poll::Ready(polls.get())
                }
            })
        };
        let mut kept = OnWake::default();
        let cx = Context::from_waker(Waker::noop());
        assert!(!kept.waits(), "nothing polled yet");
        for _ in 0..3 {
            assert!(kept.poll(&cx, make).is_pending());
            assert!(kept.waits());
        }
        assert_eq!(polls.get(), 1);
        waker.take().unwrap().wake();
        assert!(!kept.waits());
        assert!(kept.poll(&cx, make).is_pending());
        assert_eq!(polls.get(), 2);
        waker.take().unwrap().wake();
        assert_eq!(kept.poll(&cx, make), Poll::Ready(3));
        // The next poll starts another one, although the last one's waker
        // never fired again.
        assert!(!kept.waits());
        assert_eq!(kept.poll(&cx, make), Poll::Ready(4));
    }
}
