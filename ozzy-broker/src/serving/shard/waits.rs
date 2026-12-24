//! The receives the serve loop keeps across turns until each yields.

use super::{StartupError, State, failure};
use futures::task::AtomicWaker;
use ozzy_runtime::frontend::{self, DataInput};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

/// One lane receive, kept across turns until it yields an input.
type InputWait = Pin<Box<dyn Future<Output = Result<DataInput, frontend::DataLaneError>>>>;
/// An admin query and its ID; `None` for a malformed one.
pub(super) type AdminQuery = Option<(u64, ozzy_proto::admin::Request)>;
/// One admin query receive, kept across turns until it yields.
type AdminWait = Pin<Box<dyn Future<Output = Result<AdminQuery, omq_tokio::Error>>>>;

/// The admin query's mark; the input lanes use their index.
const ADMIN: usize = 4;

/// Which waits may have finished since the shard last polled them. Each wait
/// polls under its own waker, which sets its bit and wakes the shard, so a
/// poll visits only marked waits instead of every receive.
#[derive(Debug, Default)]
struct Marks {
    fired: AtomicU8,
    shard: AtomicWaker,
}

/// The waker of one wait.
struct Mark {
    marks: Arc<Marks>,
    bit: usize,
}

impl Wake for Mark {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.marks.fired.fetch_or(1 << self.bit, Ordering::Release);
        self.marks.shard.wake();
    }
}

/// Receives the serve loop keeps across turns until each yields, so a turn
/// registers no new idle waker.
pub(super) struct Waits {
    inputs: [Option<InputWait>; 4],
    admin: Option<AdminWait>,
    marks: Arc<Marks>,
    /// Each wait's waker, by mark.
    wakers: [Waker; 5],
}

impl Default for Waits {
    fn default() -> Self {
        let marks = Arc::new(Marks::default());
        let wakers = std::array::from_fn(|bit| {
            Waker::from(Arc::new(Mark {
                marks: marks.clone(),
                bit,
            }))
        });
        Self {
            inputs: Default::default(),
            admin: None,
            marks,
            wakers,
        }
    }
}

impl Waits {
    /// Start a receive on every lane without one, and follow the admin lane.
    /// A new receive is marked, so the next poll registers its waker.
    pub(super) fn arm(&mut self, state: &State) {
        let mut armed = 0;
        for (bit, (input, incoming)) in self
            .inputs
            .iter_mut()
            .zip(&state.lanes.incoming)
            .enumerate()
        {
            if input.is_none() {
                *input = Some(Box::pin(incoming.ready()));
                armed |= 1 << bit;
            }
        }
        match &state.admin {
            Some(lane) if self.admin.is_none() => {
                self.admin = Some(Box::pin(lane.query()));
                armed |= 1 << ADMIN;
            }
            Some(_) => {}
            None => self.admin = None,
        }
        if armed != 0 {
            self.marks.fired.fetch_or(armed, Ordering::Relaxed);
        }
    }

    /// Take one admin query or one input into a free deferred slot. Progress
    /// can fill a slot, so check it at each poll, after progress, rather than
    /// using a select guard captured before the turn.
    pub(super) fn poll_input(
        &mut self,
        state: &mut State,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StartupError>> {
        // Register before taking the marks, so a later one wakes the shard.
        self.marks.shard.register(cx.waker());
        let mut fired = self.marks.fired.swap(0, Ordering::Acquire);
        let polled = self.poll_marked(state, &mut fired);
        // Marked waits this poll did not reach stay marked.
        if fired != 0 {
            self.marks.fired.fetch_or(fired, Ordering::Relaxed);
        }
        polled
    }

    fn poll_marked(&mut self, state: &mut State, fired: &mut u8) -> Poll<Result<(), StartupError>> {
        if *fired & (1 << ADMIN) != 0 {
            *fired &= !(1 << ADMIN);
            if let Some(query) = self.admin.as_mut()
                && let Poll::Ready(query) = query
                    .as_mut()
                    .poll(&mut Context::from_waker(&self.wakers[ADMIN]))
            {
                self.admin = None;
                state.observe_admin(query);
                return Poll::Ready(Ok(()));
            }
        }
        for lane in [3, 2, 1, 0] {
            // A lane with a deferred input keeps its mark until it is free.
            if *fired & (1 << lane) == 0 || state.lanes.pending[lane].is_some() {
                continue;
            }
            *fired &= !(1 << lane);
            if let Some(input) = self.inputs[lane].as_mut()
                && let Poll::Ready(input) = input
                    .as_mut()
                    .poll(&mut Context::from_waker(&self.wakers[lane]))
            {
                self.inputs[lane] = None;
                state.lanes.pending[lane] = Some(input.map_err(failure)?);
                return Poll::Ready(Ok(()));
            }
        }
        Poll::Pending
    }
}
