//! A partition's detached storage jobs. Command and maintenance jobs run on
//! every wake. Sealed index builds run only under the shard's allowance, so
//! partitions that roll together do not stretch its turns.

use super::{Install, Job, pacing};
use futures::{StreamExt, stream::FuturesUnordered};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

#[derive(Default)]
pub(super) struct Detached {
    jobs: FuturesUnordered<Job>,
    builds: FuturesUnordered<Paced>,
}

/// A sealed index build that spends one of the shard turn's build polls
/// each time it runs. A build waiting for I/O or memory is not polled, so
/// it spends none and cannot starve one that is ready.
struct Paced(Job);

impl Future for Paced {
    type Output = Install;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Install> {
        if !pacing::take_build_poll() {
            // The next shard turn grants new polls.
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        self.get_mut().0.as_mut().poll(cx)
    }
}

impl Detached {
    pub(super) fn push(&mut self, job: Job) {
        self.jobs.push(job);
    }

    pub(super) fn push_build(&mut self, job: Job) {
        self.builds.push(Paced(job));
    }

    pub(super) fn is_empty(&self) -> bool {
        self.jobs.is_empty() && self.builds.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.jobs.len() + self.builds.len()
    }

    /// Poll the jobs once. A poll runs at most two cooperative turns.
    pub(super) fn poll_job(&mut self, cx: &mut Context<'_>) -> Option<Install> {
        match self.jobs.poll_next_unpin(cx) {
            Poll::Ready(Some(done)) => Some(done),
            _ => None,
        }
    }

    /// Poll the builds once; each that runs spends one of the shard turn's
    /// build polls.
    pub(super) fn poll_build(&mut self, cx: &mut Context<'_>) -> Option<Install> {
        match self.builds.poll_next_unpin(cx) {
            Poll::Ready(Some(done)) => Some(done),
            _ => None,
        }
    }
}
