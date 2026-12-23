//! A connection's answers, made in any order and written in request order.
//!
//! Every answer ready behind the next one goes out with it, in one write
//! where the socket takes it all, as OMQ writes the frames it has queued:
//! a client that pipelines requests is not answered with a syscall each.
//!
//! The few answers a connection makes at once are polled in turn, each
//! time the connection is. A `FuturesOrdered` would wake the connection
//! again whenever it had polled all of them, and the connections' set,
//! seeing connections wake themselves, would yield to the runtime, which
//! polls the sockets once more before going on: one `epoll_wait` per
//! answer.

use crate::api::Refused;
use std::collections::VecDeque;
use std::io::{self, IoSlice};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::sync::SemaphorePermit;

#[cfg(test)]
mod tests;

/// A request's framed answer, empty if the client wants none, with the
/// listener's bytes it holds until it is written; or the refusal that
/// closes the connection.
pub(super) type Answered<'c> = Result<(Vec<u8>, SemaphorePermit<'c>), Refused>;

/// One request's answer, until it is taken.
enum Making<'c, F> {
    Pending(Pin<Box<F>>),
    Made(Answered<'c>),
}

/// The answers of one connection's requests.
pub(super) struct Answers<'c, F: Future<Output = Answered<'c>>> {
    /// Answers not taken yet, in request order.
    making: VecDeque<Making<'c, F>>,
    /// Answers taken from `making` and not written yet.
    ready: Vec<(Vec<u8>, SemaphorePermit<'c>)>,
}

impl<'c, F: Future<Output = Answered<'c>>> Answers<'c, F> {
    pub(super) fn new() -> Self {
        Self {
            making: VecDeque::new(),
            ready: Vec::new(),
        }
    }

    /// Make the answer to the next request.
    pub(super) fn push(&mut self, answer: F) {
        self.making.push_back(Making::Pending(Box::pin(answer)));
    }

    /// Answers not taken yet.
    pub(super) fn len(&self) -> usize {
        self.making.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.making.is_empty()
    }

    /// Wait for the next answer, then take every answer ready behind it,
    /// up to a request that closes the connection. `Some(closing)` tells
    /// whether the connection closes once they are written; `None` means
    /// no answer is being made. Dropping the future while it waits loses
    /// nothing.
    pub(super) async fn next(&mut self) -> Option<bool> {
        std::future::poll_fn(|cx| self.poll_taken(cx)).await
    }

    fn poll_taken(&mut self, cx: &mut Context<'_>) -> Poll<Option<bool>> {
        if self.making.is_empty() {
            return Poll::Ready(None);
        }
        for making in &mut self.making {
            if let Making::Pending(answer) = making
                && let Poll::Ready(answered) = answer.as_mut().poll(cx)
            {
                *making = Making::Made(answered);
            }
        }
        let mut taken = false;
        while matches!(self.making.front(), Some(Making::Made(_))) {
            if let Some(Making::Made(answered)) = self.making.pop_front() {
                let Ok(answer) = answered else {
                    return Poll::Ready(Some(true));
                };
                self.ready.push(answer);
                taken = true;
            }
        }
        if taken {
            Poll::Ready(Some(false))
        } else {
            Poll::Pending
        }
    }

    /// Write the answers taken, in order, in as few writes as the socket
    /// takes, and free the bytes they hold.
    pub(super) async fn write(&mut self, stream: &mut (impl AsyncWrite + Unpin)) -> io::Result<()> {
        let written = match self.ready.as_slice() {
            [] => Ok(()),
            [(answer, _)] => stream.write_all(answer).await,
            ready => write_all(stream, ready).await,
        };
        self.ready.clear();
        // TLS keeps what the socket did not take.
        written.and(stream.flush().await)
    }
}

/// Write every answer of `ready` with vectored writes.
async fn write_all(
    stream: &mut (impl AsyncWrite + Unpin),
    ready: &[(Vec<u8>, SemaphorePermit<'_>)],
) -> io::Result<()> {
    let mut slices: Vec<IoSlice<'_>> = (ready.iter())
        .filter(|(answer, _)| !answer.is_empty())
        .map(|(answer, _)| IoSlice::new(answer))
        .collect();
    let mut unwritten = &mut slices[..];
    while !unwritten.is_empty() {
        let written = stream.write_vectored(unwritten).await?;
        if written == 0 {
            return Err(io::ErrorKind::WriteZero.into());
        }
        IoSlice::advance_slices(&mut unwritten, written);
    }
    Ok(())
}
