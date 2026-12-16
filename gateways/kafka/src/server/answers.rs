//! A connection's answers, made in any order and written in request order.
//!
//! Every answer ready behind the next one goes out with it, in one write
//! where the socket takes it all, as OMQ writes the frames it has queued:
//! a client that pipelines requests is not answered with a syscall each.

use crate::api::Refused;
use futures::{StreamExt, stream::FuturesOrdered};
use std::io::{self, IoSlice};
use std::task::Poll;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::SemaphorePermit;

#[cfg(test)]
mod tests;

/// A request's framed answer, empty if the client wants none, with the
/// listener's bytes it holds until it is written; or the refusal that
/// closes the connection.
pub(super) type Answered<'c> = Result<(Vec<u8>, SemaphorePermit<'c>), Refused>;

/// The answers of one connection's requests.
pub(super) struct Answers<'c, F: Future<Output = Answered<'c>>> {
    /// Answers being made, in request order.
    making: FuturesOrdered<F>,
    /// Answers taken from `making` and not written yet.
    ready: Vec<(Vec<u8>, SemaphorePermit<'c>)>,
}

impl<'c, F: Future<Output = Answered<'c>>> Answers<'c, F> {
    pub(super) fn new() -> Self {
        Self {
            making: FuturesOrdered::new(),
            ready: Vec::new(),
        }
    }

    /// Make the answer to the next request.
    pub(super) fn push(&mut self, answer: F) {
        self.making.push_back(answer);
    }

    /// Answers being made.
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
    /// nothing; once the first answer is taken it does not wait again.
    pub(super) async fn next(&mut self) -> Option<bool> {
        let first = self.making.next().await?;
        let mut closing = first.is_err();
        self.ready.extend(first.ok());
        while !closing {
            let next = std::future::poll_fn(|cx| Poll::Ready(self.making.poll_next_unpin(cx)));
            match next.await {
                Poll::Ready(Some(Ok(answer))) => self.ready.push(answer),
                Poll::Ready(Some(Err(_))) => closing = true,
                Poll::Ready(None) | Poll::Pending => break,
            }
        }
        Some(closing)
    }

    /// Write the answers taken, in order, in as few writes as the socket
    /// takes, and free the bytes they hold.
    pub(super) async fn write(&mut self, stream: &mut TcpStream) -> io::Result<()> {
        let written = match self.ready.as_slice() {
            [] => Ok(()),
            [(answer, _)] => stream.write_all(answer).await,
            ready => write_all(stream, ready).await,
        };
        self.ready.clear();
        written
    }
}

/// Write every answer of `ready` with vectored writes.
async fn write_all(
    stream: &mut TcpStream,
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
