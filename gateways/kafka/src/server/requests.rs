//! A connection's requests, read within the listener's bounds.
//!
//! A read takes whatever the socket holds, up to the connection's input
//! buffer, as OMQ's stream reads do, and every whole request in the buffer
//! is served from it. Small requests cost one read per wake of the
//! socket, not one for each size prefix and one for each body; a read
//! that fills less than the buffer tells the runtime the socket is
//! drained, so no read comes back empty. The buffer starts small and
//! doubles after full reads. A request larger than it can grow is read
//! into a buffer of its own.

use std::io;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::{Semaphore, SemaphorePermit};

#[cfg(test)]
mod tests;

/// The smallest request: API key, version, correlation ID, and a null
/// client ID.
const LEAST_REQUEST: usize = 10;

/// Bytes of the size before each request.
const PREFIX: usize = 4;

/// Bytes a connection's input buffer starts with.
const INPUT_FIRST: usize = 4 * 1024;

/// Bytes a connection's input buffer grows to at most: what a connection
/// holds beyond the listener's bytes.
const INPUT_MOST: usize = 64 * 1024;

/// Full reads in a row after which the input buffer doubles.
const FULL_READS: usize = 2;

/// Buffer bytes a request too large for the input starts with. It grows
/// as its bytes arrive.
const LARGE_FIRST: usize = 64 * 1024;

/// A request too large for the input buffer, read into its own.
struct Large<'a> {
    request: Vec<u8>,
    size: usize,
    /// The listener's bytes it holds.
    held: SemaphorePermit<'a>,
}

/// The requests of one connection. What a read has taken stays here, so a
/// read that is dropped half done loses nothing.
pub(super) struct Requests<'a> {
    /// Largest request the connection takes.
    request_bytes: usize,
    buffered: &'a Semaphore,
    /// Bytes read and not taken as requests yet, from `start`.
    input: Vec<u8>,
    start: usize,
    /// How far the input buffer may fill now, and the full reads in a row
    /// at that size.
    target: usize,
    full: usize,
    large: Option<Large<'a>>,
}

impl<'a> Requests<'a> {
    /// The requests of a new connection, of at most `request_bytes` each.
    /// Their bytes come from `buffered`.
    pub(super) fn new(request_bytes: usize, buffered: &'a Semaphore) -> Self {
        Self {
            request_bytes,
            buffered,
            input: Vec::with_capacity(INPUT_FIRST),
            start: 0,
            target: INPUT_FIRST,
            full: 0,
            large: None,
        }
    }

    /// Take requests of up to `request_bytes` from now on.
    pub(super) const fn allow(&mut self, request_bytes: usize) {
        self.request_bytes = request_bytes;
    }

    /// The next request, and its share of the listener's bytes. Its size
    /// is checked first and its share taken next; until the share is free,
    /// the request waits in the input or unread, so TCP holds the client
    /// back.
    pub(super) async fn next(
        &mut self,
        stream: &mut (impl AsyncRead + Unpin),
    ) -> io::Result<(Vec<u8>, SemaphorePermit<'a>)> {
        loop {
            if let Some(large) = &mut self.large {
                while large.request.len() < large.size {
                    let rest = (large.size - large.request.len()) as u64;
                    let mut limited = (&mut *stream).take(rest);
                    if limited.read_buf(&mut large.request).await? == 0 {
                        return Err(io::ErrorKind::UnexpectedEof.into());
                    }
                }
                let Some(Large { request, held, .. }) = self.large.take() else {
                    continue;
                };
                return Ok((request, held));
            }
            let Some(size) = self.size()? else {
                self.fill(stream, PREFIX).await?;
                continue;
            };
            let whole = PREFIX + size;
            if whole > INPUT_MOST {
                let held = self.share(size).await?;
                let arrived = &self.input[self.start + PREFIX..];
                let mut request = Vec::with_capacity(size.min(LARGE_FIRST).max(arrived.len()));
                request.extend_from_slice(arrived);
                self.input.clear();
                self.start = 0;
                self.large = Some(Large {
                    request,
                    size,
                    held,
                });
                continue;
            }
            if self.input.len() - self.start < whole {
                self.fill(stream, whole).await?;
                continue;
            }
            let held = self.share(size).await?;
            let body = self.start + PREFIX..self.start + whole;
            let request = self.input[body].to_vec();
            self.start += whole;
            if self.start == self.input.len() {
                self.input.clear();
                self.start = 0;
            }
            return Ok((request, held));
        }
    }

    /// The size of the request the input starts with, once its prefix has
    /// arrived. A size out of bounds fails before anything is allocated.
    fn size(&self) -> io::Result<Option<usize>> {
        let &[a, b, c, d, ..] = &self.input[self.start..] else {
            return Ok(None);
        };
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let size = usize::try_from(i32::from_be_bytes([a, b, c, d])).map_err(|_| invalid())?;
        if !(LEAST_REQUEST..=self.request_bytes).contains(&size) {
            return Err(invalid());
        }
        Ok(Some(size))
    }

    /// The listener's bytes for a request of `size`.
    async fn share(&self, size: usize) -> io::Result<SemaphorePermit<'a>> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let share = u32::try_from(size).map_err(|_| invalid())?;
        self.buffered
            .acquire_many(share)
            .await
            .map_err(|_| invalid())
    }

    /// Read what the socket holds into the input, at least room for
    /// `needed` bytes from the input's start, at most the input's target.
    async fn fill(
        &mut self,
        stream: &mut (impl AsyncRead + Unpin),
        needed: usize,
    ) -> io::Result<()> {
        if self.start > 0 {
            self.input.drain(..self.start);
            self.start = 0;
        }
        let most = self.target.max(needed);
        self.input.reserve(most - self.input.len());
        let room = most - self.input.len();
        let mut limited = (&mut *stream).take(room as u64);
        let read = limited.read_buf(&mut self.input).await?;
        if read == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        self.full = if read == room { self.full + 1 } else { 0 };
        if self.full >= FULL_READS && self.target < INPUT_MOST {
            self.target = (self.target * 2).min(INPUT_MOST);
            self.full = 0;
        }
        Ok(())
    }
}
