//! A connection's requests, read one at a time within the listener's
//! bounds.

use super::Limits;
use std::io;
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, SemaphorePermit};

/// The smallest request: API key, version, correlation ID, and a null
/// client ID.
const LEAST_REQUEST: usize = 10;

/// Buffer bytes a request starts with. It grows as its bytes arrive.
const FIRST_READ: usize = 64 * 1024;

/// The requests of one connection, read one at a time. What a read has
/// taken stays here, so a read that is dropped half done loses nothing.
pub(super) struct Requests<'a> {
    limits: Limits,
    buffered: &'a Semaphore,
    /// The size prefix, and how much of it has arrived.
    prefix: ([u8; 4], usize),
    /// The listener's bytes the request holds, once its size is known.
    held: Option<SemaphorePermit<'a>>,
    request: Vec<u8>,
}

impl<'a> Requests<'a> {
    pub(super) const fn new(limits: Limits, buffered: &'a Semaphore) -> Self {
        Self {
            limits,
            buffered,
            prefix: ([0; 4], 0),
            held: None,
            request: Vec::new(),
        }
    }

    /// The next request, and its share of the listener's bytes. Its size
    /// is checked first, its share is taken next, and its buffer grows
    /// only as its bytes arrive.
    pub(super) async fn next(
        &mut self,
        stream: &mut TcpStream,
    ) -> io::Result<(Vec<u8>, SemaphorePermit<'a>)> {
        let invalid = || io::Error::from(io::ErrorKind::InvalidData);
        let (prefix, arrived) = &mut self.prefix;
        while *arrived < prefix.len() {
            match stream.read(&mut prefix[*arrived..]).await? {
                0 => return Err(io::ErrorKind::UnexpectedEof.into()),
                read => *arrived += read,
            }
        }
        let size = usize::try_from(i32::from_be_bytes(*prefix)).map_err(|_| invalid())?;
        if !(LEAST_REQUEST..=self.limits.request_bytes).contains(&size) {
            return Err(invalid());
        }
        if self.held.is_none() {
            let share = u32::try_from(size).map_err(|_| invalid())?;
            let held = self.buffered.acquire_many(share).await;
            self.held = Some(held.map_err(|_| invalid())?);
        }
        self.request.reserve_exact(size.min(FIRST_READ));
        while self.request.len() < size {
            let rest = (size - self.request.len()) as u64;
            if (&mut *stream)
                .take(rest)
                .read_buf(&mut self.request)
                .await?
                == 0
            {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        self.prefix.1 = 0;
        let held = self.held.take().ok_or_else(invalid)?;
        Ok((std::mem::take(&mut self.request), held))
    }
}
