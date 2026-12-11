//! Growing a segment file's length ahead of its appends. A segment reserves
//! its capacity without growing the length, so an append past the length
//! extends the file. ext4 runs such a direct write synchronously in
//! `io_submit` under the exclusive inode lock, so one device runs its
//! partitions' appends one at a time. Below the length, appends overwrite
//! reserved space and run concurrently.

use super::{Writer, WriterError, files};
use ozzy_io::{Handle, Operation, SyncMode};
use std::io;

/// Captured length growth for one segment file. It borrows no writer state,
/// so it runs beside writes; the file handle stays open until it ends.
#[derive(Debug)]
pub struct Extension {
    access: files::Access,
    handle: Handle,
    low: u64,
    end: u64,
}

impl Extension {
    /// Grow the length to the captured end and make it durable, unless it
    /// reaches the captured low mark already. Returns the length the file
    /// has at least.
    pub async fn run(self) -> io::Result<u64> {
        let length = self.access.length(&self.handle).await?;
        if length >= self.low {
            return Ok(length);
        }
        self.access
            .done(Operation::Extend {
                handle: self.handle.clone(),
                length: self.end,
            })
            .await?;
        // An append below the new length relies on it after a crash.
        self.access
            .done(Operation::Sync {
                handle: self.handle,
                mode: SyncMode::All,
            })
            .await?;
        Ok(self.end)
    }
}

impl Writer {
    /// A job that grows this segment file's length to `end`, at most its
    /// capacity, unless the length reaches `low` already. Recovery scans the
    /// zero tail up to the length, so callers keep `end` near the appends.
    pub fn extension(&self, low: u64, end: u64) -> Result<Extension, WriterError> {
        self.healthy()?;
        let end = end.min(self.header().capacity());
        Ok(Extension {
            access: self.access.clone(),
            handle: self.buffered.clone(),
            low: low.min(end),
            end,
        })
    }
}
