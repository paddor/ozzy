//! Write-behind for bulk buffered writes. The kernel flushes dirty pages
//! once they age past its expiry, so a large file written at once reaches
//! the device in one burst that queues every other write behind it.
//! Starting writeback as the file grows, and waiting for the previous
//! range, keeps one bounded range of the file in flight instead.

use std::fs::File;
use std::io;

/// Start writeback of `[offset, offset + length)`, then wait until the pages
/// below `offset` are written back. No barrier: `sync_file_range` flushes
/// neither the device cache nor metadata.
#[cfg(target_os = "linux")]
pub(super) fn write_behind(file: &File, offset: u64, length: u64) -> io::Result<()> {
    use libc::{SYNC_FILE_RANGE_WAIT_AFTER, SYNC_FILE_RANGE_WAIT_BEFORE, SYNC_FILE_RANGE_WRITE};
    // A zero length means "to the end of the file" to the kernel.
    if length > 0 {
        sync_file_range(file, offset, length, SYNC_FILE_RANGE_WRITE)?;
    }
    if offset > 0 {
        let flags =
            SYNC_FILE_RANGE_WAIT_BEFORE | SYNC_FILE_RANGE_WRITE | SYNC_FILE_RANGE_WAIT_AFTER;
        sync_file_range(file, 0, offset, flags)?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
#[allow(unsafe_code, reason = "neither rustix nor std wraps sync_file_range")]
fn sync_file_range(file: &File, offset: u64, length: u64, flags: u32) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    let offset = offset.try_into().map_err(|_| io::ErrorKind::InvalidInput)?;
    let length = length.try_into().map_err(|_| io::ErrorKind::InvalidInput)?;
    // SAFETY: `file` keeps the descriptor open across the call, which reads
    // and writes no memory of this process.
    let result = unsafe { libc::sync_file_range(file.as_raw_fd(), offset, length, flags) };
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Without writeback control the kernel flushes on its own schedule.
#[cfg(not(target_os = "linux"))]
pub(super) fn write_behind(file: &File, offset: u64, length: u64) -> io::Result<()> {
    let _ = (file, offset, length);
    Ok(())
}
