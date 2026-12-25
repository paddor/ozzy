//! Space reservation, and what is left to reserve. A synchronized write into
//! an unwritten extent also commits the filesystem's extent conversion, which
//! can double its latency.
//! `FALLOC_FL_WRITE_ZEROES` lets the device zero the space instead, so later
//! writes land on written blocks without the host sending any zeros.

use std::fs::File;
use std::io;
use std::path::Path;

/// Reserve `[offset, offset + length)`. Where Linux, the filesystem, and the
/// device support `FALLOC_FL_WRITE_ZEROES` (ext4 since Linux 6.17, XFS since
/// 7.3, devices with unmap write zeroes), the part past the current length
/// becomes written zeros and the length grows to the range end. Otherwise
/// the range is only preallocated and the length stays. Bytes below the
/// current length never change.
#[cfg(target_os = "linux")]
pub(super) fn allocate(file: &File, offset: u64, length: u64) -> io::Result<()> {
    use rustix::fs::{FallocateFlags, fallocate};
    use rustix::io::Errno;
    let end = offset
        .checked_add(length)
        .ok_or(io::ErrorKind::InvalidInput)?;
    // Write zeroes cannot keep the length, so it covers only bytes past it.
    let start = offset.max(file.metadata()?.len());
    if start < end {
        match fallocate(file, WRITE_ZEROES, start, end - start) {
            // Unsupported here; the preallocation below still reserves the
            // space, and it reports any argument error itself.
            Ok(()) | Err(Errno::OPNOTSUPP | Errno::NOSYS | Errno::INVAL) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(fallocate(file, FallocateFlags::KEEP_SIZE, offset, length)?)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn allocate(file: &File, offset: u64, length: u64) -> io::Result<()> {
    let _ = (file, offset, length);
    Err(io::ErrorKind::Unsupported.into())
}

/// Grow the length to `length` over the reserved space past it, without
/// writing. `fallocate` without `FALLOC_FL_KEEP_SIZE` never shrinks, so an
/// append that grows the file meanwhile stays intact. On ext4 a direct
/// write past the length runs synchronously under the exclusive inode lock;
/// below it, a write into reserved space does not.
#[cfg(target_os = "linux")]
pub(super) fn extend(file: &File, length: u64) -> io::Result<()> {
    use rustix::fs::{FallocateFlags, fallocate};
    let start = file.metadata()?.len();
    if start >= length {
        return Ok(());
    }
    Ok(fallocate(
        file,
        FallocateFlags::empty(),
        start,
        length - start,
    )?)
}

#[cfg(not(target_os = "linux"))]
pub(super) fn extend(file: &File, length: u64) -> io::Result<()> {
    let _ = (file, length);
    Err(io::ErrorKind::Unsupported.into())
}

/// Bytes an unprivileged writer can still store on the filesystem holding
/// `path`, without the blocks the filesystem keeps for root.
#[cfg(target_os = "linux")]
pub(super) fn free_space(path: &Path) -> io::Result<u64> {
    let stat = rustix::fs::statvfs(path)?;
    Ok(stat.f_bavail.saturating_mul(stat.f_frsize))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn free_space(path: &Path) -> io::Result<u64> {
    let _ = path;
    Err(io::ErrorKind::Unsupported.into())
}

/// `FALLOC_FL_WRITE_ZEROES` (Linux 6.17); rustix does not name it yet.
#[cfg(target_os = "linux")]
const WRITE_ZEROES: rustix::fs::FallocateFlags = rustix::fs::FallocateFlags::from_bits_retain(0x80);
