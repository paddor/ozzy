//! Reads, through the page cache or past it.

use super::{OwnedFile, find, get};
use crate::Shared;
use ozzy_io::{Operation, Outcome, ReadBuffer};
use std::fs::File;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// How far the kernel reads ahead of a scan. By itself it reads 128 KiB ahead,
/// and a fast device then waits for the next request most of the time.
const AHEAD: u64 = 1024 * 1024;
/// How much it is asked for at a time. It cuts off what the device does not take
/// in one request.
const STEP: u64 = 128 * 1024;

/// Where the bytes end that the kernel was asked to read ahead of a scan.
#[derive(Debug, Default)]
pub(super) struct ReadAhead(AtomicU64);

impl ReadAhead {
    /// A scan reads up to `end` now. Ask for what follows, without waiting.
    fn from(&self, file: &File, end: u64) {
        let mut asked = self.0.load(Ordering::Relaxed).max(end);
        let until = end.saturating_add(AHEAD);
        while until.saturating_sub(asked) >= STEP {
            fetch(file, asked, STEP);
            asked += STEP;
        }
        self.0.store(asked, Ordering::Relaxed);
    }
}

pub(super) fn run(shared: &Arc<Shared>, operation: Operation) -> io::Result<Outcome> {
    match operation {
        Operation::Read {
            handle,
            offset,
            length,
        } => {
            let (file, opened) = find(shared, &handle)?;
            if let Some(ahead) = &opened.ahead {
                ahead.from(&file, offset.saturating_add(length as u64));
            }
            buffered((file, opened.direct), offset, length)
        }
        Operation::ReadStored {
            handle,
            offset,
            length,
        } => {
            let (file, direct) = get(shared, &handle)?;
            uncache(&file, offset, length)?;
            let read = buffered((file.clone(), direct), offset, length)?;
            uncache(&file, offset, length)?;
            Ok(read)
        }
        _ => Err(io::ErrorKind::InvalidInput.into()),
    }
}

fn buffered(
    (file, direct): (Arc<OwnedFile>, bool),
    offset: u64,
    length: usize,
) -> io::Result<Outcome> {
    if direct {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "use a buffered handle for reads",
        ));
    }
    let mut bytes = Vec::with_capacity(length);
    let count = if length == 0 {
        0
    } else {
        read(&file, &mut bytes, offset)?
    };
    // A short read keeps its admitted allocation; only the unread tail is
    // zeroed.
    bytes.resize(length, 0);
    Ok(Outcome::Read(ReadBuffer::new(
        bytes.into_boxed_slice(),
        count,
    )?))
}

/// Read into the spare capacity of `bytes`, which then holds what was read. The
/// kernel fills the memory, so it is never zeroed first.
#[cfg(target_os = "linux")]
fn read(file: &File, bytes: &mut Vec<u8>, offset: u64) -> io::Result<usize> {
    loop {
        match rustix::io::pread(file, rustix::buffer::spare_capacity(bytes), offset) {
            Err(rustix::io::Errno::INTR) => {}
            result => return result.map_err(Into::into),
        }
    }
}

#[cfg(all(unix, not(target_os = "linux")))]
fn read(file: &File, bytes: &mut Vec<u8>, offset: u64) -> io::Result<usize> {
    use std::os::unix::fs::FileExt;
    let start = bytes.len();
    bytes.resize(bytes.capacity(), 0);
    loop {
        match file.read_at(&mut bytes[start..], offset) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            result => {
                bytes.truncate(start + *result.as_ref().unwrap_or(&0));
                return result;
            }
        }
    }
}

/// Start reading `[offset, offset + length)` of `file` into the page cache. It
/// is a hint: the read that needs these bytes reports what is wrong with them.
#[cfg(target_os = "linux")]
fn fetch(file: &File, offset: u64, length: u64) {
    use rustix::fs::{Advice, fadvise};
    let _ = fadvise(
        file,
        offset,
        std::num::NonZeroU64::new(length),
        Advice::WillNeed,
    );
}

/// Without cache control the kernel reads ahead as it sees fit.
#[cfg(not(target_os = "linux"))]
const fn fetch(_: &File, _: u64, _: u64) {}

/// Tell the kernel to read `[offset, offset + length)` of `file` from the
/// device, and nothing ahead of it. Call it again after the read: these bytes
/// are not worth what they would push out of the page cache.
#[cfg(target_os = "linux")]
fn uncache(file: &File, offset: u64, length: usize) -> io::Result<()> {
    use rustix::fs::{Advice, fadvise};
    // Without a length the kernel takes everything up to the end of the file.
    let Some(length) = std::num::NonZeroU64::new(length as u64) else {
        return Ok(());
    };
    fadvise(file, 0, None, Advice::Random)?;
    fadvise(file, offset, Some(length), Advice::DontNeed)?;
    Ok(())
}

/// Without cache control a read may come from memory.
#[cfg(not(target_os = "linux"))]
fn uncache(file: &File, offset: u64, length: usize) -> io::Result<()> {
    let _ = (file, offset, length);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scan_asks_once_for_each_range_ahead_of_it() {
        let file = tempfile::tempfile().unwrap();
        let ahead = ReadAhead::default();
        let asked = || ahead.0.load(Ordering::Relaxed);
        let chunk = STEP / 2;
        ahead.from(&file, chunk);
        assert_eq!(asked(), chunk + AHEAD);
        ahead.from(&file, 2 * chunk);
        assert_eq!(asked(), chunk + AHEAD, "less than a step is missing");
        ahead.from(&file, 3 * chunk);
        assert_eq!(asked(), chunk + AHEAD + STEP);
        ahead.from(&file, chunk);
        assert_eq!(asked(), chunk + AHEAD + STEP, "going back asks for nothing");
        ahead.from(&file, u64::MAX);
        assert_eq!(asked(), u64::MAX);
    }
}
