//! Reads, through the page cache or past it.

use super::{OwnedFile, get};
use crate::Shared;
use ozzy_io::{Operation, Outcome, ReadBuffer};
use std::fs::File;
use std::io;
use std::sync::Arc;

pub(super) fn run(shared: &Arc<Shared>, operation: Operation) -> io::Result<Outcome> {
    match operation {
        Operation::Read {
            handle,
            offset,
            length,
        } => buffered(get(shared, &handle)?, offset, length),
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
