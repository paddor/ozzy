//! An encoding buffer that takes its memory with its first use.

use std::ops::Deref;

/// A buffer for frames of at most `capacity` bytes. The codecs refuse what
/// goes past the capacity they find, so its first use reserves all of it.
/// Most partitions of a broker never use theirs.
#[derive(Debug)]
pub(crate) struct Scratch {
    bytes: Vec<u8>,
    capacity: usize,
}

impl Scratch {
    pub(crate) const fn new(capacity: usize) -> Self {
        Self {
            bytes: Vec::new(),
            capacity,
        }
    }

    /// The buffer to encode into, with room for `capacity` bytes.
    pub(crate) fn room(&mut self) -> &mut Vec<u8> {
        if self.bytes.capacity() < self.capacity {
            self.bytes.clear();
            self.bytes.reserve_exact(self.capacity);
        }
        &mut self.bytes
    }
}

impl Deref for Scratch {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes
    }
}
