//! Where the partitions of one shard write their messages to readers.

use crate::returning::{Notice, ReturnLane, ReturnSlot, Returning};
use bytes::Bytes;
use ozzy_proto::EnvelopeLimits;
use std::{
    cell::{RefCell, RefMut},
    rc::Rc,
    sync::Arc,
};

/// Payload buffers of one shard that may be on their way to readers, or back
/// and not used again yet.
const LENT: usize = 8;

/// One metadata and one payload buffer for all partitions of a shard. A visit
/// writes a message and frames it before the next visit starts, so they never
/// need more. A buffer of its own for each partition would cost the largest
/// message each, however little a partition sends.
#[derive(Clone, Debug)]
pub(in crate::replica_actor) struct Buffers(Rc<RefCell<Pair>>);

impl Default for Buffers {
    fn default() -> Self {
        Self(Rc::new(RefCell::new(Pair {
            metadata: Vec::new(),
            payload: Vec::new(),
            lent: ReturnLane::new(LENT, Arc::new(Unasked)),
        })))
    }
}

impl Buffers {
    /// Both buffers, with room for a message of at most `limits`: codecs
    /// refuse what goes past the capacity they find.
    pub(super) fn take(&self, limits: EnvelopeLimits) -> RefMut<'_, Pair> {
        let mut pair = self.0.borrow_mut();
        reserve(&mut pair.metadata, limits.max_metadata_bytes);
        reserve(&mut pair.payload, limits.max_payload_bytes);
        pair
    }
}

fn reserve(buffer: &mut Vec<u8>, capacity: usize) {
    buffer.clear();
    buffer.reserve_exact(capacity);
}

#[derive(Debug)]
pub(super) struct Pair {
    pub(super) metadata: Vec<u8>,
    pub(super) payload: Vec<u8>,
    lent: ReturnLane<Vec<u8>, Unasked>,
}

impl Pair {
    /// What `payload` holds as a frame. It hands over the buffer itself while
    /// few are on their way, and a copy after that.
    pub(super) fn freeze(&mut self) -> Bytes {
        let returned = self.lent.try_take();
        let Some(place) = self.lent.reserve() else {
            return Bytes::copy_from_slice(&self.payload);
        };
        let body = std::mem::replace(&mut self.payload, returned.unwrap_or_default());
        Bytes::from_owner(Lent(Returning::new(body, Some(place))))
    }
}

/// A payload buffer on its way. It comes back with the last frame that shares
/// it.
struct Lent(Returning<Vec<u8>, Option<ReturnSlot<Vec<u8>, Unasked>>>);

impl AsRef<[u8]> for Lent {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

/// Nobody waits for a buffer to come back.
#[derive(Debug)]
struct Unasked;

impl Notice for Unasked {
    fn notice(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMITS: EnvelopeLimits = EnvelopeLimits {
        max_metadata_bytes: 64,
        max_payload_bytes: 4096,
    };

    fn send(buffers: &Buffers) -> Bytes {
        let mut pair = buffers.take(LIMITS);
        assert!(pair.payload.is_empty() && pair.payload.capacity() >= 4096);
        pair.payload.resize(100, 7);
        pair.freeze()
    }

    #[test]
    fn a_released_buffer_is_written_to_again() {
        let buffers = Buffers::default();
        let first = send(&buffers);
        let at = first.as_ptr();
        // It is still read, so the next message gets another buffer.
        let second = send(&buffers);
        assert_ne!(second.as_ptr(), at);
        assert_eq!(first, second);
        drop(first);
        drop(send(&buffers));
        assert_eq!(send(&buffers).as_ptr(), at);
    }

    #[test]
    fn messages_that_nobody_releases_hold_few_whole_buffers() {
        let buffers = Buffers::default();
        let kept: Vec<_> = (0..LENT).map(|_| send(&buffers)).collect();
        // From here on, each frame has the size of its message.
        let copied = send(&buffers);
        assert_eq!(copied, kept[0]);
        assert_eq!(copied.try_into_mut().unwrap().capacity(), 100);
    }
}
