//! Payload frames of one partition's publications on their way to readers.

use crate::{
    memory::hold,
    profiling,
    replicated::payload::{Lease, Payload},
    returning::{Gated, ReturnLane, Returning},
};
use bytes::Bytes;
use futures::task::AtomicWaker;
use std::sync::Arc;

/// Payloads up to this size are copied to a frame of their own size. A larger
/// one keeps the partition's buffer until its subscribers release it.
const COPIED_BYTES: usize = 64 * 1024;
/// Copied frames of one partition that may be on their way at a time.
const FRAMES: usize = 8;
/// A message this large gains nothing from the records that come while the one
/// before it is on its way.
const FULL_BYTES: usize = 16 * 1024;

/// The buffer the next message is written to, and the places of the copied
/// ones. Subscribers that are slow to release frames never hold the buffers of
/// writers, and at most `FRAMES * COPIED_BYTES` beside this buffer.
#[derive(Debug)]
pub(super) struct Outgoing {
    buffer: Payload,
    places: ReturnLane<(), Gated<AtomicWaker>>,
    /// Copied frames not yet released.
    out: usize,
    /// The last message was as large as those that never wait for company.
    full: bool,
}

impl Outgoing {
    pub(super) fn new(capacity: usize, wake: Arc<AtomicWaker>) -> Self {
        Self {
            buffer: Payload::waking(capacity, wake.clone()),
            places: ReturnLane::new(FRAMES, Arc::new(Gated::new(wake))),
            out: 0,
            full: false,
        }
    }

    /// The buffer for the next message. While earlier ones are on their way,
    /// small messages wait: the records that come meanwhile then share one.
    /// A release tells the owner when this returns none.
    pub(super) fn try_take(&mut self) -> Option<Lease> {
        self.collect();
        if !self.has_room() {
            self.places.notice().want();
            self.collect();
            if !self.has_room() {
                return None;
            }
        }
        self.places.notice().ignore();
        self.buffer.try_take()
    }

    const fn has_room(&self) -> bool {
        self.out == 0 || (self.full && self.out < FRAMES)
    }

    fn collect(&mut self) {
        while self.places.try_take().is_some() {
            self.out = self.out.saturating_sub(1);
        }
    }

    /// The payload frame of a message with `decoded` bytes of records: those
    /// written to `buffer`, or those `shared` from a stored batch, unchanged.
    /// `None` when it exceeds the buffer, which never grows.
    pub(super) fn frame(
        &mut self,
        mut buffer: Lease,
        shared: Option<Bytes>,
        decoded: usize,
    ) -> Option<Bytes> {
        let payload = shared.as_deref().unwrap_or(&buffer.body);
        let bytes = payload.len();
        if bytes > buffer.body.capacity() {
            return None;
        }
        profiling::count(profiling::Event::CopiedReaderBytes, bytes as u64);
        self.full = decoded >= FULL_BYTES;
        if bytes <= COPIED_BYTES
            && let Some(place) = self.places.reserve()
        {
            self.out += 1;
            let frame = Bytes::copy_from_slice(payload);
            return Some(hold(frame, Returning::new((), Some(place))));
        }
        if let Some(shared) = shared {
            buffer.body.extend_from_slice(&shared);
        }
        Some(buffer.freeze())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory;

    fn outgoing() -> Outgoing {
        Outgoing::new(256 * 1024, Arc::new(AtomicWaker::new()))
    }

    /// Send a message of `bytes` records, all in the buffer.
    fn send(outgoing: &mut Outgoing, bytes: usize) -> Option<Bytes> {
        let mut buffer = outgoing.try_take()?;
        buffer.body.resize(bytes, 7);
        outgoing.frame(buffer, None, bytes)
    }

    #[test]
    fn a_frame_on_its_way_keeps_no_buffer_of_a_writer() {
        let limits = memory::Limits {
            bytes: 4096,
            buffers: 1,
            cache_bytes: 0,
        };
        let owner = memory::Domain::new(None, 4096).unwrap().owner(limits);
        let owner = owner.unwrap();
        let mut source = owner.try_lease(4096).unwrap();
        source.as_mut().fill(7);
        let mut outgoing = outgoing();
        let buffer = outgoing.try_take().unwrap();
        let frame = outgoing.frame(buffer, Some(source.freeze()), 4096).unwrap();
        assert_eq!(frame.as_ref(), &[7; 4096]);
        owner.trim_cache();
        assert!(owner.try_lease(4096).is_ok());
    }

    #[test]
    fn records_that_come_while_a_small_message_is_on_its_way_wait_for_it() {
        let mut outgoing = outgoing();
        let first = send(&mut outgoing, 100).unwrap();
        assert!(outgoing.try_take().is_none());
        drop(first);
        assert!(outgoing.try_take().is_some());
    }

    #[test]
    fn large_messages_follow_each_other_up_to_the_most_frames() {
        let mut outgoing = outgoing();
        let mut frames: Vec<_> = (0..FRAMES)
            .map(|_| send(&mut outgoing, FULL_BYTES).unwrap())
            .collect();
        assert!(outgoing.try_take().is_none());
        frames.pop();
        frames.push(send(&mut outgoing, FULL_BYTES).unwrap());
        assert!(outgoing.try_take().is_none());
    }

    #[test]
    fn a_message_over_the_copy_size_lends_the_only_buffer() {
        let mut outgoing = outgoing();
        let small = send(&mut outgoing, COPIED_BYTES).unwrap();
        let large = send(&mut outgoing, COPIED_BYTES + 1).unwrap();
        drop(small);
        assert!(outgoing.try_take().is_none());
        drop(large);
        assert!(outgoing.try_take().is_some());
        let buffer = outgoing.try_take().unwrap();
        let oversized = Bytes::from(vec![0; 256 * 1024 + 1]);
        assert!(outgoing.frame(buffer, Some(oversized), 1).is_none());
    }
}
