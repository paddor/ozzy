//! Payload frames of one partition on their way to readers.

use super::buffers::Pair;
use crate::{
    memory::hold,
    profiling::{self, Event},
    returning::{Gated, ReturnLane, Returning},
};
use bytes::Bytes;
use futures::task::AtomicWaker;
use std::{sync::Arc, time::Duration};

/// Payloads up to this size are copied to a frame of their own size. A larger
/// one takes the buffer it was written to along.
const COPIED_BYTES: usize = 64 * 1024;
/// Messages to live readers that may be on their way at a time.
const PUBLISHED: usize = 8;
/// A message this large gains nothing from the records that come while the one
/// before it is on its way.
const FULL_BYTES: usize = 16 * 1024;
/// How long the next message to live readers waits for the ones before it. A
/// frame that is out for longer belongs to a reader that stopped taking them,
/// and the others get theirs all the same.
const PATIENCE: Duration = Duration::from_millis(20);

/// The places of the frames on their way: small ones, and at most one large one.
/// They only pace the messages. Frames of readers that stopped lose their places,
/// and the client port bounds what those can hold.
#[derive(Debug)]
pub(super) struct Outgoing {
    /// Each released frame tells here whether it was a large one.
    places: ReturnLane<bool, Gated<AtomicWaker>>,
    /// Frames not yet released.
    out: usize,
    /// Most frames that may be out.
    most: usize,
    /// One of them is large.
    large: bool,
    /// The last message was as large as those that never wait for company.
    full: bool,
    /// When the last message was sent, to several readers.
    sent: Option<Duration>,
    /// The next message waits for the ones before it.
    waits: bool,
}

impl Outgoing {
    /// The frames to live readers.
    pub(super) fn publications(wake: Arc<AtomicWaker>) -> Self {
        Self::new(PUBLISHED, wake)
    }

    /// The frames to one reader that catches up: the next one waits until the
    /// one before is gone.
    pub(super) fn replies(wake: Arc<AtomicWaker>) -> Self {
        Self::new(1, wake)
    }

    fn new(most: usize, wake: Arc<AtomicWaker>) -> Self {
        Self {
            places: ReturnLane::new(most, Arc::new(Gated::new(wake))),
            out: 0,
            most,
            large: false,
            full: false,
            sent: None,
            waits: false,
        }
    }

    /// Whether the next message may go. While earlier ones are on their way,
    /// small messages wait: the records that come meanwhile then share one.
    /// A release tells the owner when this says no.
    pub(super) fn ready(&mut self, now: Duration) -> bool {
        self.collect();
        if !self.has_room() {
            self.places.notice().want();
            self.collect();
        }
        if !self.has_room() && self.patience_ends().is_some_and(|end| end <= now) {
            self.write_off();
        }
        self.waits = !self.has_room();
        if !self.waits {
            self.places.notice().ignore();
        }
        !self.waits
    }

    /// When the next message goes without waiting any longer.
    pub(super) fn next_deadline(&self) -> Option<Duration> {
        self.patience_ends().filter(|_| self.waits)
    }

    fn patience_ends(&self) -> Option<Duration> {
        Some(self.sent?.saturating_add(PATIENCE))
    }

    /// Stop counting the frames that are out. They come back to a lane that
    /// nobody reads.
    fn write_off(&mut self) {
        self.places = ReturnLane::new(self.most, self.places.notice().clone());
        self.out = 0;
        self.large = false;
    }

    const fn has_room(&self) -> bool {
        self.out == 0 || (self.full && !self.large && self.out < self.most)
    }

    fn collect(&mut self) {
        while let Some(large) = self.places.try_take() {
            self.out = self.out.saturating_sub(1);
            self.large &= !large;
        }
    }

    /// The payload frame of a message with `decoded` bytes of records: those
    /// written to `buffers`, or those `shared` from a stored batch, unchanged.
    /// A copy, since live readers must not hold the buffers of writers.
    pub(super) fn publish(
        &mut self,
        buffers: &mut Pair,
        shared: Option<Bytes>,
        decoded: usize,
        now: Duration,
    ) -> Bytes {
        self.full = decoded >= FULL_BYTES;
        self.sent = Some(now);
        let payload = shared.as_deref().unwrap_or(&buffers.payload);
        if payload.len() <= COPIED_BYTES {
            let frame = Bytes::copy_from_slice(payload);
            return self.sent(frame, false, Event::CopiedReaderBytes);
        }
        if let Some(shared) = shared {
            buffers.payload.extend_from_slice(&shared);
        }
        self.sent(buffers.freeze(), true, Event::CopiedReaderBytes)
    }

    /// The payload frame of a reply. What is `shared` from a stored batch stays
    /// shared: one reader holds one at a time.
    pub(super) fn reply(&mut self, buffers: &mut Pair, shared: Option<Bytes>) -> Bytes {
        if let Some(shared) = shared {
            return self.sent(shared, true, Event::SharedReaderBytes);
        }
        let large = buffers.payload.len() > COPIED_BYTES;
        let frame = if large {
            buffers.freeze()
        } else {
            Bytes::copy_from_slice(&buffers.payload)
        };
        self.sent(frame, large, Event::CopiedReaderBytes)
    }

    /// `frame` with a place, which it gives back once it is released.
    fn sent(&mut self, frame: Bytes, large: bool, event: Event) -> Bytes {
        profiling::count(event, frame.len() as u64);
        // `ready` left at least one place free.
        let Some(place) = self.places.reserve() else {
            return frame;
        };
        self.out += 1;
        self.large |= large;
        hold(frame, Returning::new(large, Some(place)))
    }
}

#[cfg(test)]
mod tests {
    use super::super::buffers::Buffers;
    use super::*;
    use crate::memory;
    use ozzy_proto::EnvelopeLimits;

    const LIMITS: EnvelopeLimits = EnvelopeLimits {
        max_metadata_bytes: 64,
        max_payload_bytes: 256 * 1024,
    };

    const NOW: Duration = Duration::from_secs(1);

    fn publications() -> Outgoing {
        Outgoing::publications(Arc::new(AtomicWaker::new()))
    }

    /// Send a message of `bytes` records, written to the shard's buffer.
    fn send(outgoing: &mut Outgoing, bytes: usize) -> Option<Bytes> {
        send_at(outgoing, bytes, NOW)
    }

    fn send_at(outgoing: &mut Outgoing, bytes: usize, now: Duration) -> Option<Bytes> {
        outgoing.ready(now).then(|| {
            let buffers = Buffers::default();
            let mut pair = buffers.take(LIMITS);
            pair.payload.resize(bytes, 7);
            outgoing.publish(&mut pair, None, bytes, now)
        })
    }

    #[test]
    fn a_frame_to_live_readers_keeps_no_buffer_of_a_writer() {
        let limits = memory::Limits {
            bytes: 128 * 1024,
            buffers: 1,
            cache_bytes: 0,
        };
        let owner = memory::Domain::new(None, limits.bytes)
            .unwrap()
            .owner(limits)
            .unwrap();
        let buffers = Buffers::default();
        for bytes in [4096, COPIED_BYTES + 1] {
            let mut source = owner.try_lease(bytes).unwrap();
            source.as_mut().fill(7);
            let mut outgoing = publications();
            assert!(outgoing.ready(NOW));
            let stored = Some(source.freeze());
            let frame = outgoing.publish(&mut buffers.take(LIMITS), stored, bytes, NOW);
            assert_eq!(frame, vec![7; bytes]);
            owner.trim_cache();
            assert!(owner.try_lease(bytes).is_ok(), "{bytes} bytes");
        }
    }

    #[test]
    fn records_that_come_while_a_small_message_is_on_its_way_wait_for_it() {
        let mut outgoing = publications();
        let first = send(&mut outgoing, 100).unwrap();
        assert!(!outgoing.ready(NOW));
        drop(first);
        assert!(outgoing.ready(NOW));
    }

    #[test]
    fn a_reader_that_keeps_its_frames_holds_up_the_others_only_for_a_moment() {
        for bytes in [100, FULL_BYTES, COPIED_BYTES + 1] {
            let mut outgoing = publications();
            let mut kept = Vec::new();
            // Many more than its places, as with a reader that has stopped.
            for round in 0..50 {
                let now = NOW + PATIENCE * round;
                assert_eq!(outgoing.next_deadline().unwrap_or(now), now);
                while let Some(frame) = send_at(&mut outgoing, bytes, now) {
                    kept.push(frame);
                }
                assert_eq!(outgoing.next_deadline(), Some(now + PATIENCE));
                assert!(!outgoing.ready(now + PATIENCE / 2));
            }
            assert!(kept.len() >= 50);
            // Its frames come back late and change nothing for the others.
            kept.clear();
            let now = NOW + PATIENCE * 50;
            let next = send_at(&mut outgoing, 100, now).unwrap();
            assert!(!outgoing.ready(now));
            drop(next);
            assert!(outgoing.ready(now));
            assert_eq!(outgoing.next_deadline(), None);
        }
    }

    #[test]
    fn a_reader_that_catches_up_waits_for_its_own_reply_however_long() {
        let mut outgoing = Outgoing::replies(Arc::new(AtomicWaker::new()));
        let _frame = outgoing.reply(&mut Buffers::default().take(LIMITS), None);
        assert!(!outgoing.ready(NOW * 1000));
        assert_eq!(outgoing.next_deadline(), None);
    }

    #[test]
    fn full_messages_follow_each_other_up_to_the_most_frames() {
        let mut outgoing = publications();
        let mut frames: Vec<_> = (0..PUBLISHED)
            .map(|_| send(&mut outgoing, FULL_BYTES).unwrap())
            .collect();
        assert!(!outgoing.ready(NOW));
        frames.pop();
        frames.push(send(&mut outgoing, FULL_BYTES).unwrap());
        assert!(!outgoing.ready(NOW));
    }

    #[test]
    fn a_message_over_the_copy_size_goes_only_one_at_a_time() {
        let mut outgoing = publications();
        let small = send(&mut outgoing, COPIED_BYTES).unwrap();
        let large = send(&mut outgoing, COPIED_BYTES + 1).unwrap();
        drop(small);
        assert!(!outgoing.ready(NOW));
        drop(large);
        assert!(outgoing.ready(NOW));
    }

    #[test]
    fn a_reader_that_catches_up_gets_one_reply_at_a_time() {
        let mut outgoing = Outgoing::replies(Arc::new(AtomicWaker::new()));
        let buffers = Buffers::default();
        let stored = Bytes::from(vec![7; FULL_BYTES]);
        let frame = outgoing.reply(&mut buffers.take(LIMITS), Some(stored.clone()));
        assert_eq!(frame.as_ptr(), stored.as_ptr(), "the stored batch itself");
        assert!(!outgoing.ready(NOW));
        drop(frame);
        assert!(outgoing.ready(NOW));
    }
}
