//! Partitions whose message found no room on its way out.

use super::publications::Audience;
use ozzy_proto::NodeId;
use ozzy_runtime::dispatch::Class;
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    task::Waker,
};

/// Where a message found no room.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Queue {
    Replies(NodeId, Class),
    Publications(Audience),
}

/// What a queue takes before it is full.
#[derive(Clone, Copy, Debug)]
pub(super) struct Room {
    pub(super) messages: usize,
    pub(super) bytes: usize,
}

/// The waiting partitions of each queue, oldest first. As many are woken as the
/// queue has room for. A client may read hundreds of partitions of one shard,
/// and visiting all of them for each place that gets free, or for none, would
/// keep the shard busy for as long as the client is slower than the shard.
#[derive(Debug, Default)]
pub(super) struct Waiting(BTreeMap<Queue, Waiters>);

#[derive(Debug, Default)]
struct Waiters {
    /// Each with the bytes of its message.
    order: VecDeque<(Waker, usize)>,
    /// The partitions in `order`, by what tells their wakers apart.
    known: HashSet<*const ()>,
}

impl Waiting {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Wake `waker` once `queue` has room for `bytes`. A partition that waits
    /// already keeps its place.
    pub(super) fn add(&mut self, queue: Queue, waker: &Waker, bytes: usize) {
        let waiters = self.0.entry(queue).or_default();
        if waiters.known.insert(waker.data()) {
            waiters.order.push_back((waker.clone(), bytes));
        }
    }

    /// Wake the partitions there is `room` for. One that no longer has a message
    /// leaves its room unused, so the caller asks again after their visits.
    pub(super) fn wake(&mut self, mut room: impl FnMut(Queue) -> Room) {
        self.0.retain(|&queue, waiters| {
            let mut room = room(queue);
            while room.messages > 0
                && let Some((waker, bytes)) = waiters
                    .order
                    .pop_front_if(|(_, bytes)| *bytes <= room.bytes)
            {
                room.messages -= 1;
                room.bytes -= bytes;
                waiters.known.remove(&waker.data());
                waker.wake();
            }
            !waiters.order.is_empty()
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::Wake,
    };

    #[derive(Default)]
    struct Partition(AtomicUsize);

    impl Wake for Partition {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    const fn peer(id: u8) -> Queue {
        Queue::Replies(NodeId::from_bytes([id; 16]), Class::Data)
    }

    #[test]
    fn as_many_partitions_wake_as_their_queue_has_room_for() {
        let partitions: Vec<_> = (0..6).map(|_| Arc::new(Partition::default())).collect();
        let wakers: Vec<_> = partitions.iter().cloned().map(Waker::from).collect();
        let woken = || -> Vec<usize> {
            (partitions.iter())
                .map(|partition| partition.0.load(Ordering::Relaxed))
                .collect()
        };
        let mut waiting = Waiting::default();
        for waker in &wakers[..5] {
            waiting.add(peer(1), waker, 10);
            // Refused again on another visit, it still waits once.
            waiting.add(peer(1), waker, 10);
        }
        waiting.add(peer(2), &wakers[5], 10);
        let of = |full: Queue, messages, bytes| {
            move |queue| Room {
                messages: if queue == full { 0 } else { messages },
                bytes,
            }
        };
        // A client with no room does not hold up those of another.
        waiting.wake(of(peer(1), 4, 100));
        assert_eq!(woken(), [0, 0, 0, 0, 0, 1]);
        waiting.wake(of(peer(2), 2, 100));
        assert_eq!(woken(), [1, 1, 0, 0, 0, 1]);
        waiting.wake(of(peer(2), 9, 25));
        assert_eq!(woken(), [1, 1, 1, 1, 0, 1]);
        // It may wait again behind the others.
        waiting.add(peer(1), &wakers[0], 10);
        waiting.wake(of(peer(2), 1, 100));
        assert_eq!(woken(), [1, 1, 1, 1, 1, 1]);
        waiting.wake(of(peer(2), 1, 100));
        assert_eq!(woken(), [2, 1, 1, 1, 1, 1]);
        assert!(waiting.is_empty());
    }
}
