//! Final aliases and unobserved results retain owner-local capacity.

use super::PortError;
use crate::{
    dispatch::{self, Budget},
    memory::hold,
    returning::{ReturnLane, ReturnSlot, Returning},
    signal::{CloseSignal, StateSignal},
};
use omq_tokio::{Message, message::Payload};
use std::{collections::VecDeque, sync::Arc, time::Duration};

/// How long an unreleased publication counts against the budget. One that is out
/// for longer belongs to a subscriber that stopped taking them.
pub const PATIENCE: Duration = Duration::from_millis(100);
/// Most publications that are out for longer.
const LATE_MESSAGES: usize = 1024;
/// Most bytes of them, as a multiple of the budget.
const LATE_BUDGETS: usize = 4;
/// The bucket of publications.
pub(super) const PUBLICATIONS: usize = 2;

/// One earlier charge, given back to the port when its holder drops it.
#[derive(Clone, Copy, Debug)]
enum Release {
    Queue(usize),
    Retained(usize, usize),
    /// The number and the bytes of a publication.
    Published(u64, usize),
}

/// A charge with its return place reserved at admission, so releasing it
/// later cannot fail.
type Credit = Returning<Release, Option<ReturnSlot<Release, StateSignal>>>;

/// The publications that are out, in the order they were sent.
#[derive(Debug, Default)]
struct Published {
    /// The number of the first one in `out`.
    first: u64,
    /// When each was sent, and its bytes. `None` once it is released.
    out: VecDeque<Option<(Duration, usize)>>,
    /// Those out for longer than `PATIENCE`, which the budget no longer counts.
    late: (usize, usize),
}

impl Published {
    /// The number of the next publication.
    fn next(&self) -> u64 {
        self.first.saturating_add(self.out.len() as u64)
    }

    /// Whether the budget still counted this one.
    fn release(&mut self, number: u64, bytes: usize) -> bool {
        let Some(index) = number.checked_sub(self.first) else {
            self.late.0 -= 1;
            self.late.1 -= bytes;
            return false;
        };
        if let Some(sent) = usize::try_from(index)
            .ok()
            .and_then(|index| self.out.get_mut(index))
        {
            *sent = None;
        }
        self.skip_released();
        true
    }

    fn skip_released(&mut self) {
        while self.out.pop_front_if(|sent| sent.is_none()).is_some() {
            self.first += 1;
        }
    }

    /// Stop counting the oldest one if it is late and fewer than `bytes` are.
    /// Returns its bytes.
    fn write_off(&mut self, now: Duration, most: usize) -> Option<usize> {
        let (sent, bytes) = (*self.out.front()?)?;
        let late = self.late.1.saturating_add(bytes);
        if sent.saturating_add(PATIENCE) > now || self.late.0 >= LATE_MESSAGES || late > most {
            return None;
        }
        self.out.pop_front();
        self.first += 1;
        self.late = (self.late.0 + 1, late);
        self.skip_released();
        Some(bytes)
    }
}

#[derive(Debug)]
pub(super) struct Capacity {
    pub(super) limits: [Budget; 3],
    used: [Budget; 3],
    published: Published,
    returns: ReturnLane<Release, StateSignal>,
    /// Closed by either end: the shard's port or the dispatcher's mailbox.
    pub(super) closed: CloseSignal,
}

impl Capacity {
    pub(super) fn new(limits: [Budget; 3], return_slots: usize) -> Self {
        Self {
            limits,
            used: [Budget::default(); 3],
            published: Published::default(),
            returns: ReturnLane::new(
                return_slots.saturating_add(LATE_MESSAGES),
                Arc::new(StateSignal::default()),
            ),
            closed: CloseSignal::default(),
        }
    }

    /// Changes whenever capacity comes back.
    pub(super) fn changed(&self) -> &Arc<StateSignal> {
        self.returns.notice()
    }

    pub(super) fn collect(&mut self) {
        let (used, published) = (&mut self.used, &mut self.published);
        // Fixed-size returns: at most 64 events (2 KiB) per owner turn.
        self.returns.drain(64, |released| match released {
            // Each release returns exactly one earlier charge.
            Release::Queue(bucket) => {
                let used = &mut used[bucket];
                used.queue_slots = used.queue_slots.saturating_sub(1);
            }
            Release::Retained(bucket, bytes) => {
                let used = &mut used[bucket];
                used.retained_messages = used.retained_messages.saturating_sub(1);
                used.bytes = used.bytes.saturating_sub(bytes);
            }
            Release::Published(number, bytes) => {
                if published.release(number, bytes) {
                    let used = &mut used[PUBLICATIONS];
                    used.retained_messages = used.retained_messages.saturating_sub(1);
                    used.bytes = used.bytes.saturating_sub(bytes);
                }
            }
        });
    }

    /// Reserve for a publication. When the budget is used up, it stops counting
    /// those that are out for too long.
    pub(super) fn reserve_publication(
        &mut self,
        bytes: usize,
        now: Duration,
    ) -> Result<(QueueSlot, Retention), PortError> {
        let most = self.limits[PUBLICATIONS].bytes.saturating_mul(LATE_BUDGETS);
        loop {
            let error = match self.reserve(PUBLICATIONS, bytes) {
                Ok(reserved) => {
                    self.published.out.push_back(Some((now, bytes)));
                    return Ok(reserved);
                }
                Err(error) => error,
            };
            let full = matches!(
                error,
                PortError::Admission(dispatch::SendFailure::Admission(_))
            );
            let late = full.then(|| self.published.write_off(now, most));
            let Some(late) = late.flatten() else {
                return Err(error);
            };
            let used = &mut self.used[PUBLICATIONS];
            used.retained_messages = used.retained_messages.saturating_sub(1);
            used.bytes = used.bytes.saturating_sub(late);
        }
    }

    pub(super) fn reserve(
        &mut self,
        bucket: usize,
        bytes: usize,
    ) -> Result<(QueueSlot, Retention), PortError> {
        self.collect();
        if self.closed.is_closed() {
            return Err(PortError::Admission(dispatch::SendFailure::Closed));
        }
        let limit = self.limits[bucket];
        let used = &mut self.used[bucket];
        let full = PortError::Admission(dispatch::SendFailure::Admission(dispatch::Error::Full));
        if used.queue_slots >= limit.queue_slots
            || used.retained_messages >= limit.retained_messages
            || bytes > limit.bytes.saturating_sub(used.bytes)
        {
            return Err(full);
        }
        let (Some(queue_return), Some(retained_return)) =
            (self.returns.reserve(), self.returns.reserve())
        else {
            return Err(full);
        };
        // The limit checks above keep each charge within its budget.
        used.queue_slots = used.queue_slots.saturating_add(1);
        used.retained_messages = used.retained_messages.saturating_add(1);
        used.bytes = used.bytes.saturating_add(bytes);
        let queue = Returning::new(Release::Queue(bucket), Some(queue_return));
        let release = if bucket == PUBLICATIONS {
            Release::Published(self.published.next(), bytes)
        } else {
            Release::Retained(bucket, bytes)
        };
        let retained = Returning::new(release, Some(retained_return));
        Ok((QueueSlot { _credit: queue }, Retention(Arc::new(retained))))
    }
}

/// Rides in a queued command's header; dropping the header returns the slot.
#[derive(Debug)]
pub(super) struct QueueSlot {
    _credit: Credit,
}

#[derive(Clone, Debug)]
pub(super) struct Retention(Arc<Credit>);

impl Retention {
    fn bytes(&self) -> usize {
        match **self.0 {
            Release::Retained(_, bytes) | Release::Published(_, bytes) => bytes,
            Release::Queue(_) => 0,
        }
    }
}

impl Retention {
    pub(super) fn message(&self, mut message: Message) -> Message {
        let parts = std::iter::from_fn(|| message.pop_front_payload()).map(|payload| {
            let retained = payload.retained_size().unwrap_or(self.bytes());
            let bytes = hold(payload.as_bytes(), self.clone());
            Payload::from_bytes_with_retained_size(
                bytes,
                retained.max(payload.len()).saturating_add(256),
            )
        });
        Message::multipart_payloads(parts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BUDGET: Budget = Budget {
        queue_slots: 4,
        retained_messages: 4,
        bytes: 400,
    };

    fn capacity() -> Capacity {
        Capacity::new([BUDGET; 3], 24)
    }

    /// Publish until the budget is used up, and give the queue slots back.
    fn fill(capacity: &mut Capacity, bytes: usize, now: Duration) -> Vec<Retention> {
        std::iter::from_fn(|| capacity.reserve_publication(bytes, now).ok())
            .map(|(_, retained)| retained)
            .collect()
    }

    #[test]
    fn publications_a_stopped_subscriber_keeps_leave_room_for_later_ones() {
        let mut capacity = capacity();
        let mut now = Duration::from_secs(1);
        let mut kept = fill(&mut capacity, 50, now);
        assert_eq!(kept.len(), 4);
        assert!(fill(&mut capacity, 50, now + PATIENCE / 2).is_empty());
        for _ in 0..3 {
            now += PATIENCE;
            kept.extend(fill(&mut capacity, 50, now));
        }
        assert_eq!(kept.len(), 16);
        // Those of the others come back at once and are the only ones counted.
        now += PATIENCE;
        let released = fill(&mut capacity, 50, now);
        drop(released);
        assert_eq!(fill(&mut capacity, 50, now).len(), 4);
        kept.clear();
        capacity.collect();
        assert_eq!(capacity.published.late, (0, 0));
        assert_eq!(capacity.used[PUBLICATIONS], Budget::default());
        assert_eq!(fill(&mut capacity, 50, now).len(), 4);
    }

    #[test]
    fn late_publications_hold_a_bounded_number_of_bytes() {
        let mut capacity = capacity();
        let mut kept = Vec::new();
        for round in 1..=100 {
            kept.extend(fill(&mut capacity, 100, PATIENCE * round));
        }
        assert_eq!(kept.len(), 4 * (1 + LATE_BUDGETS));
        assert_eq!(capacity.published.late, (16, 1600));
        // Released out of order, each makes room for another.
        kept.swap_remove(3);
        assert_eq!(fill(&mut capacity, 100, PATIENCE * 200).len(), 1);
    }

    #[test]
    fn replies_and_commands_keep_their_capacity_until_released() {
        let mut capacity = capacity();
        for bucket in [0, 1] {
            let (_, retained) = capacity.reserve(bucket, 400).unwrap();
            assert!(capacity.reserve(bucket, 1).is_err());
            drop(retained);
            assert!(capacity.reserve(bucket, 400).is_ok());
        }
    }
}
