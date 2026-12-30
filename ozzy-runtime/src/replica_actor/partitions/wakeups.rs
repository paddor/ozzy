//! Which partitions a shard visits: the one wake path of each partition.
//! Storage results, submitted proposals, and input wake their own partition;
//! each visit reports the partition's next timer, and whether its role
//! waits for the storage lane to complete any job. The shard finds marked
//! partitions in a bit set and due timers in an ordered set, so a turn
//! costs what it visits, not what the shard holds. A safety sweep visits a
//! bounded run of partitions per interval and counts the work only it found.

use super::bits::Bits;
use super::woken::{Ready, Visiting, Woken};
use super::{PartitionActors, PartitionError};
use crate::replica_actor::deadline::Earliest;
use crate::replica_actor::shared_readers::SharedReaders;
use omq_tokio::{Message, TrySendError};
use ozzy_proto::GroupId;
use std::{
    collections::BTreeSet,
    sync::Arc,
    task::{Context, Waker},
    time::Duration,
};

/// How often a shard also visits some partitions nothing called for.
const SAFETY_SWEEP: Duration = Duration::from_millis(100);

/// Rounds of one partition visit while it makes progress or wakes itself.
const VISIT_ROUNDS: usize = 4;

/// What one partition visit did.
#[derive(Debug, Clone, Copy)]
struct Visit {
    /// Some round made progress.
    progressed: bool,
    /// The last round made progress or the partition woke itself, so it
    /// wants another visit.
    more: bool,
}

/// One partition's marks, at its slot.
#[derive(Debug)]
struct Mark {
    woken: Arc<Woken>,
    waker: Waker,
    /// The partition's mark number, fixed while it lives in the shard.
    id: usize,
    /// The partition's next timer, as of its last visit.
    deadline: Option<Duration>,
    /// Its last visit had a send refused, so it waits for room.
    refused: bool,
}

#[derive(Debug)]
pub(super) struct Wakeups {
    ready: Arc<Ready>,
    /// Each partition's marks, by slot.
    marks: Vec<Mark>,
    /// The slot of each mark number in use.
    slots: Vec<Option<usize>>,
    free: Vec<usize>,
    /// Mark numbers taken from `ready` or due by timer, not visited yet.
    pending: Bits,
    /// The mark number a turn looks for first.
    first: usize,
    /// The partitions' timers by mark number, earliest first.
    timers: BTreeSet<(Duration, usize)>,
    /// Mark numbers of partitions whose role suspected stalled storage at
    /// its last visit. The lane completing a job, for any partition, ends
    /// that.
    stalled: BTreeSet<usize>,
    sweep: Duration,
    swept: Option<Duration>,
    /// The slot the next sweep starts at.
    cursor: usize,
    /// Visits where only the sweep found progress: missed wakeups.
    missed: u64,
    /// A `poll_progress` follows before the shard waits, so input marks
    /// its partition without waking the shard.
    deferred: bool,
}

/// Wakes deferred by `PartitionActors::defer_wakes`. Dropping it, or the
/// next `poll_progress`, ends the deferral on this thread.
#[must_use = "dropping it ends the deferral"]
#[derive(Debug)]
pub struct DeferredWakes(Arc<Ready>);

impl Drop for DeferredWakes {
    fn drop(&mut self) {
        self.0.undefer();
    }
}

impl Wakeups {
    pub(super) fn new(slots: usize, capacity: usize) -> Self {
        let capacity = capacity.max(slots);
        let mut wakeups = Self {
            ready: Arc::new(Ready::new(capacity)),
            marks: Vec::with_capacity(slots),
            slots: vec![None; capacity],
            free: (0..capacity).rev().collect(),
            pending: Bits::new(capacity),
            first: 0,
            timers: BTreeSet::new(),
            stalled: BTreeSet::new(),
            sweep: SAFETY_SWEEP,
            swept: None,
            cursor: 0,
            missed: 0,
            deferred: false,
        };
        for _ in 0..slots {
            wakeups.grow();
        }
        wakeups
    }

    /// No mark number is left for one more partition.
    pub(super) fn full(&self) -> bool {
        self.free.is_empty()
    }

    /// Marks for one more partition, set so it gets its first visit.
    pub(super) fn grow(&mut self) {
        let Some(id) = self.free.pop() else {
            return;
        };
        let woken = Arc::new(Woken::new(self.ready.clone(), id));
        self.slots[id] = Some(self.marks.len());
        self.marks.push(Mark {
            waker: Waker::from(woken.clone()),
            woken,
            id,
            deadline: None,
            refused: false,
        });
        self.ready.wake();
    }

    /// Drop the marks of `slot`. The last partition takes the slot, as in
    /// the actor list, and keeps its mark number. A waker of the dropped
    /// partition that fires later marks a number nobody holds, or its next
    /// holder, which then gets one visit for nothing.
    pub(super) fn swap_remove(&mut self, slot: usize) {
        let Mark { id, deadline, .. } = self.marks.swap_remove(slot);
        if let Some(deadline) = deadline {
            self.timers.remove(&(deadline, id));
        }
        self.stalled.remove(&id);
        self.pending.clear(id);
        self.slots[id] = None;
        self.free.push(id);
        if let Some(moved) = self.marks.get(slot) {
            self.slots[moved.id] = Some(slot);
        }
    }

    /// When the next safety sweep is due.
    fn sweep_due(&self) -> Duration {
        self.swept
            .map_or(Duration::ZERO, |swept| swept.saturating_add(self.sweep))
    }

    /// Gather what calls for a visit: marks set since the last turn and
    /// timers that came due.
    fn collect(&mut self, now: Duration) {
        self.ready.drain(self.pending.words());
        while let Some(&(deadline, id)) = self.timers.first() {
            if deadline > now {
                break;
            }
            self.timers.pop_first();
            if let Some(slot) = self.slots[id] {
                self.marks[slot].deadline = None;
            }
            self.pending.set(id);
        }
    }

    /// The mark number this turn looks for first: one later on every call,
    /// so a shared bounded transport serves every partition first in turn.
    fn rotate(&mut self) -> usize {
        self.first = (self.first + 1) % self.slots.len().max(1);
        self.first
    }

    /// Something other than the sweep already calls for a visit.
    fn marked(&self, slot: usize) -> bool {
        let mark = &self.marks[slot];
        self.pending.test(mark.id) || mark.woken.is_set()
    }

    /// Keep what a visit of `slot` left: the next timer, and whether the role
    /// waits for storage.
    fn record(&mut self, slot: usize, deadline: Option<Duration>, stalled: bool) {
        let mark = &mut self.marks[slot];
        let id = mark.id;
        if mark.deadline != deadline {
            if let Some(old) = mark.deadline {
                self.timers.remove(&(old, id));
            }
            if let Some(new) = deadline {
                self.timers.insert((new, id));
            }
            mark.deadline = deadline;
        }
        if stalled {
            self.stalled.insert(id);
        } else {
            self.stalled.remove(&id);
        }
    }
}

impl PartitionActors {
    /// Sweep once per `sweep` instead.
    #[cfg(test)]
    pub(crate) fn with_safety_sweep(mut self, sweep: Duration) -> Self {
        self.wakeups.sweep = sweep;
        self
    }

    /// Visits where only the safety sweep found progress, each a wakeup
    /// nobody registered.
    pub fn sweep_progress(&self) -> u64 {
        self.wakeups.missed
    }

    /// When the caller must poll again without a wakeup: the earliest
    /// partition timer or the next safety sweep.
    pub fn next_deadline(&self) -> Duration {
        let sweep = self.wakeups.sweep_due();
        let timer = self.wakeups.timers.first().map(|&(deadline, _)| deadline);
        timer
            .into_iter()
            .chain(self.withdrawal_deadline())
            .fold(sweep, Duration::min)
    }

    /// Until the next `poll_progress`, input marks its partition without
    /// waking the shard, since that call visits it anyway. So does any wake
    /// of a partition on this thread, such as a submission to its queue,
    /// until the returned guard drops. The caller must poll progress before
    /// it waits again.
    pub fn defer_wakes(&mut self) -> DeferredWakes {
        self.wakeups.deferred = true;
        self.wakeups.ready.defer();
        DeferredWakes(self.wakeups.ready.clone())
    }

    /// Visit every partition at the next poll, so each re-arms its timers
    /// after a change none of them registered, such as the clock guard
    /// resuming.
    pub fn wake_all(&self) {
        for slot in 0..self.slots.len() {
            self.touch(slot);
        }
    }

    /// Visit the partition of `group` at the next poll, if there is one.
    pub fn wake(&self, group: GroupId) {
        if let Some(&slot) = self.index.get(&group) {
            self.touch(slot);
        }
    }

    /// Mark a partition that received work outside its own visit, and wake
    /// the shard to visit it unless a poll is already due.
    pub(super) fn touch(&self, slot: usize) {
        let mark = &self.wakeups.marks[slot];
        if self.wakeups.deferred {
            mark.woken.keep();
        } else {
            mark.waker.wake_by_ref();
        }
    }

    /// Visit at most `turn_actors` partitions that have something to
    /// observe, and at most as many for a due sweep.
    pub(super) fn poll_woken(
        &mut self,
        cx: &mut Context<'_>,
        now: Duration,
        try_send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Result<(), PartitionError> {
        self.wakeups.deferred = false;
        self.wakeups.ready.undefer();
        self.wakeups.ready.register(cx.waker());
        self.wakeups.collect(now);
        self.mark_moved();
        if self.turn_woken(now, try_send)? {
            cx.waker().wake_by_ref();
        }
        Ok(())
    }

    /// Whether the shard must turn again at once.
    fn turn_woken(
        &mut self,
        now: Duration,
        try_send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Result<bool, PartitionError> {
        let due = self.visit_due(now, try_send)?;
        // A visit can complete a job after the turn passed a partition that
        // waits for one. The sweep must not take that for a missed wakeup.
        let moved = self.mark_moved();
        let swept = self.sweep_some(now, try_send)?;
        Ok(self.mark_moved() || moved || due || swept)
    }

    /// Visit pending partitions in mark order from this turn's first.
    fn visit_due(
        &mut self,
        now: Duration,
        try_send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Result<bool, PartitionError> {
        let first = self.wakeups.rotate();
        let (mut at, mut wrapped, mut visits, mut again) = (first, false, 0, false);
        loop {
            let id = match self.wakeups.pending.next(at) {
                Some(id) if !wrapped || id < first => id,
                None if !wrapped => {
                    (at, wrapped) = (0, true);
                    continue;
                }
                _ => break,
            };
            if visits == self.turn_actors {
                // The rest stays pending for the next call.
                return Ok(true);
            }
            at = id + 1;
            self.wakeups.pending.clear(id);
            // A mark of a partition that left names nobody.
            let Some(slot) = self.wakeups.slots[id] else {
                continue;
            };
            visits += 1;
            again |= self.visit_woken(slot, now, try_send)?.more;
        }
        Ok(again)
    }

    /// Once per sweep interval, visit the next run of partitions that
    /// nothing else called for.
    fn sweep_some(
        &mut self,
        now: Duration,
        try_send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Result<bool, PartitionError> {
        if now < self.wakeups.sweep_due() {
            return Ok(false);
        }
        self.wakeups.swept = Some(now);
        let count = self.slots.len();
        let mut again = false;
        for _ in 0..self.turn_actors.min(count) {
            let slot = self.wakeups.cursor % count;
            self.wakeups.cursor = slot + 1;
            if self.wakeups.marked(slot) {
                continue;
            }
            // One that waits for room may find some before its turn comes.
            let waits = self.wakeups.marks[slot].refused;
            let visit = self.visit_woken(slot, now, try_send)?;
            if visit.progressed && !waits {
                self.wakeups.missed = self.wakeups.missed.saturating_add(1);
                crate::profiling::event(crate::profiling::Event::PartitionSweepProgress);
            }
            again |= visit.more;
        }
        Ok(again)
    }

    /// Make partitions pending whose role waits for the storage lane, once
    /// the lane completed a job.
    fn mark_moved(&mut self) -> bool {
        let Self { slots, wakeups, .. } = self;
        let mut moved = false;
        for &id in &wakeups.stalled {
            if wakeups.slots[id].is_some_and(|slot| slots[slot].actor.storage_moved() == Some(true))
            {
                wakeups.pending.set(id);
                moved = true;
            }
        }
        moved
    }

    /// Visit a partition under its own waker, then record its next timer.
    /// Progress often enables more work in the same partition, such as a
    /// vote after an observed write, and the partition's own wakes during a
    /// round only set its mark. Repeat rounds while either happens, up to
    /// `VISIT_ROUNDS`, instead of spending whole shard turns.
    fn visit_woken(
        &mut self,
        slot: usize,
        now: Duration,
        try_send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Result<Visit, PartitionError> {
        self.visited.groups.push(self.slots[slot].actor.group());
        let mut refused = false;
        let Mark { woken, waker, .. } = &self.wakeups.marks[slot];
        let (woken, waker) = (woken.clone(), waker.clone());
        let mut partition = Context::from_waker(&waker);
        let visiting = Visiting::enter(&woken);
        let mut visited = Ok(Visit {
            progressed: false,
            more: false,
        });
        for _ in 0..VISIT_ROUNDS {
            woken.take();
            let round = self.visit(slot, &mut partition, now, &mut |cx, message| {
                let sent = try_send(cx, message);
                refused |= matches!(sent, Err(TrySendError::Full(_)));
                sent
            });
            visited = visited.and_then(|visit| {
                let progress = round?;
                Ok(Visit {
                    progressed: visit.progressed || progress,
                    more: progress || woken.is_set(),
                })
            });
            if !visited.as_ref().is_ok_and(|visit| visit.more) {
                break;
            }
        }
        drop(visiting);
        self.visited.progressed |= visited.as_ref().is_ok_and(|visit| visit.progressed);
        // Progress can leave more to observe in the same partition.
        if visited.as_ref().is_ok_and(|visit| visit.more) {
            woken.keep();
        }
        let deadline = self.slot_deadline(slot, now);
        let stalled = self.slots[slot].actor.storage_moved().is_some();
        self.wakeups.marks[slot].refused = refused;
        self.wakeups.record(slot, deadline, stalled);
        visited
    }

    /// The partition actor's timers, its group coordinator's, and its readers'.
    fn slot_deadline(&self, slot: usize, now: Duration) -> Option<Duration> {
        let coordinator = self.slots[slot]
            .coordinator
            .as_ref()
            .and_then(|service| service.coordinator.next_deadline(now));
        Earliest::after(now)
            .at(self.slots[slot].actor.next_deadline(now))
            .at(coordinator)
            .at((self.slots[slot].readers.as_ref()).and_then(SharedReaders::next_deadline))
            .get()
    }
}

#[cfg(test)]
mod tests {
    use super::{DeferredWakes, Wakeups};
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Wake, Waker},
        time::Duration,
    };

    /// A shard waker that counts its wakes.
    #[derive(Default)]
    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Each slot's mark number.
    fn ids(wakeups: &Wakeups) -> Vec<usize> {
        wakeups.marks.iter().map(|mark| mark.id).collect()
    }

    const fn at(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    /// Pending mark numbers in order, taken.
    fn pending(wakeups: &mut Wakeups) -> Vec<usize> {
        let mut found = Vec::new();
        while let Some(id) = wakeups.pending.next(0) {
            wakeups.pending.clear(id);
            found.push(id);
        }
        found
    }

    #[test]
    fn new_partitions_are_pending_and_due_timers_join_them() {
        let mut wakeups = Wakeups::new(3, 4);
        wakeups.collect(at(0));
        assert_eq!(pending(&mut wakeups), [0, 1, 2]);
        wakeups.record(0, Some(at(30)), false);
        wakeups.record(1, Some(at(20)), false);
        // A later timer replaces the earlier one of the same partition.
        wakeups.record(1, Some(at(40)), false);
        wakeups.collect(at(29));
        assert_eq!(pending(&mut wakeups), [] as [usize; 0]);
        wakeups.collect(at(30));
        assert_eq!(pending(&mut wakeups), [0]);
        let deadlines: Vec<_> = wakeups.marks.iter().map(|mark| mark.deadline).collect();
        assert_eq!(deadlines, [None, Some(at(40)), None]);
        assert_eq!(wakeups.timers.first(), Some(&(at(40), 1)));
    }

    #[test]
    fn a_wake_and_work_left_over_mark_only_their_partition() {
        let mut wakeups = Wakeups::new(3, 3);
        wakeups.collect(at(0));
        pending(&mut wakeups);
        for mark in &wakeups.marks {
            mark.woken.take();
        }
        wakeups.marks[2].woken.keep();
        wakeups.marks[0].waker.wake_by_ref();
        assert!(wakeups.marked(0) && !wakeups.marked(1) && wakeups.marked(2));
        wakeups.collect(at(0));
        assert_eq!(pending(&mut wakeups), [0, 2]);
    }

    #[test]
    fn deferred_wakes_on_the_shard_thread_only_mark_their_partition() {
        let mut wakeups = Wakeups::new(3, 3);
        wakeups.collect(at(0));
        pending(&mut wakeups);
        let count = Arc::new(Count::default());
        let shard = Waker::from(count.clone());
        let wakes = || count.0.load(Ordering::Relaxed);
        wakeups.ready.register(&shard);
        wakeups.ready.defer();
        let deferred = DeferredWakes(wakeups.ready.clone());
        wakeups.marks[0].waker.wake_by_ref();
        assert_eq!(wakes(), 0);
        // Another thread still wakes the shard.
        let other = wakeups.marks[1].waker.clone();
        std::thread::spawn(move || other.wake()).join().unwrap();
        assert_eq!(wakes(), 1);
        // Dropping the guard ends the deferral.
        wakeups.ready.register(&shard);
        drop(deferred);
        wakeups.marks[2].waker.wake_by_ref();
        assert_eq!(wakes(), 2);
        wakeups.collect(at(0));
        assert_eq!(pending(&mut wakeups), [0, 1, 2]);
    }

    #[test]
    fn a_partition_that_moves_slots_keeps_its_mark_number() {
        let mut wakeups = Wakeups::new(3, 3);
        assert!(wakeups.full());
        wakeups.collect(at(0));
        pending(&mut wakeups);
        wakeups.record(0, Some(at(10)), true);
        wakeups.record(2, Some(at(20)), true);
        let gone = wakeups.marks[0].waker.clone();
        wakeups.swap_remove(0);
        // The last partition took slot 0 with its number, timer and stall.
        assert_eq!(ids(&wakeups), [2, 1]);
        assert_eq!(wakeups.slots, [None, Some(1), Some(0)]);
        assert_eq!(wakeups.timers.iter().collect::<Vec<_>>(), [&(at(20), 2)]);
        assert_eq!(wakeups.stalled.iter().collect::<Vec<_>>(), [&2]);
        // A waker of the removed partition names nobody.
        gone.wake();
        wakeups.collect(at(0));
        assert_eq!(pending(&mut wakeups), [0]);
        assert_eq!(wakeups.slots[0], None);
        // The next partition takes the free number and starts marked.
        assert!(!wakeups.full());
        wakeups.grow();
        assert_eq!(ids(&wakeups), [2, 1, 0]);
        wakeups.collect(at(0));
        assert_eq!(pending(&mut wakeups), [0]);
        assert_eq!(wakeups.rotate(), 1);
    }
}
