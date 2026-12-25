//! Bounded shared-shard scheduling. Partition authority stays inside each actor.

use futures::{StreamExt, stream::FuturesUnordered};
use omq_tokio::{Message, TrySendError};
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, directory::RouteState};
use ozzy_replication::driver::CleanStop;
use std::{
    collections::{BTreeMap, VecDeque},
    future::Future,
    task::{Context, Poll},
    time::Duration,
};

use super::catch_up::Turns;
use super::shared_readers::SharedReaders;
use super::{
    ActorError, GroupCoordinator, HandoverError, NativeIntake, NativeIntakeError, ScheduleError,
    ScheduledRecovery,
};
use crate::frontend::Links;
use wakeups::Wakeups;

mod actor;
mod bits;
mod membership;
mod replication;
mod resting;
mod services;
mod wakeups;
mod woken;

pub use actor::{PartitionActor, PartitionStatus, SessionReplacement};
pub use membership::Uninserted;
pub use wakeups::DeferredWakes;

/// One application shard's fixed actor set. No actor or journal threads/tasks
/// are spawned here. All file futures use the actors' shared backend clients.
#[derive(Debug)]
pub struct PartitionActors {
    slots: Vec<Slot>,
    recovered: VecDeque<GroupId>,
    index: BTreeMap<GroupId, usize>,
    /// Most actors this shard may hold at once.
    maximum: usize,
    turn_actors: usize,
    next: usize,
    remaining: usize,
    now: Duration,
    stopped: bool,
    wakeups: Option<Box<Wakeups>>,
    turns: u64,
    beats: Option<resting::ShardBeats>,
    /// Shared by the copies that need a checkpoint.
    checkpoint_turns: Turns,
}

/// One partition's actor and the services attached to it.
#[derive(Debug)]
struct Slot {
    actor: PartitionActor,
    /// What the log calls the partition: its group, or a name given to it.
    /// Absent only during a visit.
    name: Option<Box<str>>,
    native: Option<NativeService>,
    coordinator: Option<NativeCoordinator>,
    readers: Option<SharedReaders>,
    log: Option<super::log_service::LogService>,
}

impl Slot {
    /// `actor` without services.
    fn new(actor: PartitionActor) -> Self {
        Self {
            name: Some(actor.group().to_string().into()),
            actor,
            native: None,
            coordinator: None,
            readers: None,
            log: None,
        }
    }

    /// Drop the client services of an actor that recovers again. Its log
    /// stays and loses its lane.
    fn quarantine(&mut self) {
        self.native = None;
        self.coordinator = None;
        self.readers = None;
        if let Some(log) = &mut self.log {
            log.detach();
        }
    }
}

#[derive(Debug)]
struct NativeService {
    intake: NativeIntake,
    links: Links,
}

#[derive(Debug)]
struct NativeCoordinator {
    coordinator: GroupCoordinator,
    links: Links,
}

impl PartitionActors {
    /// Actors must already have taken their bounded proposal lanes and leases.
    /// Empty shards are valid. `maximum` bounds metadata; `turn_actors` bounds
    /// CPU turns regardless of partition count. Payload admission stays separate.
    pub fn new(
        actors: Vec<PartitionActor>,
        maximum: usize,
        turn_actors: usize,
    ) -> Result<Self, PartitionError> {
        if maximum == 0 || actors.len() > maximum || turn_actors == 0 || turn_actors > 1024 {
            return Err(PartitionError::Limits);
        }
        let mut index = BTreeMap::new();
        for (slot, actor) in actors.iter().enumerate() {
            if index.insert(actor.group(), slot).is_some() {
                return Err(PartitionError::Duplicate);
            }
        }
        let checkpoint_turns = Turns::default();
        let slots = actors.into_iter().map(|mut actor| {
            actor.share_turns(&checkpoint_turns);
            Slot::new(actor)
        });
        Ok(Self {
            recovered: VecDeque::with_capacity(slots.len()),
            slots: slots.collect(),
            index,
            maximum,
            turn_actors,
            next: 0,
            remaining: 0,
            now: Duration::ZERO,
            stopped: false,
            wakeups: None,
            turns: 0,
            beats: None,
            checkpoint_turns,
        })
    }

    /// Partition visits since creation. A scheduling diagnostic.
    pub fn turns(&self) -> u64 {
        self.turns
    }

    /// Number of configured partition actors.
    pub fn len(&self) -> usize {
        self.slots.len()
    }
    /// Whether this shard has no assigned partitions.
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Observe one newly published recovery handoff. A scheduling turn creates
    /// at most `turn_actors` notices. Drain them and install normal services
    /// before polling again. Group scan order need not match the caller's scan.
    pub fn take_recovered(&mut self) -> Option<GroupId> {
        self.recovered.pop_front()
    }

    /// Inspect one known partition's current state.
    pub fn status(&self, group: GroupId) -> Option<PartitionStatus> {
        self.index
            .get(&group)
            .map(|&slot| self.slots[slot].actor.status())
    }

    /// Whether the copy of `group` recovers, or does so from its next turn on.
    /// It has no vote meanwhile, and what was proposed to it before ends
    /// without an answer.
    pub fn recovers(&self, group: GroupId) -> bool {
        let slot = self.index.get(&group);
        slot.is_some_and(|&slot| match &self.slots[slot].actor {
            PartitionActor::Local(_) => false,
            PartitionActor::Replicated(normal) => normal.needs_checkpoint_recovery(),
            PartitionActor::Recovering(_) => true,
        })
    }

    /// Whether a known replicated partition's role suspects stalled storage.
    #[cfg(test)]
    pub(crate) fn storage_stalled(&self, group: GroupId) -> Option<bool> {
        let slot = *self.index.get(&group)?;
        Some(self.slots[slot].actor.storage_moved().is_some())
    }

    /// Whether a known local partition has no write or durable evidence outstanding.
    #[cfg(test)]
    pub(crate) fn storage_idle(&self, group: GroupId) -> Option<bool> {
        self.index
            .get(&group)
            .and_then(|&slot| self.slots[slot].actor.storage_idle())
    }

    /// Committed facts of one known partition, for diagnostics.
    pub fn facts(
        &self,
        group: GroupId,
        partition: PartitionIncarnation,
    ) -> Option<crate::replica_journal::PartitionFacts> {
        self.index
            .get(&group)
            .and_then(|&slot| self.slots[slot].actor.facts(partition))
    }

    /// Initial watch identity. This observation cannot activate write authority.
    pub fn route_state(
        &self,
        group: GroupId,
        partition: PartitionIncarnation,
    ) -> Option<RouteState> {
        self.index
            .get(&group)
            .map(|&slot| self.slots[slot].actor.route_state(partition))
    }

    /// Start handing `group`, which this broker leads, to `target`. The
    /// partition's status shows whether it did: `target` leads, or this
    /// broker still does after a second.
    pub fn hand_over(&mut self, group: GroupId, target: NodeId) -> Result<(), HandoverError> {
        let slot = self.index.get(&group).filter(|_| !self.stopped);
        let slot = *slot.ok_or(HandoverError::NotLeader)?;
        self.slots[slot].actor.hand_over(target)?;
        self.touch(slot);
        Ok(())
    }

    pub(super) fn observe_route(&self, route: &mut RouteState) -> bool {
        !self.stopped
            && self
                .index
                .get(&route.group)
                .is_some_and(|&slot| self.slots[slot].actor.observe_route(route))
    }

    /// Poll at most `turn_actors` partition turns. Pending file work never blocks
    /// another actor. Partial scans self-wake; a full idle scan sleeps until an
    /// actor wakes it or the caller supplies input, transport progress, or time.
    ///
    /// `try_send` must return the owning message on `Full` and arrange a wakeup
    /// when capacity returns. Timer observations come from the broker/simulator.
    /// Cancellation retains scan position and every admitted storage operation.
    pub fn poll_progress(
        &mut self,
        cx: &mut Context<'_>,
        now: Duration,
        mut try_send: impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Poll<Result<(), PartitionError>> {
        if let Err(error) = self.observe(now) {
            return Poll::Ready(Err(error));
        }
        self.beat_round(now);
        if let Some(wakeups) = self.wakeups.take() {
            let (wakeups, result) = self.poll_woken(wakeups, cx, now, &mut try_send);
            self.wakeups = Some(wakeups);
            return match result {
                Ok(()) => Poll::Pending,
                Err(error) => Poll::Ready(Err(error)),
            };
        }
        if self.remaining == 0 {
            self.remaining = self.slots.len();
            // A complete scan ends where it began. Start the next one a
            // partition later, so a shared bounded transport serves every
            // partition first in turn. A shard may host no partition.
            if !self.slots.is_empty() {
                self.next = (self.next + 1) % self.slots.len();
            }
        }
        let mut changed = false;
        for _ in 0..self.turn_actors.min(self.remaining) {
            let slot = self.next;
            self.next = (self.next + 1) % self.slots.len();
            self.remaining -= 1;
            match self.visit(slot, cx, now, &mut try_send) {
                Ok(progress) => changed |= progress,
                Err(error) => return Poll::Ready(Err(error)),
            }
        }
        if changed || self.remaining > 0 {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }

    /// Visit one partition. What it logs names it.
    fn visit(
        &mut self,
        slot: usize,
        cx: &mut Context<'_>,
        now: Duration,
        try_send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Result<bool, PartitionError> {
        let mut name = self.slots[slot].name.take();
        crate::profiling::swap_subject(&mut name);
        let result = self.visit_named(slot, cx, now, try_send);
        crate::profiling::swap_subject(&mut name);
        self.slots[slot].name = name;
        result
    }

    fn visit_named(
        &mut self,
        slot: usize,
        cx: &mut Context<'_>,
        now: Duration,
        try_send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Result<bool, PartitionError> {
        self.turns = self.turns.wrapping_add(1);
        if matches!(&self.slots[slot].actor, PartitionActor::Replicated(normal) if normal.needs_checkpoint_recovery())
        {
            let mut taken = self.slots.swap_remove(slot);
            taken.actor = match taken.actor {
                PartitionActor::Replicated(normal) => {
                    PartitionActor::Recovering(Box::new(ScheduledRecovery::quarantine(normal)))
                }
                actor => actor,
            };
            taken.quarantine();
            // Its peers may still trust the role it had.
            self.request_withdrawal(taken.actor.group());
            self.slots.push(taken);
            let last = self.slots.len() - 1;
            self.slots.swap(slot, last);
        }
        let recovering = matches!(self.slots[slot].actor, PartitionActor::Recovering(_));
        let result =
            poll_actor(&mut self.slots[slot].actor, cx, now, &mut *try_send).and_then(|changed| {
                let served = self.poll_services(slot, cx, now, try_send)?;
                Ok(changed || served)
            });
        if recovering && matches!(self.slots[slot].actor, PartitionActor::Replicated(_)) {
            let actor = &mut self.slots[slot].actor;
            actor.share_turns(&self.checkpoint_turns);
            self.recovered.push_back(actor.group());
            self.install_beats(slot);
        }
        self.collect_withdrawal(slot);
        if result.is_err() {
            self.stopped = true;
            // No group of this shard acts again.
            self.withdraw_now();
        }
        result
    }

    /// Poll the partition's readers, group coordinator, log, and native
    /// intake.
    fn poll_services(
        &mut self,
        slot: usize,
        cx: &mut Context<'_>,
        now: Duration,
        try_send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
    ) -> Result<bool, PartitionError> {
        let held = &mut self.slots[slot];
        let group = held.actor.group();
        let mut changed = false;
        if let Some(readers) = &mut held.readers {
            changed |= readers
                .poll(&mut held.actor, cx, &mut *try_send)
                .map_err(|source| PartitionError::Actor { group, source })?;
        }
        if let Some(service) = &mut held.coordinator {
            let (coordinator, links) = (&mut service.coordinator, &service.links);
            changed |= coordinator
                .flush_replies(cx, |peer| links.get(peer), &mut *try_send)
                .and_then(|sent| Ok(coordinator.poll_progress(cx, now, &mut held.actor)? | sent))
                .map_err(|source| PartitionError::Native { group, source })?;
        }
        if let Some(log) = &mut held.log {
            changed |= log.poll(&mut held.actor, cx, now);
        }
        let Some(native) = &mut held.native else {
            return Ok(changed);
        };
        native
            .intake
            .poll_progress(
                cx,
                held.actor.authority_hint(),
                |peer| native.links.get(peer),
                &mut *try_send,
            )
            .map(|advanced| changed || advanced)
            .map_err(|source| PartitionError::Native { group, source })
    }

    /// Drain every partition concurrently, including after one partition errors.
    /// No first slow drain can prevent another actor's barriers from progressing.
    pub async fn shutdown(self) -> Result<(), PartitionError> {
        self.stop().await.map(drop)
    }

    /// Shut down like [`Self::shutdown`], and return the evidence of each
    /// replicated primary that stopped cleanly.
    pub async fn stop(self) -> Result<Vec<(GroupId, CleanStop)>, PartitionError> {
        // Drop protocol observers and unused proposal arenas before draining.
        // Already admitted work stays owned by the partition actors.
        let actors: Vec<_> = self.slots.into_iter().map(|slot| slot.actor).collect();
        let mut drains = FuturesUnordered::new();
        for actor in actors {
            drains.push(async move {
                let group = actor.group();
                actor
                    .stop()
                    .await
                    .map(|stop| stop.map(|stop| (group, stop)))
                    .map_err(|source| PartitionError::Actor { group, source })
            });
        }
        let (mut stops, mut failure) = (Vec::new(), None);
        while let Some(result) = drains.next().await {
            match result {
                Ok(stop) => stops.extend(stop),
                Err(error) => {
                    failure.get_or_insert(error);
                }
            }
        }
        failure.map_or(Ok(stops), Err)
    }

    fn observe(&mut self, now: Duration) -> Result<(), PartitionError> {
        if self.stopped {
            return Err(PartitionError::Stopped);
        }
        if now < self.now {
            return Err(PartitionError::TimeReversed);
        }
        self.now = now;
        Ok(())
    }
}

fn poll_actor(
    actor: &mut PartitionActor,
    cx: &mut Context<'_>,
    now: Duration,
    try_send: &mut impl FnMut(&mut Context<'_>, Message) -> Result<(), TrySendError>,
) -> Result<bool, PartitionError> {
    let group = actor.group();
    match actor {
        PartitionActor::Local(actor) => {
            actor.observe_time(now);
            match actor.poll_progress(cx) {
                Poll::Pending => Ok(false),
                Poll::Ready(Ok(())) => Err(PartitionError::Stopped),
                Poll::Ready(Err(source)) => Err(PartitionError::Actor { group, source }),
            }
        }
        PartitionActor::Replicated(actor) => {
            let error = |source| PartitionError::Replica { group, source };
            actor.advance(now).map_err(error)?;
            let changed = {
                let event = std::pin::pin!(actor.changed(now));
                match event.poll(cx) {
                    Poll::Ready(result) => {
                        result.map_err(error)?;
                        true
                    }
                    Poll::Pending => false,
                }
            };
            let sent = actor
                .flush(|message| try_send(cx, message))
                .map_err(error)?
                .advanced();
            Ok(changed || sent)
        }
        PartitionActor::Recovering(recovery) => {
            let changed = recovery
                .poll_progress(cx, now, &mut *try_send)
                .map_err(|source| PartitionError::Replica { group, source })?;
            if let Some(normal) = recovery.take_ready() {
                *actor = PartitionActor::Replicated(normal);
                return Ok(true);
            }
            Ok(changed)
        }
    }
}

/// Rejected schedule/input, or a terminal actor error requiring shard shutdown.
#[derive(Debug, thiserror::Error)]
pub enum PartitionError {
    /// Client adapter does not match the partition/broker/policy or already exists.
    #[error("invalid partition native client adapter")]
    NativeConfiguration,
    /// Bounded client adapter failed after intake. Outstanding writes may persist.
    #[error("partition {group}: {source}")]
    Native {
        /// Affected partition group.
        group: GroupId,
        /// Original adapter failure.
        #[source]
        source: NativeIntakeError,
    },
    /// Invalid actor count or per-poll work bound.
    #[error("invalid partition scheduling limits")]
    Limits,
    /// More than one actor claims a group.
    #[error("duplicate partition group")]
    Duplicate,
    /// Input targets a group not hosted on this shard.
    #[error("unknown partition group")]
    Unknown,
    /// Replication input was directed to explicit single-broker authority.
    #[error("local partition cannot receive replicated-group traffic")]
    Mode,
    /// A caller supplied an older clock observation.
    #[error("partition scheduler time moved backward")]
    TimeReversed,
    /// A previous actor failure ended scheduler progress.
    #[error("partition scheduler stopped")]
    Stopped,
    /// Actor or asynchronous shutdown failure.
    #[error("partition {group}: {source}")]
    Actor {
        /// Affected partition group.
        group: GroupId,
        /// Original authority or storage error.
        #[source]
        source: ActorError,
    },
    /// A replicated actor rejected scheduling or protocol progress.
    #[error("partition {group}: {source}")]
    Replica {
        /// Affected partition group.
        group: GroupId,
        /// Original scheduling error.
        #[source]
        source: ScheduleError,
    },
}
