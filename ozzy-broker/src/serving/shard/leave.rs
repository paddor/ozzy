//! Hands the shard's partitions to the other brokers before this one stops.

use super::{Context, Duration, GroupId, HandoverError, NodeId, PartitionStatus, State};
use std::{collections::BTreeMap, future::Future, pin::Pin};

/// How often the shard looks how far its partitions are.
const LOOK: Duration = Duration::from_millis(10);

/// Partitions handed over at once at first, and one more for each that got
/// there. Writes to each wait until it did, which takes long on a busy disk.
const AT_ONCE: usize = 4;

/// Where a partition is.
enum Place {
    /// Another broker leads it, or none did before.
    Away,
    /// This broker leads it and has not tried to hand it over.
    Here,
    /// It is on its way.
    Moves,
    /// The other copies have to catch up first.
    Late,
    /// This broker leads it and no other can now.
    Stuck,
}

pub(super) struct Leave {
    /// Until the broker asks.
    asked: Option<Pin<Box<dyn Future<Output = ()>>>>,
    /// When to look next. `None` before the broker asks and after the answer.
    due: Option<Duration>,
    /// How often each partition was handed over that no other broker serves yet.
    tries: BTreeMap<GroupId, usize>,
    at_once: usize,
}

impl Leave {
    pub(super) fn new(state: &State) -> Self {
        Self {
            asked: Some(Box::pin(state.config.leaving.asked())),
            due: None,
            tries: BTreeMap::new(),
            at_once: AT_ONCE,
        }
    }

    /// Run before the partitions' turns, which carry the handovers out.
    pub(super) fn poll(&mut self, cx: &mut Context<'_>, now: Duration, state: &mut State) {
        if let Some(asked) = &mut self.asked {
            if asked.as_mut().poll(cx).is_pending() {
                return;
            }
            self.asked = None;
            self.due = Some(now);
        }
        if self.due.is_none_or(|due| now < due) {
            return;
        }
        let (mut moves, mut late, mut stuck) = (0, 0, 0);
        let mut here = Vec::new();
        for index in 0..state.partitions.len() {
            match self.look(state, index) {
                Place::Away => {}
                Place::Here => here.push(index),
                Place::Moves => moves += 1,
                Place::Late => late += 1,
                Place::Stuck => stuck += 1,
            }
        }
        let mut here = here.into_iter();
        while moves < self.at_once
            && let Some(index) = here.next()
        {
            match self.hand_over(state, index) {
                Place::Away | Place::Here => {}
                Place::Moves => moves += 1,
                Place::Late => late += 1,
                Place::Stuck => stuck += 1,
            }
        }
        let waits = moves + late > 0;
        self.due = waits.then(|| now.saturating_add(LOOK));
        if !waits {
            state.config.leaving.answer(state.shard, stuck);
        }
    }

    /// When the shard must turn again without a wakeup.
    pub(super) const fn next_deadline(&self) -> Option<Duration> {
        self.due
    }

    fn look(&mut self, state: &mut State, index: usize) -> Place {
        let Some(partition) = state.partitions.get(index) else {
            return Place::Away;
        };
        let group = partition.group;
        let Some(PartitionStatus::Replicated(status)) = state.actors.status(group) else {
            return Place::Away;
        };
        let route = state.actors.route_state(group, partition.incarnation);
        let leader = route.and_then(|route| route.leader);
        if status.application_ready && leader == Some(state.config.local) {
            return if self.tries.contains_key(&group) {
                self.hand_over(state, index)
            } else {
                Place::Here
            };
        }
        if status.application_ready && leader.is_some() {
            self.at_once += usize::from(self.tries.remove(&group).is_some());
        }
        if self.tries.contains_key(&group) {
            Place::Moves
        } else {
            Place::Away
        }
    }

    /// Hand partition `index` to a broker that can take it. Partitions beside each other
    /// go to different ones, and so does one that did not get there. Each try
    /// holds writes for up to a second, so there is one for each broker.
    fn hand_over(&mut self, state: &mut State, index: usize) -> Place {
        let Some(group) = state.partitions.get(index).map(|it| it.group) else {
            return Place::Away;
        };
        let others: Vec<NodeId> = state.config.remote.control.keys().copied().collect();
        let tried = self.tries.get(&group).copied().unwrap_or(0);
        if tried == others.len() {
            // Nobody hands over to itself, but an unfinished try is told first.
            let last = state.actors.hand_over(group, state.config.local);
            return if last == Err(HandoverError::Busy) {
                Place::Moves
            } else {
                Place::Stuck
            };
        }
        let first = index + state.shard as usize + tried;
        let mut place = Place::Stuck;
        for turn in 0..others.len() {
            let other = others[(first + turn) % others.len()];
            match state.actors.hand_over(group, other) {
                Ok(()) => {
                    self.tries.insert(group, tried + 1);
                    return Place::Moves;
                }
                Err(HandoverError::Busy) => return Place::Moves,
                Err(HandoverError::Behind(_)) => place = Place::Late,
                Err(_) => {}
            }
        }
        place
    }
}
