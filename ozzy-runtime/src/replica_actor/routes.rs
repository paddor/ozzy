//! Bounded, coalesced observations of the actors' current election state.

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, directory::RouteState};

use super::PartitionActors;
use crate::{
    dispatch::{Error as AdmissionError, SendFailure},
    frontend::{Pending, Port, PortError, RouteError, RouteResult},
};

type Observation = (u64, Option<NodeId>);

/// One route on its way to the dispatcher.
#[derive(Debug)]
struct Publication {
    group: GroupId,
    observation: Observation,
    pending: Pending<RouteResult>,
}

#[derive(Debug)]
struct Slot {
    latest: RouteState,
    delivered: Option<Observation>,
    /// The slot is in the queue of those to publish.
    queued: bool,
    /// A publication of it is on its way.
    sent: bool,
    /// The leader in the last [`LeaderMoves`], or the first one since.
    reported: Option<NodeId>,
}

impl Slot {
    const fn observation(&self) -> Observation {
        (self.latest.view, self.latest.leader)
    }

    /// The dispatcher holds another state than this one, and none is on its
    /// way.
    fn stale(&self) -> bool {
        !self.sent && self.delivered != Some(self.observation())
    }
}

/// How the leaders of a shard's watched partitions moved since the last
/// report. Moves that led back count for nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LeaderMoves {
    /// Partitions this broker leads and did not lead before.
    pub gained: usize,
    /// Partitions another broker leads and this one led before.
    pub lost: usize,
    /// Partitions this broker leads.
    pub leads: usize,
    /// Partitions watched.
    pub partitions: usize,
}

/// Poll beside the shard's actors with its one shared frontend port. At most one
/// publication per partition is awaiting dispatch; newer observations coalesce.
/// Full watch or port queues cannot hold up elections or journal progress. A
/// turn costs what changed, not what the shard holds.
pub struct RoutePublisher {
    /// The watched partitions.
    slots: BTreeMap<GroupId, Slot>,
    incarnations: BTreeSet<PartitionIncarnation>,
    /// Most partitions one poll publishes, and most answers it takes.
    turn: usize,
    /// Partitions with a state to publish, in the order they changed.
    queue: VecDeque<GroupId>,
    /// Publications on their way. The dispatcher answers in this order.
    sent: VecDeque<Publication>,
    capacity: Option<Pin<Box<dyn Future<Output = ()>>>>,
    /// A known leader changed since the last report.
    moved: bool,
}

impl std::fmt::Debug for RoutePublisher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoutePublisher")
            .field("slots", &self.slots)
            .field("turn", &self.turn)
            .field("waiting_capacity", &self.capacity.is_some())
            .finish_non_exhaustive()
    }
}

impl RoutePublisher {
    /// One checked incarnation per watched shard actor; the shard may hold
    /// further actors that no client watches. Initial member order
    /// and configuration epochs come from the actors, not caller leader guesses.
    pub fn new(
        actors: &PartitionActors,
        identities: &[(GroupId, PartitionIncarnation)],
        turn: usize,
    ) -> Result<Self, RoutePublicationError> {
        if identities.len() > actors.len() || turn == 0 || turn > 1024 {
            return Err(RoutePublicationError::Configuration);
        }
        let mut publisher = Self {
            slots: BTreeMap::new(),
            incarnations: BTreeSet::new(),
            turn,
            queue: VecDeque::with_capacity(identities.len()),
            sent: VecDeque::new(),
            capacity: None,
            moved: false,
        };
        for &(group, partition) in identities {
            let route = actors.route_state(group, partition);
            publisher.insert(actors, route.ok_or(RoutePublicationError::Configuration)?)?;
        }
        Ok(publisher)
    }

    /// Watch one more of the shard's actors, from the state of it that the
    /// dispatcher holds. The actor can be in an older view than that by now.
    /// A group or incarnation already watched is refused.
    pub fn insert(
        &mut self,
        actors: &PartitionActors,
        mut held: RouteState,
    ) -> Result<(), RoutePublicationError> {
        if !held.valid()
            || !actors.observe_route(&mut held)
            || self.slots.len() >= actors.len()
            || self.slots.contains_key(&held.group)
            || !self.incarnations.insert(held.partition)
        {
            return Err(RoutePublicationError::Configuration);
        }
        self.queue.push_back(held.group);
        let slot = Slot {
            reported: held.leader,
            latest: held,
            delivered: None,
            queued: true,
            sent: false,
        };
        self.slots.insert(slot.latest.group, slot);
        Ok(())
    }

    /// Stop watching `group` before its actor leaves the shard. A
    /// publication of it still on its way is not awaited.
    pub fn remove(&mut self, group: GroupId) -> bool {
        let Some(slot) = self.slots.remove(&group) else {
            return false;
        };
        self.incarnations.remove(&slot.latest.partition);
        self.queue.retain(|queued| *queued != group);
        self.sent.retain(|sent| sent.group != group);
        true
    }

    /// Look at `groups` of the shard's `actors`, those that may have changed:
    /// [`PartitionActors::visited`] after each of its polls. Groups nobody
    /// watches are left out.
    pub fn observe(
        &mut self,
        actors: &PartitionActors,
        groups: &[GroupId],
    ) -> Result<(), RoutePublicationError> {
        for group in groups {
            let Some(slot) = self.slots.get_mut(group) else {
                continue;
            };
            let leader = slot.latest.leader;
            if !actors.observe_route(&mut slot.latest) {
                return Err(RoutePublicationError::Configuration);
            }
            if slot.reported.is_none() {
                slot.reported = slot.latest.leader;
            } else if slot.latest.leader != leader {
                self.moved = true;
            }
            if slot.stale() && !slot.queued {
                slot.queued = true;
                self.queue.push_back(*group);
            }
        }
        Ok(())
    }

    /// Whether a leader changed since the last [`Self::take_leader_moves`].
    /// The first leader of a partition is no change.
    pub const fn leaders_moved(&self) -> bool {
        self.moved
    }

    /// How the leaders moved since the last call, as `local` sees it.
    pub fn take_leader_moves(&mut self, local: NodeId) -> LeaderMoves {
        self.moved = false;
        let mut moves = LeaderMoves {
            partitions: self.slots.len(),
            ..LeaderMoves::default()
        };
        for slot in self.slots.values_mut() {
            let Some(leader) = slot.latest.leader else {
                continue;
            };
            let before = slot.reported.replace(leader);
            let (leads, led) = (leader == local, before == Some(local));
            moves.leads += usize::from(leads);
            moves.gained += usize::from(leads && !led);
            moves.lost += usize::from(led && !leads);
        }
        moves
    }

    /// Poll after actor progress in the same scheduler turn, after the caller
    /// progressed `port` in that turn. Pending port completions and capacity
    /// waits register wakeups without a retry timer.
    /// Canceling this poll preserves every queued observation.
    pub fn poll_progress(
        &mut self,
        cx: &mut Context<'_>,
        port: &mut Port,
    ) -> Poll<Result<(), RoutePublicationError>> {
        if let Some(wait) = &mut self.capacity
            && wait.as_mut().poll(cx).is_ready()
        {
            self.capacity = None;
        }
        self.publish(cx, port)?;
        let more = self.take_answers(cx)?;
        if more || self.capacity.is_none() && !self.queue.is_empty() {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
    }

    /// Send what is queued, as far as the port has room.
    fn publish(
        &mut self,
        cx: &mut Context<'_>,
        port: &mut Port,
    ) -> Result<(), RoutePublicationError> {
        for _ in 0..self.turn {
            if self.capacity.is_some() {
                break;
            }
            let Some(group) = self.queue.pop_front() else {
                break;
            };
            let Some(slot) = self.slots.get_mut(&group) else {
                continue;
            };
            slot.queued = false;
            // It may have changed back since.
            if !slot.stale() {
                continue;
            }
            let generation = port.generation();
            match port.try_route(slot.latest.clone()) {
                Ok(pending) => {
                    slot.sent = true;
                    self.sent.push_back(Publication {
                        group,
                        observation: slot.observation(),
                        pending,
                    });
                }
                Err((PortError::Admission(SendFailure::Admission(AdmissionError::Full)), _)) => {
                    slot.queued = true;
                    self.queue.push_front(group);
                    let mut wait = Box::pin(port.changed_after(generation));
                    if wait.as_mut().poll(cx).is_pending() {
                        self.capacity = Some(wait);
                    }
                }
                Err((error, _)) => return Err(error.into()),
            }
        }
        Ok(())
    }

    /// Take the dispatcher's answers, the oldest first. The first one that is
    /// not there yet wakes the shard. Whether more may be there.
    fn take_answers(&mut self, cx: &mut Context<'_>) -> Result<bool, RoutePublicationError> {
        for _ in 0..self.turn {
            let Some(oldest) = self.sent.front_mut() else {
                return Ok(false);
            };
            let Poll::Ready(result) = Pin::new(&mut oldest.pending).poll(cx) else {
                return Ok(false);
            };
            result??;
            let (group, observation) = (oldest.group, oldest.observation);
            self.sent.pop_front();
            if let Some(slot) = self.slots.get_mut(&group) {
                slot.sent = false;
                slot.delivered = Some(observation);
                if slot.stale() && !slot.queued {
                    slot.queued = true;
                    self.queue.push_back(group);
                }
            }
        }
        Ok(!self.sent.is_empty())
    }
}

/// Publication failed independently of partition confirmation or elections.
#[derive(Debug, thiserror::Error)]
pub enum RoutePublicationError {
    /// Missing, repeated, or changed partition/configuration identity.
    #[error("invalid actor routing publication configuration")]
    Configuration,
    /// Shared shard control lane ended or refused the command.
    #[error(transparent)]
    Port(#[from] PortError),
    /// Dispatcher rejected the shard placement, watch identity, or view.
    #[error(transparent)]
    Route(#[from] RouteError),
}
