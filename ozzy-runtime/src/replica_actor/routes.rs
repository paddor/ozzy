//! Bounded, coalesced observations of the actors' current election state.

use std::{
    collections::BTreeSet,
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

#[derive(Debug)]
struct Publication {
    observation: Observation,
    pending: Pending<RouteResult>,
}

#[derive(Debug)]
struct Slot {
    latest: RouteState,
    delivered: Option<Observation>,
    pending: Option<Publication>,
    /// The leader in the last [`LeaderMoves`], or the first one since.
    reported: Option<NodeId>,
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

impl Slot {
    fn observe_pending(&mut self, cx: &mut Context<'_>) -> Result<bool, RoutePublicationError> {
        let Some(publication) = &mut self.pending else {
            return Ok(false);
        };
        let Poll::Ready(result) = Pin::new(&mut publication.pending).poll(cx) else {
            return Ok(false);
        };
        result??;
        self.delivered = Some(publication.observation);
        self.pending = None;
        Ok(true)
    }
}

/// Poll beside the shard's actors with its one shared frontend port. At most one
/// publication per partition is awaiting dispatch; newer observations coalesce.
/// Full watch or port queues cannot hold up elections or journal progress.
pub struct RoutePublisher {
    slots: Vec<Slot>,
    /// Watched groups and incarnations, each once.
    groups: BTreeSet<GroupId>,
    incarnations: BTreeSet<PartitionIncarnation>,
    turn: usize,
    /// The slot the scan visits next.
    next: usize,
    /// Slots the current pass has yet to visit: those from `next` on.
    remaining: usize,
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
            slots: Vec::with_capacity(identities.len()),
            groups: BTreeSet::new(),
            incarnations: BTreeSet::new(),
            turn,
            next: 0,
            remaining: 0,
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
            || self.groups.contains(&held.group)
            || !self.incarnations.insert(held.partition)
        {
            return Err(RoutePublicationError::Configuration);
        }
        self.groups.insert(held.group);
        self.slots.push(Slot {
            reported: held.leader,
            latest: held,
            delivered: None,
            pending: None,
        });
        // A pass in progress ends at the last slot, so it visits this one.
        if self.remaining > 0 {
            self.remaining += 1;
        }
        Ok(())
    }

    /// Stop watching `group` before its actor leaves the shard. A
    /// publication of it still on its way is not awaited.
    pub fn remove(&mut self, group: GroupId) -> bool {
        if !self.groups.remove(&group) {
            return false;
        }
        let Some(index) = self
            .slots
            .iter()
            .position(|slot| slot.latest.group == group)
        else {
            return false;
        };
        let slot = self.slots.remove(index);
        self.incarnations.remove(&slot.latest.partition);
        if self.remaining == 0 {
            return true;
        }
        if index < self.next {
            self.next -= 1;
        } else {
            self.remaining -= 1;
        }
        if self.remaining == 0 {
            self.next = 0;
        }
        true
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
        for slot in &mut self.slots {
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
    /// Canceling this poll preserves every queued observation and scan position.
    pub fn poll_progress(
        &mut self,
        cx: &mut Context<'_>,
        actors: &PartitionActors,
        port: &mut Port,
    ) -> Poll<Result<(), RoutePublicationError>> {
        if let Some(wait) = &mut self.capacity
            && wait.as_mut().poll(cx).is_ready()
        {
            self.capacity = None;
        }
        if self.remaining == 0 {
            self.remaining = self.slots.len();
        }
        let mut progressed = false;
        let slots = self.slots.len();
        for _ in 0..self.turn.min(self.remaining) {
            let slot = &mut self.slots[self.next];
            self.next = (self.next + 1) % slots;
            self.remaining -= 1;
            let leader = slot.latest.leader;
            if !actors.observe_route(&mut slot.latest) {
                return Poll::Ready(Err(RoutePublicationError::Configuration));
            }
            if slot.reported.is_none() {
                slot.reported = slot.latest.leader;
            } else if slot.latest.leader != leader {
                self.moved = true;
            }
            progressed |= slot.observe_pending(cx)?;
            let observation = (slot.latest.view, slot.latest.leader);
            if slot.pending.is_some()
                || slot.delivered == Some(observation)
                || self.capacity.is_some()
            {
                continue;
            }
            let generation = port.generation();
            match port.try_route(slot.latest.clone()) {
                Ok(pending) => {
                    slot.pending = Some(Publication {
                        observation,
                        pending,
                    });
                    // Poll now so an immediate dispatcher completion cannot be
                    // stranded behind a previously visited scheduler position.
                    slot.observe_pending(cx)?;
                    progressed = true;
                }
                Err((PortError::Admission(SendFailure::Admission(AdmissionError::Full)), _)) => {
                    let mut wait = Box::pin(port.changed_after(generation));
                    if wait.as_mut().poll(cx).is_ready() {
                        progressed = true;
                    } else {
                        self.capacity = Some(wait);
                    }
                }
                Err((error, _)) => return Poll::Ready(Err(error.into())),
            }
        }
        if progressed || self.remaining > 0 {
            cx.waker().wake_by_ref();
        }
        Poll::Pending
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
