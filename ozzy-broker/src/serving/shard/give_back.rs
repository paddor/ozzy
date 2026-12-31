//! Gives partitions back to the brokers that lead them by default.
//!
//! The others take them over while a broker is away, and a copy that recovers
//! ends the view of its partition. Without this the leaders would stay where
//! they got to, and after all three brokers restarted in turn the last would
//! lead none.

use super::{Duration, GroupId, HandoverError, LinkSessionId, NodeId, State, frontend::Links};
use std::collections::{BTreeMap, VecDeque};

/// How long every link must stand first, so that a broker that keeps
/// restarting leads nothing. Also how long until the next try for partitions
/// that did not move, because their broker still misses a part of them.
const STANDS_FOR: Duration = Duration::from_mins(1);

/// How often the shard looks whether a partition got there. Writes to it
/// wait meanwhile.
const LOOK: Duration = Duration::from_millis(10);

#[derive(Default)]
pub(super) struct GiveBack {
    /// Generation of the links that `sessions` reflects.
    links: Option<u64>,
    sessions: BTreeMap<NodeId, LinkSessionId>,
    /// When to look next. `None` once each partition is where it belongs, until
    /// a broker comes back.
    due: Option<Duration>,
    /// What this round has yet to look at. One partition moves at a time.
    waiting: VecDeque<(GroupId, NodeId)>,
    /// The first of `waiting` is on its way.
    moves: bool,
    /// Some did not move in this round.
    again: bool,
}

/// How a handover that was started goes.
enum Handover {
    Runs,
    /// This broker still leads.
    Failed,
    /// Another one does.
    Done,
}

impl GiveBack {
    /// Run before the partitions' turns, which carry the handovers out.
    pub(super) fn poll(&mut self, now: Duration, links: Option<&Links>, state: &mut State) {
        let Some(links) = links else {
            return;
        };
        if self.somebody_is_back(links, state) {
            self.due = Some(now.saturating_add(STANDS_FOR));
            (self.moves, self.again) = (false, false);
            self.waiting.clear();
        }
        if self.due.is_some_and(|due| due <= now) {
            self.turn(now, state);
        }
    }

    /// When the shard must turn again without a wakeup.
    pub(super) const fn next_deadline(&self) -> Option<Duration> {
        self.due
    }

    /// Whether a broker has a link that it did not have before.
    fn somebody_is_back(&mut self, links: &Links, state: &State) -> bool {
        let generation = links.generation();
        if self.links.replace(generation) == Some(generation) {
            return false;
        }
        let mut back = false;
        for &broker in state.config.remote.peers.keys() {
            if let Some(link) = links.get(broker) {
                let session = link.binding.session;
                back |= self.sessions.insert(broker, session) != Some(session);
            }
        }
        back
    }

    fn turn(&mut self, now: Duration, state: &mut State) {
        if self.waiting.is_empty() {
            let partitions = (0..state.partitions.len()).filter_map(|at| state.partitions.get(at));
            let others = partitions.filter(|it| it.first_leader != state.config.local);
            self.waiting = others.map(|it| (it.group, it.first_leader)).collect();
        }
        while let Some(&(group, broker)) = self.waiting.front() {
            if self.moves {
                match handover(state, group) {
                    Handover::Runs => {}
                    Handover::Failed => (self.moves, self.again) = (false, true),
                    Handover::Done => self.moves = false,
                }
            } else {
                match state.actors.hand_over(group, broker) {
                    // An operator moves it, or it goes now.
                    Ok(()) | Err(HandoverError::Busy) => self.moves = true,
                    // Another broker leads it, or its own is away and starts a
                    // new round when it is back.
                    Err(HandoverError::NotLeader | HandoverError::Disconnected) => {}
                    Err(_) => self.again = true,
                }
            }
            if self.moves {
                self.due = Some(now.saturating_add(LOOK));
                return;
            }
            self.waiting.pop_front();
        }
        let again = std::mem::take(&mut self.again);
        self.due = again.then(|| now.saturating_add(STANDS_FOR));
    }
}

/// How the handover of `group` goes.
fn handover(state: &mut State, group: GroupId) -> Handover {
    let local = state.config.local;
    // Nobody hands over to itself, but an unfinished handover is told first.
    match state.actors.hand_over(group, local) {
        Err(HandoverError::Busy) => Handover::Runs,
        Err(HandoverError::NotLeader) => {
            let Some(partition) = state.partitions.of(group) else {
                return Handover::Done; // Its topic was deleted meanwhile.
            };
            let route = state.actors.route_state(group, partition.incarnation);
            match route.and_then(|route| route.leader) {
                Some(leader) if leader != local => Handover::Done,
                _ => Handover::Runs,
            }
        }
        _ => Handover::Failed,
    }
}
