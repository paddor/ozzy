//! Bounded, session-fenced routing interests on one broker dispatcher.
//! Updates are hints. Partition actors alone establish leader authority.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};

pub use ozzy_proto::directory::RouteState;
use ozzy_proto::directory::{Snapshot, SnapshotRequest};
use ozzy_proto::{GroupId, LinkSessionId, NodeId, PartitionIncarnation, RequestId};

/// Fixed metadata bounds. No limit grows with the number of clients at run time.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WatchLimits {
    /// Partition identities this broker may hold at once.
    pub partitions: usize,
    /// Independently bound client sessions.
    pub peers: usize,
    /// Live interest registrations across all sessions.
    pub registrations: usize,
    /// Partition interests in one registration and its initial snapshot.
    pub interests_per_registration: usize,
    /// Coalesced updates held for one registration before resync is required.
    pub pending_per_registration: usize,
}

/// Validated interests and their initial routes, not yet installed.
struct Reservation {
    interests: BTreeSet<GroupId>,
    snapshot: Snapshot,
}

/// One client watch and what it still has to hear.
#[derive(Debug)]
struct Registration {
    interests: BTreeSet<GroupId>,
    /// The newest route of each group that changed since.
    pending: BTreeMap<GroupId, RouteState>,
    /// Hints were dropped, so the client has to take a new snapshot. `pending`
    /// stays empty until then.
    resync: bool,
}

impl Registration {
    /// Queue `route` in place of an older hint, or ask for a resync if `most`
    /// others wait. Returns `false` if one is asked for already.
    fn queue(&mut self, route: &RouteState, most: usize) -> bool {
        if self.resync {
            return false;
        }
        if !self.pending.contains_key(&route.group) && self.pending.len() == most {
            self.pending.clear();
            self.resync = true;
        } else {
            self.pending.insert(route.group, route.clone());
        }
        true
    }
}

/// One dispatcher-owned table. Registering an interest and capturing its
/// snapshot are one synchronous mutation, so a later update cannot slip past
/// both. Sending a snapshot remains a separate bounded transport operation.
#[derive(Debug)]
pub struct WatchRegistry {
    limits: WatchLimits,
    routes: BTreeMap<GroupId, RouteState>,
    /// The partition identity of each route, which no other group may reuse.
    incarnations: BTreeSet<PartitionIncarnation>,
    sessions: BTreeMap<NodeId, LinkSessionId>,
    /// By client and the watch ID it chose.
    registrations: BTreeMap<(NodeId, RequestId), Registration>,
    /// The registrations with a hint or a resync marker to send.
    ready: BTreeSet<(NodeId, RequestId)>,
    /// The one of `ready` whose notice was built last. The next comes after it.
    ready_turn: Option<(NodeId, RequestId)>,
}

/// Bounded delivery from one interest registration.
#[derive(Debug, Eq, PartialEq)]
pub enum WatchUpdates {
    /// Current coalesced hints, at most the requested count.
    Updates(Vec<RouteState>),
    /// The client must ask this broker for another snapshot. No stale queued
    /// update is delivered after this marker.
    Resync,
}

/// One current, bounded notice. It stays pending until outgoing queue admission
/// succeeds. `None` asks the client to resnapshot after watcher overflow.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WatchNotice {
    /// Independently established client identity.
    pub peer: NodeId,
    /// Exact current connection session.
    pub session: LinkSessionId,
    /// Registration receiving this hint.
    pub watch: RequestId,
    /// Latest route, or a resync marker.
    pub update: Option<RouteState>,
}

/// Invalid configuration, session, identity, or bounded watch operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum WatchError {
    /// Zero identity, duplicate initial group, or invalid fixed limits.
    #[error("invalid routing watch configuration")]
    Invalid,
    /// Missing group or registration.
    #[error("unknown routing watch target")]
    Unknown,
    /// The supplied connection session is no longer current.
    #[error("stale routing watch session")]
    Session,
    /// Group incarnation/configuration changed, equal views conflict, or a
    /// new partition reuses a held identity.
    #[error("routing identity or view conflict")]
    Conflict,
    /// Older view cannot replace a newer observation.
    #[error("older routing view")]
    Stale,
    /// Peer, registration, interest, or partition bound reached.
    #[error("routing watch capacity exhausted")]
    Full,
}

impl WatchRegistry {
    pub(super) fn route(&self, group: GroupId) -> Option<&RouteState> {
        self.routes.get(&group)
    }

    /// Fixed table and per-registration bounds for frontend setup checks.
    pub fn limits(&self) -> WatchLimits {
        self.limits
    }

    /// Install the partition identities held at start and finite watch
    /// bounds.
    pub fn new(
        limits: WatchLimits,
        routes: impl IntoIterator<Item = RouteState>,
    ) -> Result<Self, WatchError> {
        if limits.partitions == 0
            || limits.peers == 0
            || limits.registrations == 0
            || limits.interests_per_registration == 0
            || limits.pending_per_registration == 0
        {
            return Err(WatchError::Invalid);
        }
        let mut registry = Self {
            limits,
            routes: BTreeMap::new(),
            incarnations: BTreeSet::new(),
            sessions: BTreeMap::new(),
            registrations: BTreeMap::new(),
            ready: BTreeSet::new(),
            ready_turn: None,
        };
        for state in routes {
            registry.insert(state).map_err(|_| WatchError::Invalid)?;
        }
        Ok(registry)
    }

    /// Hold one more partition identity with its current observation.
    /// Clients can register interest in it from now on.
    pub fn insert(&mut self, state: RouteState) -> Result<(), WatchError> {
        if !state.valid() {
            return Err(WatchError::Invalid);
        }
        if self.routes.contains_key(&state.group) || self.incarnations.contains(&state.partition) {
            return Err(WatchError::Conflict);
        }
        if self.routes.len() == self.limits.partitions {
            return Err(WatchError::Full);
        }
        self.incarnations.insert(state.partition);
        self.routes.insert(state.group, state);
        Ok(())
    }

    /// Forget one partition identity. Each registration interested in it
    /// drops its queued hints and gets a resync marker: its next snapshot
    /// request finds the partition unknown.
    pub fn remove(&mut self, group: GroupId) -> bool {
        let Some(state) = self.routes.remove(&group) else {
            return false;
        };
        self.incarnations.remove(&state.partition);
        for (&key, registration) in &mut self.registrations {
            if registration.interests.contains(&group) {
                registration.pending.clear();
                registration.resync = true;
                self.ready.insert(key);
            }
        }
        true
    }

    /// Queue the current observation of each partition that is `affected` for
    /// its watchers once more: something beside it changed.
    pub(super) fn repeat(&mut self, affected: impl Fn(GroupId) -> bool) {
        let most = self.limits.pending_per_registration;
        for (&key, registration) in &mut self.registrations {
            let groups = registration.interests.iter().copied();
            for group in groups.filter(|&group| affected(group)).collect::<Vec<_>>() {
                if let Some(route) = self.routes.get(&group)
                    && registration.queue(route, most)
                {
                    self.ready.insert(key);
                }
            }
        }
    }

    /// Bind an independently established connection. Replacement forgets every
    /// old registration and pending notice for this peer before a new snapshot.
    pub fn bind(&mut self, peer: NodeId, session: LinkSessionId) -> Result<bool, WatchError> {
        if peer.as_bytes() == &[0; 16] || session.as_bytes() == &[0; 16] {
            return Err(WatchError::Invalid);
        }
        if self.sessions.get(&peer) == Some(&session) {
            return Ok(false);
        }
        if !self.sessions.contains_key(&peer) && self.sessions.len() == self.limits.peers {
            return Err(WatchError::Full);
        }
        self.registrations.retain(|(id, _), _| *id != peer);
        self.ready.retain(|(id, _)| *id != peer);
        self.sessions.insert(peer, session);
        Ok(true)
    }

    /// End one connection. Delayed old-session commands can no longer register
    /// or drain observations; another peer's watches are unaffected.
    pub fn disconnect(&mut self, peer: NodeId, session: LinkSessionId) -> bool {
        if self.sessions.get(&peer) != Some(&session) {
            return false;
        }
        self.sessions.remove(&peer);
        self.registrations.retain(|(id, _), _| *id != peer);
        self.ready.retain(|(id, _)| *id != peer);
        true
    }

    /// Capture current state and register interest in one dispatcher turn.
    /// Retrying the same ID with the same interests returns a fresh snapshot and
    /// clears older pending hints. A different interest set needs a new ID.
    pub fn register(
        &mut self,
        peer: NodeId,
        session: LinkSessionId,
        id: RequestId,
        groups: &[GroupId],
    ) -> Result<Vec<RouteState>, WatchError> {
        let reservation = self.reserve(peer, session, id, groups)?;
        self.install(peer, reservation, usize::MAX)
    }

    /// Reserve a registration only if its complete initial snapshot fits the
    /// client's negotiated metadata limit. Rejection changes no watch state.
    pub fn register_bounded(
        &mut self,
        peer: NodeId,
        session: LinkSessionId,
        request: &SnapshotRequest,
        metadata_bytes: usize,
    ) -> Result<Vec<RouteState>, WatchError> {
        let reservation = self.reserve(peer, session, request.watch, &request.groups)?;
        self.install(peer, reservation, metadata_bytes)
    }

    /// Validate one registration and capture its routes. Changes no state.
    fn reserve(
        &self,
        peer: NodeId,
        session: LinkSessionId,
        id: RequestId,
        groups: &[GroupId],
    ) -> Result<Reservation, WatchError> {
        self.check_session(peer, session)?;
        if id.as_bytes() == &[0; 16]
            || groups.is_empty()
            || groups.len() > self.limits.interests_per_registration
        {
            return Err(WatchError::Invalid);
        }
        let interests: BTreeSet<_> = groups.iter().copied().collect();
        if interests.len() != groups.len() {
            return Err(WatchError::Invalid);
        }
        if interests
            .iter()
            .any(|group| !self.routes.contains_key(group))
        {
            return Err(WatchError::Unknown);
        }
        if let Some(existing) = self.registrations.get(&(peer, id)) {
            if existing.interests != interests {
                return Err(WatchError::Conflict);
            }
        } else if self.registrations.len() == self.limits.registrations {
            return Err(WatchError::Full);
        }
        let routes = interests
            .iter()
            .map(|group| self.routes[group].clone())
            .collect();
        Ok(Reservation {
            interests,
            snapshot: Snapshot {
                watch: id,
                partitions: 0,
                routes,
            },
        })
    }

    fn install(
        &mut self,
        peer: NodeId,
        reservation: Reservation,
        metadata_bytes: usize,
    ) -> Result<Vec<RouteState>, WatchError> {
        let Reservation {
            interests,
            snapshot,
        } = reservation;
        if snapshot.metadata_bytes().map_err(|_| WatchError::Invalid)? > metadata_bytes {
            return Err(WatchError::Invalid);
        }
        let key = (peer, snapshot.watch);
        self.registrations.insert(
            key,
            Registration {
                interests,
                pending: BTreeMap::new(),
                resync: false,
            },
        );
        self.ready.remove(&key);
        Ok(snapshot.routes)
    }

    /// Record a leader observation. A known leader changes only in a higher
    /// view; an unknown leader may become known within the same view.
    /// Identity and member order must match trusted deployment state.
    /// This never grants partition authority or writer confirmation.
    pub fn publish(&mut self, update: &RouteState) -> Result<bool, WatchError> {
        if !update.valid() {
            return Err(WatchError::Invalid);
        }
        let previous = self.routes.get(&update.group).ok_or(WatchError::Unknown)?;
        if !previous.same_identity(update) {
            return Err(WatchError::Conflict);
        }
        if update.view < previous.view {
            return Err(WatchError::Stale);
        }
        if update.view == previous.view {
            if update.leader == previous.leader || update.leader.is_none() {
                return Ok(false);
            }
            if previous.leader.is_some() {
                return Err(WatchError::Conflict);
            }
        }
        self.routes.insert(update.group, update.clone());
        let most = self.limits.pending_per_registration;
        for (&key, registration) in &mut self.registrations {
            if registration.interests.contains(&update.group) && registration.queue(update, most) {
                self.ready.insert(key);
            }
        }
        Ok(true)
    }

    /// Inspect one ready registration in fair key order. This does not consume
    /// the hint, so a full outgoing queue cannot lose it. At most one notice is
    /// created per call even when a client watches many partitions.
    pub fn next_notice(&mut self) -> Option<WatchNotice> {
        let key = self
            .ready_turn
            .and_then(|last| {
                self.ready
                    .range((Excluded(last), Unbounded))
                    .next()
                    .copied()
            })
            .or_else(|| self.ready.first().copied())?;
        self.ready_turn = Some(key);
        let registration = &self.registrations[&key];
        Some(WatchNotice {
            peer: key.0,
            session: self.sessions[&key.0],
            watch: key.1,
            update: if registration.resync {
                None
            } else {
                Some(registration.pending.first_key_value()?.1.clone())
            },
        })
    }

    /// Complete a notice only after it enters the bounded peer reply queue.
    /// A resync marker ends the registration; a retry starts a new snapshot.
    pub fn queued(&mut self, notice: &WatchNotice) -> Result<(), WatchError> {
        self.check_session(notice.peer, notice.session)?;
        let key = (notice.peer, notice.watch);
        let registration = self
            .registrations
            .get_mut(&key)
            .ok_or(WatchError::Unknown)?;
        match &notice.update {
            Some(update) if !registration.resync => {
                if registration.pending.get(&update.group) != Some(update) {
                    return Err(WatchError::Stale);
                }
                registration.pending.remove(&update.group);
                if registration.pending.is_empty() {
                    self.ready.remove(&key);
                }
            }
            None if registration.resync => {
                self.registrations.remove(&key);
                self.ready.remove(&key);
            }
            _ => return Err(WatchError::Stale),
        }
        Ok(())
    }

    /// Drain at most `maximum` current hints. Overflow keeps returning Resync
    /// until registration is renewed, so notification loss cannot appear caught up.
    pub fn take(
        &mut self,
        peer: NodeId,
        session: LinkSessionId,
        id: RequestId,
        maximum: usize,
    ) -> Result<WatchUpdates, WatchError> {
        self.check_session(peer, session)?;
        if maximum == 0 {
            return Err(WatchError::Invalid);
        }
        let registration = self
            .registrations
            .get_mut(&(peer, id))
            .ok_or(WatchError::Unknown)?;
        if registration.resync {
            return Ok(WatchUpdates::Resync);
        }
        let mut updates = Vec::with_capacity(maximum.min(registration.pending.len()));
        while updates.len() < maximum
            && let Some((_, update)) = registration.pending.pop_first()
        {
            updates.push(update);
        }
        if registration.pending.is_empty() {
            self.ready.remove(&(peer, id));
        }
        Ok(WatchUpdates::Updates(updates))
    }

    fn check_session(&self, peer: NodeId, session: LinkSessionId) -> Result<(), WatchError> {
        if self.sessions.get(&peer) != Some(&session) {
            return Err(WatchError::Session);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
