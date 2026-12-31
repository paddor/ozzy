use super::{BrokerLinkError, BrokerLinks};
use crate::{
    signal::StateSignal,
    topic_metadata::{RouteObservations, TopicMetadata},
};
use ozzy_proto::{
    GroupId, LinkSessionId, NodeId, TopicId,
    directory::{BrokerEndpoint, RouteState},
    nack::{self, RetryClass},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::Ordering},
};

mod growth;
use growth::Grown;
pub(super) use growth::{Behind, follow};
mod interest;
use interest::Interest;
mod waiting;
pub(in crate::replicated) use waiting::LeaderRoute;
mod watch;
pub(super) use watch::Watcher;

/// A topic with the partitions it had when it was looked up. One that got more
/// has a newer state, which shares the partitions and the signal.
#[derive(Debug)]
pub(super) struct State {
    topic: Arc<TopicMetadata>,
    /// By partition number.
    partitions: Box<[Arc<Partition>]>,
    /// The view of any partition changed, or the topic got more of them.
    changed: Arc<StateSignal>,
    grown: Grown,
}

#[derive(Debug, Default)]
struct Partition {
    /// The view callers route by.
    view: arc_swap::ArcSwap<RouteView>,
    /// The interest callers raise.
    interest: Interest,
    /// `view` changed. Every partition's writer waits on its own, so a leader
    /// change of a thousand partitions wakes each writer for one of them.
    changed: StateSignal,
}

/// One partition's routing view, as the watchers last published it: route
/// observations and permanent snapshot rejections by broker, each bound to
/// the broker session that produced it.
#[derive(Debug, Default)]
struct RouteView {
    routes: RouteObservations,
    rejections: BTreeMap<NodeId, Rejection>,
}

#[derive(Clone, Copy, Debug)]
struct Rejection {
    session: LinkSessionId,
    code: u16,
    retry: RetryClass,
}

impl RouteView {
    /// The first broker's rejection once every broker rejected the snapshot
    /// on its `current` session.
    fn rejected(
        &self,
        brokers: &[BrokerEndpoint],
        current: impl Fn(NodeId, LinkSessionId) -> bool,
    ) -> Option<Rejection> {
        let first = *self.rejections.get(&brokers.first()?.node)?;
        brokers
            .iter()
            .all(|broker| {
                self.rejections
                    .get(&broker.node)
                    .is_some_and(|rejection| current(broker.node, rejection.session))
            })
            .then_some(first)
    }
}

impl State {
    /// The group's interest revision, 0 without interest.
    fn revision(&self, group: GroupId) -> u64 {
        self.partition(group)
            .map_or(0, |partition| partition.interest.revision())
    }

    fn partition(&self, group: GroupId) -> Option<&Partition> {
        let number = self.topic.partition_by_group(group)?.number;
        self.partitions.get(number as usize).map(|one| &**one)
    }

    /// Whether `other` is a state of the same registration of the topic.
    fn same_topic(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.changed, &other.changed)
    }

    /// Replace what `broker` reported of the group with `route`.
    fn publish_route(
        &self,
        group: GroupId,
        broker: NodeId,
        session: LinkSessionId,
        route: Option<&RouteState>,
    ) {
        self.publish(group, |view| {
            Some(RouteView {
                routes: view.routes.replacing(broker, session, route),
                rejections: view.rejections.clone(),
            })
        });
    }

    /// Record `broker`'s permanent rejection of the group's snapshot.
    fn reject(&self, group: GroupId, broker: NodeId, rejection: Rejection) {
        self.publish(group, |view| {
            let mut rejections = view.rejections.clone();
            rejections.insert(broker, rejection);
            Some(RouteView {
                routes: view.routes.clone(),
                rejections,
            })
        });
    }

    /// Forget `broker`'s rejection once it answered a snapshot.
    fn clear_rejection(&self, group: GroupId, broker: NodeId) {
        self.publish(group, |view| {
            let mut rejections = view.rejections.clone();
            rejections.remove(&broker)?;
            Some(RouteView {
                routes: view.routes.clone(),
                rejections,
            })
        });
    }

    /// Replace the group's view with `next` and wake who waits for it, unless
    /// it returns `None`. Only watchers on the SDK driver thread publish, so a
    /// changed copy loses no concurrent update.
    fn publish(&self, group: GroupId, next: impl FnOnce(&RouteView) -> Option<RouteView>) {
        if let Some(partition) = self.partition(group)
            && let Some(view) = next(&partition.view.load())
        {
            partition.view.store(Arc::new(view));
            partition.changed.notify_changed();
            self.changed.notify_changed();
        }
    }
}

#[derive(Debug)]
pub(super) struct Registry {
    topics: BTreeMap<TopicId, Arc<State>>,
    groups: BTreeMap<GroupId, Arc<State>>,
    maximum: usize,
    bytes: usize,
    used: usize,
    partitions: usize,
}

impl Registry {
    pub(super) fn new(maximum: usize, bytes: usize) -> Self {
        Self {
            topics: BTreeMap::new(),
            groups: BTreeMap::new(),
            maximum,
            bytes,
            used: 0,
            partitions: 0,
        }
    }

    /// The state of `topic`, made if there is none with as many partitions yet.
    /// The one before learns of it, or why it cannot be had.
    pub(super) fn topic(&mut self, topic: TopicMetadata) -> Result<Arc<State>, BrokerLinkError> {
        let known = self.topics.get(&topic.id()).cloned();
        if let Some(state) = &known {
            // Whoever looked it up asked a broker that does not have the
            // others yet.
            if topic == *state.topic || state.topic.extends(&topic) {
                return Ok(state.clone());
            }
            if !topic.extends(&state.topic) {
                return Err(BrokerLinkError::Response);
            }
        }
        let made = self.install(topic, known.as_deref());
        if let Some(known) = known {
            let made = made.as_ref();
            known.outgrown_by(made.cloned().map_err(BrokerLinkError::duplicate));
        }
        made
    }

    /// Have a state for `topic` in place of `known`, if there is room.
    fn install(
        &mut self,
        topic: TopicMetadata,
        known: Option<&State>,
    ) -> Result<Arc<State>, BrokerLinkError> {
        let held = known.map_or(0, |state| state.partitions.len());
        // Includes topic strings/endpoints, immutable partition tables, three
        // per-partition registrations and coalesced routes, and tree overhead.
        let charge = TopicRoutes::reservation_bytes(topic.partition_count())
            .ok_or(BrokerLinkError::Configuration)?;
        let charged = TopicRoutes::reservation_bytes(held).unwrap_or(0);
        let full = || BrokerLinkError::Partitions {
            partitions: topic.partition_count(),
            maximum: self.maximum.min(TopicRoutes::partitions_in(self.bytes)),
        };
        let partitions = (self.partitions - held)
            .checked_add(topic.partition_count())
            .filter(|n| *n <= self.maximum)
            .ok_or_else(full)?;
        let used = (self.used - charged)
            .checked_add(charge)
            .filter(|n| *n <= self.bytes)
            .ok_or_else(full)?;
        // Each group belongs to one topic, so one watch serves it.
        let foreign = |group: &GroupId| {
            let state = self.groups.get(group);
            state.is_some_and(|state| state.topic.id() != topic.id())
        };
        if topic.groups().any(|group| foreign(&group)) {
            return Err(BrokerLinkError::Response);
        }
        let shared = known.iter().flat_map(|state| state.partitions.iter());
        let state = Arc::new(State {
            partitions: shared
                .cloned()
                .chain((held..topic.partition_count()).map(|_| Arc::default()))
                .collect(),
            topic: Arc::new(topic),
            changed: known.map_or_else(Arc::default, |state| state.changed.clone()),
            grown: Grown::default(),
        });
        self.topics.insert(state.topic.id(), state.clone());
        for group in state.topic.groups() {
            self.groups.insert(group, state.clone());
        }
        self.partitions = partitions;
        self.used = used;
        Ok(state)
    }

    /// The ID and name of every topic, ordered by ID.
    pub(super) fn topics(&self) -> Vec<(TopicId, String)> {
        let topics = self.topics.iter();
        let named = topics.map(|(id, state)| (*id, state.topic.name().to_owned()));
        named.collect()
    }

    /// Drop topic `id`'s routing state and give back its room. Routes of it
    /// that callers still hold stop changing and say that it is unknown.
    pub(super) fn forget(&mut self, id: TopicId) -> Option<Arc<State>> {
        let state = self.topics.remove(&id)?;
        for group in state.topic.groups() {
            self.groups.remove(&group);
        }
        let partitions = state.topic.partition_count();
        self.partitions -= partitions;
        self.used -= TopicRoutes::reservation_bytes(partitions).unwrap_or(0);
        state.outgrown_by(Err(BrokerLinkError::Rejected {
            code: nack::code::UNKNOWN_TOPIC,
            retry: RetryClass::Permanent,
            hint: None,
        }));
        Some(state)
    }
}

/// One topic's cached routing hints on the SDK's existing broker links.
/// Interests are registered lazily by the topic writer when a partition first
/// receives a record. Idle cached interests remain bounded until SDK shutdown,
/// or until [`BrokerLinks::forget_topic`] drops a deleted topic.
#[derive(Clone, Debug)]
pub struct TopicRoutes {
    links: BrokerLinks,
    state: Arc<State>,
}

/// Opaque coalesced wake generations. They describe no leadership order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RouteGeneration {
    routes: u64,
    links: u64,
}

/// Routing data of a topic, without its partitions, and of each partition.
const TOPIC_BYTES: usize = 16384;
const PARTITION_BYTES: usize = 2048;

impl TopicRoutes {
    /// Cached storage charged for one topic, including immutable metadata,
    /// routing registrations and coalesced hints. No partition authority is added.
    pub fn reservation_bytes(partitions: usize) -> Option<usize> {
        if partitions == 0 {
            return None;
        }
        (partitions.checked_mul(PARTITION_BYTES)?).checked_add(TOPIC_BYTES)
    }

    /// The most partitions one topic may have in `bytes` of
    /// [`Self::reservation_bytes`].
    const fn partitions_in(bytes: usize) -> usize {
        bytes.saturating_sub(TOPIC_BYTES) / PARTITION_BYTES
    }

    pub(in crate::replicated) fn links(&self) -> &BrokerLinks {
        &self.links
    }

    pub(super) fn new(links: BrokerLinks, state: Arc<State>) -> Self {
        Self { links, state }
    }

    /// This topic's routes on the links of the next partition writer. The SDK
    /// owners take partition writers in turn, each on its own writer lane.
    pub(in crate::replicated) async fn writer_routes(&self) -> Result<Self, BrokerLinkError> {
        match self.links.writer_lane() {
            None => Ok(self.clone()),
            Some(lane) => lane.routes(self.metadata().clone()).await,
        }
    }

    /// Checked immutable topic metadata in numeric partition order, with the
    /// partitions these routes know. See [`Self::grown`].
    pub fn metadata(&self) -> &TopicMetadata {
        &self.state.topic
    }

    /// The routes of the topic with the partitions it has by now, if these know
    /// fewer. [`Self::changed_after`] ends when there are some. A client with
    /// interest in any partition learns of others within seconds. An error
    /// says why this client cannot take them.
    pub fn grown(&self) -> Result<Option<Self>, BrokerLinkError> {
        let grown = self.state.grown()?;
        Ok(grown.map(|state| Self::new(self.links.clone(), state)))
    }

    /// Register one first-used partition on every configured broker link.
    /// This never waits for a broker or grants leadership authority.
    pub fn interest(&self, number: u32) -> Result<(), BrokerLinkError> {
        self.partition(number)?
            .interest
            .register(&self.links.0.shared.interests);
        Ok(())
    }

    /// Request fresh snapshots after timeout or an authority rejection. Record
    /// partition, message IDs, producer epoch, and sequences stay unchanged.
    pub fn refresh(&self, number: u32) -> Result<(), BrokerLinkError> {
        self.partition(number)?
            .interest
            .refresh(&self.links.0.shared.interests);
        Ok(())
    }

    /// Best current view, possibly without a leader. Hints from an obsolete
    /// physical session are ignored before comparing election views.
    pub fn route(&self, number: u32) -> Result<Option<RouteState>, BrokerLinkError> {
        let view = self.partition(number)?.view.load();
        let current = |broker, session| self.links.session(broker) == Some(session);
        if let Some(route) = view.routes.matching(current)? {
            return Ok(Some(route));
        }
        match view.rejected(self.state.topic.brokers(), current) {
            Some(rejection) => Err(BrokerLinkError::Rejected {
                code: rejection.code,
                retry: rejection.retry,
                hint: None,
            }),
            None => Ok(None),
        }
    }

    /// Capture before reading the current routes to close the read/wait race.
    #[inline]
    pub fn generation(&self) -> RouteGeneration {
        self.generation_of(&self.state.changed)
    }

    /// Coalesced change observation of any partition's route. Canceling a wait
    /// cannot consume a hint.
    pub async fn changed_after(&self, generation: RouteGeneration) -> Result<(), BrokerLinkError> {
        self.signaled(&self.state.changed, generation).await
    }

    fn generation_of(&self, changed: &StateSignal) -> RouteGeneration {
        RouteGeneration {
            routes: changed.generation(),
            links: self.links.0.shared.changed.generation(),
        }
    }

    /// Wait until `changed` or a link moved on from `generation`.
    async fn signaled(
        &self,
        changed: &StateSignal,
        generation: RouteGeneration,
    ) -> Result<(), BrokerLinkError> {
        tokio::select! {
            () = changed.changed_after(generation.routes) => Ok(()),
            () = self.links.0.shared.stop.closed() => Err(BrokerLinkError::Closed),
            () = self.links.0.shared.changed.changed_after(generation.links) => Ok(()),
        }
    }

    fn partition(&self, number: u32) -> Result<&Partition, BrokerLinkError> {
        if self.links.0.shared.stop.is_closed() {
            return Err(BrokerLinkError::Closed);
        }
        let partition = self.state.partitions.get(number as usize);
        partition
            .map(|one| &**one)
            .ok_or(BrokerLinkError::Configuration)
    }
}

#[cfg(test)]
mod tests;
