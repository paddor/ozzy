//! The gateway's consumer groups, kept in the groups topic.
//!
//! Each partition of the groups topic holds the groups that hash to it.
//! The gateway beside a partition's leader coordinates those groups: it
//! reads the partition from its first record into a [`Coordinator`], then
//! answers their requests and writes each completed generation back.
//! When its broker loses the lead it drops the partition's groups, and
//! their waiting requests learn that this gateway no longer coordinates.
//!
//! One owner on the gateway's thread holds all of it, without locks.
//! [`Groups::run`] follows the leaders, loads, stores, and drives the
//! coordinators' timers; requests borrow the state only between awaits.

pub mod record;
pub mod topic;

use crate::api::error;
use crate::coordinator::{Client, Coordinator, Image, Joined, Limits, Synced};
use crate::membership::{Heartbeat, Join, JoinAnswer, Leave, Left, Sync, SyncAnswer};
use futures::{StreamExt, stream::FuturesUnordered};
use ozzy::{
    BrokerLinks, MessageId, NodeId, ReaderStart, RecordInput, RetryPolicy, SharedTopicWriter,
    SharedTopicWriterConfig, TopicReader, TopicReaderConfig, replicated::TopicRoutes,
};
use record::Entry;
use std::{cell::RefCell, collections::BTreeMap, convert::Infallible, pin::Pin, time::Duration};
use tokio::{sync::Notify, time::Instant};

/// How the gateway keeps its groups.
#[derive(Debug, Clone)]
pub struct Keeping {
    /// The coordinators' bounds.
    pub limits: Limits,
    /// Bounds and batching of the groups topic's writer.
    pub writer: SharedTopicWriterConfig,
    /// Timeouts and backoff of that writer.
    pub retry: RetryPolicy,
    /// How long loading one partition may take before it starts again.
    pub load_wait: Duration,
}

/// Where one led partition stands.
#[derive(Debug)]
enum Phase {
    /// Being read by the load with this number.
    Loading(u64),
    /// Serving its groups.
    Active(Coordinator),
}

#[derive(Debug, Default)]
struct State {
    routes: Option<TopicRoutes>,
    /// The partitions this gateway's broker leads.
    led: BTreeMap<u32, Phase>,
    loads: u64,
}

/// A finished load: the partition, the load's number, and the groups read.
type Loaded = (u32, u64, Result<Vec<Image>, String>);

/// A finished store: the partition, the image, and whether it was stored.
type Stored = (u32, Image, bool);

type Running<T> = FuturesUnordered<Pin<Box<dyn Future<Output = T>>>>;

/// The consumer groups of one gateway.
#[derive(Debug)]
pub struct Groups {
    links: BrokerLinks,
    local: NodeId,
    keeping: Keeping,
    state: RefCell<State>,
    /// Wakes [`Self::run`] after a request, which may have made an image or
    /// moved a deadline.
    woken: Notify,
}

impl Groups {
    /// The groups beside broker `local`, kept as `keeping` says. Nothing is
    /// served until [`Self::run`] runs.
    pub fn new(links: BrokerLinks, local: NodeId, keeping: Keeping) -> Self {
        Self {
            links,
            local,
            keeping,
            state: RefCell::new(State::default()),
            woken: Notify::new(),
        }
    }

    /// The broker beside whose gateway group `group` is coordinated, or the
    /// Kafka code why none is known.
    pub fn coordinator(&self, group: &str) -> Result<NodeId, i16> {
        let state = self.state.borrow();
        let routes = state
            .routes
            .as_ref()
            .ok_or(error::COORDINATOR_NOT_AVAILABLE)?;
        let number = routes.metadata().coordinator(group).number;
        let route = routes.route(number).ok().flatten();
        route
            .and_then(|route| route.leader)
            .ok_or(error::COORDINATOR_NOT_AVAILABLE)
    }

    /// Run `apply` on the coordinator of `group`, if this gateway is it.
    fn with<T>(
        &self,
        group: &str,
        apply: impl FnOnce(&mut Coordinator, Instant) -> T,
    ) -> Result<T, i16> {
        let mut state = self.state.borrow_mut();
        let state = &mut *state;
        let routes = state
            .routes
            .as_ref()
            .ok_or(error::COORDINATOR_LOAD_IN_PROGRESS)?;
        let number = routes.metadata().coordinator(group).number;
        let applied = match state.led.get_mut(&number) {
            // Not served yet: what the route says decides the answer.
            None => Err(
                match routes.route(number).ok().flatten().and_then(|r| r.leader) {
                    Some(leader) if leader == self.local => error::COORDINATOR_LOAD_IN_PROGRESS,
                    Some(_) => error::NOT_COORDINATOR,
                    None => error::COORDINATOR_NOT_AVAILABLE,
                },
            ),
            Some(Phase::Loading(_)) => Err(error::COORDINATOR_LOAD_IN_PROGRESS),
            Some(Phase::Active(coordinator)) => Ok(apply(coordinator, Instant::now())),
        };
        self.woken.notify_one();
        applied
    }

    /// Answer a `JoinGroup` from `client`. It may wait for a rebalance.
    pub async fn join(&self, join: &Join<'_>, client: Client<'_>) -> JoinAnswer {
        let joined = self.with(join.group, |coordinator, now| {
            coordinator.join(now, join, client)
        });
        let gone = || JoinAnswer::error(error::NOT_COORDINATOR, join.member);
        match joined {
            Ok(Joined::Now(answer)) => answer,
            Ok(Joined::Held(held)) => held.await.unwrap_or_else(|_| gone()),
            Err(code) => JoinAnswer::error(code, join.member),
        }
    }

    /// Answer a `SyncGroup`. It may wait for the leader's assignment.
    pub async fn sync(&self, sync: &Sync<'_>) -> SyncAnswer {
        let synced = self.with(sync.group, |coordinator, now| coordinator.sync(now, sync));
        match synced {
            Ok(Synced::Now(answer)) => answer,
            Ok(Synced::Held(held)) => held
                .await
                .unwrap_or_else(|_| SyncAnswer::error(error::NOT_COORDINATOR)),
            Err(code) => SyncAnswer::error(code),
        }
    }

    /// Answer a `Heartbeat` with its Kafka code.
    pub fn heartbeat(&self, beat: &Heartbeat<'_>) -> i16 {
        let beaten = self.with(beat.group, |coordinator, now| {
            coordinator.heartbeat(now, beat)
        });
        beaten.unwrap_or_else(|code| code)
    }

    /// Answer a `LeaveGroup`: what became of each member.
    pub fn leave(&self, leave: &Leave<'_>) -> Vec<Left> {
        let left = self.with(leave.group, |coordinator, now| {
            coordinator.leave(now, leave)
        });
        left.unwrap_or_else(|code| {
            (leave.members.iter())
                .map(|leaving| Left {
                    member: leaving.member.to_owned(),
                    instance: leaving.instance.map(str::to_owned),
                    error: code,
                })
                .collect()
        })
    }

    /// Keep the groups until the future is dropped: follow the groups
    /// topic's leaders, load and drop partitions, store images, and drive
    /// the coordinators' timers.
    pub async fn run(&self) -> Infallible {
        let routes = self.resolve().await;
        let mut writer: Option<SharedTopicWriter> = None;
        let mut loads: Running<Loaded> = FuturesUnordered::new();
        let mut storing: Running<Stored> = FuturesUnordered::new();
        loop {
            let generation = routes.generation();
            self.follow(&routes, &mut loads);
            self.store(&mut writer, &mut storing).await;
            let deadline = self.deadline();
            let due = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now));
            tokio::select! {
                changed = routes.changed_after(generation) => {
                    if changed.is_err() {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
                Some(loaded) = loads.next() => self.loaded(loaded),
                Some((number, image, kept)) = storing.next() => {
                    self.on_coordinator(number, |coordinator, now| {
                        coordinator.stored(now, &image, kept);
                    });
                }
                () = due, if deadline.is_some() => self.tick(),
                () = self.woken.notified() => {}
            }
        }
    }

    /// The groups topic's routes, once a broker gives them.
    async fn resolve(&self) -> TopicRoutes {
        loop {
            let resolved = async {
                let metadata = self.links.topic(topic::NAME).await?;
                self.links.routes(metadata).await
            };
            match resolved.await {
                Ok(routes) => {
                    let count = routes.metadata().partition_count() as u32;
                    for number in 0..count {
                        let _ = routes.interest(number);
                    }
                    self.state.borrow_mut().routes = Some(routes.clone());
                    return routes;
                }
                Err(failure) => {
                    eprintln!(
                        "ozzy-kafka: topic {}: no routes yet: {failure}",
                        topic::NAME
                    );
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    /// Start loading the partitions this gateway's broker came to lead, and
    /// drop those it lost. A partition without a known leader stays as it
    /// is until one is known.
    fn follow(&self, routes: &TopicRoutes, loads: &mut Running<Loaded>) {
        let count = routes.metadata().partition_count() as u32;
        let mut state = self.state.borrow_mut();
        for number in 0..count {
            let leader = routes
                .route(number)
                .ok()
                .flatten()
                .and_then(|route| route.leader);
            match leader {
                Some(leader) if leader == self.local => {
                    if !state.led.contains_key(&number) {
                        state.loads += 1;
                        let load = state.loads;
                        state.led.insert(number, Phase::Loading(load));
                        let links = self.links.clone();
                        let wait = self.keeping.load_wait;
                        loads.push(Box::pin(async move {
                            let read = tokio::time::timeout(wait, read(links, number)).await;
                            let read = read.unwrap_or_else(|_| Err("load timed out".to_owned()));
                            (number, load, read)
                        }));
                    }
                }
                // Dropping a coordinator ends its groups' waiting requests.
                Some(_) => drop(state.led.remove(&number)),
                None => {}
            }
        }
    }

    /// Serve a partition whose load finished, if it is still the one
    /// loading. A failed load starts again.
    fn loaded(&self, (number, load, read): Loaded) {
        let mut state = self.state.borrow_mut();
        if !matches!(state.led.get(&number), Some(Phase::Loading(current)) if *current == load) {
            return;
        }
        match read {
            Ok(images) => {
                let now = Instant::now();
                let mut coordinator = Coordinator::new(self.keeping.limits);
                for image in &images {
                    coordinator.restore(now, image);
                }
                state.led.insert(number, Phase::Active(coordinator));
            }
            Err(failure) => {
                eprintln!(
                    "ozzy-kafka: topic {} partition {number}: load failed: {failure}",
                    topic::NAME
                );
                // Loaded again at the next pass.
                state.led.remove(&number);
            }
        }
    }

    /// Run `apply` on partition `number`'s coordinator, if it serves.
    fn on_coordinator(&self, number: u32, apply: impl FnOnce(&mut Coordinator, Instant)) {
        let mut state = self.state.borrow_mut();
        if let Some(Phase::Active(coordinator)) = state.led.get_mut(&number) {
            apply(coordinator, Instant::now());
        }
    }

    /// The earliest deadline of any coordinator.
    fn deadline(&self) -> Option<Instant> {
        let state = self.state.borrow();
        let active = state.led.values().filter_map(|phase| match phase {
            Phase::Active(coordinator) => coordinator.deadline(),
            Phase::Loading(_) => None,
        });
        active.min()
    }

    fn tick(&self) {
        let now = Instant::now();
        for phase in self.state.borrow_mut().led.values_mut() {
            if let Phase::Active(coordinator) = phase {
                coordinator.tick(now);
            }
        }
    }

    /// Send every coordinator's new images to the groups topic. A send that
    /// fails answers its image as not stored.
    async fn store(&self, writer: &mut Option<SharedTopicWriter>, storing: &mut Running<Stored>) {
        let mut images = Vec::new();
        for (number, phase) in &mut self.state.borrow_mut().led {
            if let Phase::Active(coordinator) = phase {
                images.extend(
                    coordinator
                        .take_images()
                        .into_iter()
                        .map(|image| (*number, image)),
                );
            }
        }
        for (number, image) in images {
            let sent = self.send(writer, number, &image).await;
            storing.push(Box::pin(async move {
                let kept = match sent {
                    Some(pending) => pending.confirmed().await.is_ok(),
                    None => false,
                };
                (number, image, kept)
            }));
        }
    }

    /// Send `image` to partition `number`, opening the writer first if
    /// needed.
    async fn send(
        &self,
        writer: &mut Option<SharedTopicWriter>,
        number: u32,
        image: &Image,
    ) -> Option<ozzy::SharedTopicPendingRecord> {
        if writer.is_none() {
            let (config, retry) = (self.keeping.writer.clone(), self.keeping.retry);
            match SharedTopicWriter::open(&self.links, topic::NAME, config, retry).await {
                Ok(opened) => *writer = Some(opened),
                Err(failure) => {
                    eprintln!("ozzy-kafka: topic {}: no writer: {failure}", topic::NAME);
                    return None;
                }
            }
        }
        let open = writer.as_mut()?;
        let most = self.keeping.writer.limits.max_record_bytes;
        let mut parts = record::group(image, true);
        if parts.iter().map(bytes::Bytes::len).sum::<usize>() > most {
            // Too large with the blobs: members and generation still fit.
            parts = record::group(image, false);
        }
        let input = RecordInput::multipart(MessageId::new(), parts.to_vec());
        match open.send_to_partition(input, number).await {
            Ok(pending) => Some(pending),
            Err(failure) => {
                eprintln!("ozzy-kafka: topic {}: store failed: {failure}", topic::NAME);
                *writer = None;
                None
            }
        }
    }
}

/// Read partition `number` of the groups topic from its first record to
/// the end it had when the read began: each group's last image.
async fn read(links: BrokerLinks, number: u32) -> Result<Vec<Image>, String> {
    let config = TopicReaderConfig {
        start: ReaderStart::Earliest,
        partitions: Some(vec![number]),
        ..TopicReaderConfig::default()
    };
    let failed = |failure: &dyn std::fmt::Display| failure.to_string();
    let mut reader = TopicReader::open(links, topic::NAME, config)
        .await
        .map_err(|failure| failed(&failure))?;
    reader
        .subscribed()
        .await
        .map_err(|failure| failed(&failure))?;
    let position = reader.position(number).ok_or("no position")?;
    let mut groups: BTreeMap<String, Option<Image>> = BTreeMap::new();
    let mut next = position.start.get();
    while next < position.end.get() {
        let read = reader.next().await.map_err(|failure| failed(&failure))?;
        next = read.offset.get().saturating_add(1);
        match record::read(read.payload.as_slice()) {
            Ok(Some(Entry::Group(name, image))) => {
                groups.insert(name, image);
            }
            Ok(None) => {}
            Err(_) => eprintln!(
                "ozzy-kafka: topic {} partition {number} offset {}: damaged record skipped",
                topic::NAME,
                read.offset.get()
            ),
        }
    }
    Ok(groups.into_values().flatten().collect())
}

#[cfg(test)]
mod tests;
