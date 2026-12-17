//! The gateway's consumer groups, kept in the groups topic.
//!
//! Each partition of the groups topic holds the groups that hash to it.
//! The gateway beside a partition's leader coordinates those groups: it
//! reads the partition from its first record into a [`Coordinator`], then
//! answers their requests and writes their generations and offsets back.
//! When its broker loses the lead it drops the partition's groups, and
//! their waiting requests learn that this gateway no longer coordinates.
//!
//! One owner on a thread of its own holds all of it, without locks.
//! [`Groups::run`] follows the leaders, loads, writes, and drives the
//! coordinators' timers; requests borrow the state only between awaits.
//! It never waits for a record to be sent: records queue, and one waiting
//! for room holds up only the records behind it. Connection workers send
//! their group requests to the owner: see [`asking`] and [`answering`].

pub mod answering;
pub mod asking;
mod load;
pub mod record;
pub mod topic;
mod writing;

use crate::api::{error, sentinel};
use crate::coordinator::{Client, Committing, Coordinator, Described, Limits, Listed};
use crate::deleting::OffsetDelete;
use crate::listing::List;
use crate::membership::{Heartbeat, Join, JoinAnswer, Leave, Left, Sync, SyncAnswer};
use crate::offsets::{Commit, FetchGroup, FetchedGroup, FetchedPartition};
use futures::{StreamExt, stream::FuturesUnordered};
use ozzy::{BrokerLinks, NodeId, RetryPolicy, SharedTopicWriterConfig, replicated::TopicRoutes};
use ozzy_io::signal::DataSignal;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{cell::RefCell, collections::BTreeMap, convert::Infallible, pin::Pin};
use tokio::time::Instant;
use writing::{Writing, Written};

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
    /// How long a groups record may wait to be sent, queue time included,
    /// and then again to be confirmed. Past it, its request fails; the
    /// record may still land.
    pub store_wait: Duration,
    /// How often expired offsets and groups are deleted.
    pub sweep: Duration,
}

/// Where one led partition stands, with the load that read it.
#[derive(Debug)]
enum Phase {
    /// Being read.
    Loading(Lead),
    /// Serving its groups.
    Active(Lead, Box<Coordinator>),
}

/// One load of a led partition: its number, and the election view whose
/// leader it serves. Another view may have had another leader in between,
/// so a new view loads the partition again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Lead {
    load: u64,
    view: u64,
}

impl Phase {
    const fn lead(&self) -> Lead {
        match self {
            Self::Loading(lead) | Self::Active(lead, _) => *lead,
        }
    }
}

/// How long a failed load waits before the partition loads again.
const LOAD_RETRY: Duration = Duration::from_secs(1);

#[derive(Debug, Default)]
struct State {
    routes: Option<TopicRoutes>,
    /// The partitions this gateway's broker leads.
    led: BTreeMap<u32, Phase>,
    loads: u64,
}

/// A finished load: the partition, the load's number, and what was read.
type Loaded = (u32, u64, Result<Coordinator, String>);

/// The consumer groups of one gateway.
#[derive(Debug)]
pub struct Groups {
    links: BrokerLinks,
    local: NodeId,
    keeping: Keeping,
    state: RefCell<State>,
    /// Wakes [`Self::run`] after a request, which may have made records to
    /// write or moved a deadline.
    woken: DataSignal,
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
            woken: DataSignal::default(),
        }
    }

    /// The broker beside whose gateway group `group` is coordinated, or the
    /// Kafka code why none is known.
    pub fn coordinator(&self, group: &str) -> Result<NodeId, i16> {
        let state = self.state.borrow();
        let routes = (state.routes.as_ref()).ok_or(error::COORDINATOR_NOT_AVAILABLE)?;
        let number = routes.metadata().coordinator(group).number;
        let route = routes.route(number).ok().flatten();
        route
            .and_then(|route| route.leader)
            .ok_or(error::COORDINATOR_NOT_AVAILABLE)
    }

    /// [`Self::coordinator`], waiting until `deadline` while the group's
    /// partition has no known leader, as an election leaves it briefly.
    pub async fn coordinator_by(&self, group: &str, deadline: Instant) -> Result<NodeId, i16> {
        loop {
            let routes = self.state.borrow().routes.clone();
            let Some(routes) = routes else {
                return Err(error::COORDINATOR_NOT_AVAILABLE);
            };
            let generation = routes.generation();
            let found = self.coordinator(group);
            if found != Err(error::COORDINATOR_NOT_AVAILABLE) {
                return found;
            }
            let changed = routes.changed_after(generation);
            if !matches!(tokio::time::timeout_at(deadline, changed).await, Ok(Ok(()))) {
                return self.coordinator(group);
            }
        }
    }

    /// Run `apply` on the coordinator of `group`, if this gateway is it.
    fn with<T>(
        &self,
        group: &str,
        apply: impl FnOnce(&mut Coordinator, Instant) -> T,
    ) -> Result<T, i16> {
        let mut state = self.state.borrow_mut();
        let state = &mut *state;
        let routes = (state.routes.as_ref()).ok_or(error::COORDINATOR_LOAD_IN_PROGRESS)?;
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
            Some(Phase::Active(_, coordinator)) => Ok(apply(coordinator, Instant::now())),
        };
        self.woken.mark();
        applied
    }

    /// Answer a `JoinGroup` from `client`. It may wait for a rebalance.
    pub async fn join(&self, join: &Join<'_>, client: Client<'_>) -> JoinAnswer {
        let joined = self.with(join.group, |coordinator, now| {
            coordinator.join(now, join, client)
        });
        let gone = || JoinAnswer::error(error::NOT_COORDINATOR, join.member);
        match joined {
            Ok(joined) => joined.wait(gone).await,
            Err(code) => JoinAnswer::error(code, join.member),
        }
    }

    /// Answer a `SyncGroup`. It may wait for the leader's assignment.
    pub async fn sync(&self, sync: &Sync<'_>) -> SyncAnswer {
        let synced = self.with(sync.group, |coordinator, now| coordinator.sync(now, sync));
        match synced {
            Ok(synced) => {
                synced
                    .wait(|| SyncAnswer::error(error::NOT_COORDINATOR))
                    .await
            }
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

    /// Answer an `OffsetCommit`: one code per partition, in request order,
    /// once the offsets are stored.
    pub async fn commit(&self, commit: &Commit<'_>) -> Vec<i16> {
        let count = commit.topics.iter().map(|(_, given)| given.len()).sum();
        let committing = self.with(commit.group, |coordinator, now| {
            coordinator.commit(now, wall(), commit)
        });
        match committing {
            Ok(committing) => settled(committing, count).await,
            Err(code) => vec![code; count],
        }
    }

    /// Answer a `DeleteGroups`: each group with its code, once deleted.
    pub async fn delete<'a>(&self, names: &[&'a str]) -> Vec<(&'a str, i16)> {
        let deleting: Vec<_> = (names.iter())
            .map(|name| self.with(name, |coordinator, _| coordinator.delete_group(name)))
            .collect();
        let mut answers = Vec::with_capacity(names.len());
        for (name, deleting) in names.iter().zip(deleting) {
            let code = match deleting {
                Ok(deleting) => (settled(deleting, 1).await.first().copied())
                    .unwrap_or(error::UNKNOWN_SERVER_ERROR),
                Err(code) => code,
            };
            answers.push((*name, code));
        }
        answers
    }

    /// Answer an `OffsetDelete`: the group's code, then each partition's
    /// in request order, or none after a group's error.
    pub async fn delete_offsets(&self, asked: &OffsetDelete<'_>) -> (i16, Vec<i16>) {
        let count = asked.topics.iter().map(|(_, given)| given.len()).sum();
        let deleting = self.with(asked.group, |coordinator, _| {
            coordinator.delete_offsets(asked)
        });
        match deleting {
            Ok((error::NONE, deleting)) => (error::NONE, settled(deleting, count).await),
            Ok((code, _)) | Err(code) => (code, Vec::new()),
        }
    }

    /// Answer an `OffsetFetch`. A group this gateway cannot answer for gets
    /// its code, and so does each partition asked for.
    pub fn fetch(&self, asked: &[FetchGroup<'_>]) -> Vec<FetchedGroup> {
        let one = |asked: &FetchGroup<'_>| {
            let fetched = self.with(asked.group, |coordinator, _| coordinator.fetch(asked));
            let (error, topics) = match fetched {
                Ok(topics) => (error::NONE, topics),
                Err(code) => (code, refused(asked, code)),
            };
            FetchedGroup {
                group: asked.group.to_owned(),
                error,
                topics,
            }
        };
        asked.iter().map(one).collect()
    }

    /// Answer a `DescribeGroups`: each group with its code.
    pub fn describe<'a>(&self, names: &[&'a str]) -> Vec<(&'a str, i16, Described)> {
        let one = |name: &'a str| match self.with(name, |coordinator, _| coordinator.describe(name))
        {
            Ok(Some(described)) => (name, error::NONE, described),
            Ok(None) => (name, error::GROUP_ID_NOT_FOUND, Described::dead()),
            Err(code) => (name, code, Described::dead()),
        };
        names.iter().map(|name| one(name)).collect()
    }

    /// Answer a `ListGroups`: the groups of the partitions this gateway's
    /// broker leads, or error 14 while one of them loads.
    pub fn list(&self, asked: &List<'_>) -> (i16, Vec<Listed>) {
        let state = self.state.borrow();
        let mut listed = Vec::new();
        for phase in state.led.values() {
            match phase {
                Phase::Loading(_) => return (error::COORDINATOR_LOAD_IN_PROGRESS, Vec::new()),
                Phase::Active(_, coordinator) => {
                    listed.extend(coordinator.list().filter(|group| asked.admits(group)));
                }
            }
        }
        (error::NONE, listed)
    }

    /// Keep the groups until the future is dropped: follow the groups
    /// topic's leaders, load and drop partitions, write records, and drive
    /// the coordinators' timers.
    pub async fn run(&self) -> Infallible {
        let routes = self.resolve().await;
        let keeping = &self.keeping;
        let mut writing = Writing::new(self.links.clone(), keeping);
        let mut loads: FuturesUnordered<Pin<Box<dyn Future<Output = Loaded>>>> =
            FuturesUnordered::new();
        let mut sweep = tokio::time::interval(keeping.sweep);
        let mut done = Vec::new();
        loop {
            let generation = routes.generation();
            let deadline = self.woken.drain(|| {
                self.follow(&routes, &mut loads);
                self.write(&mut writing);
                self.deadline()
            });
            let due = tokio::time::sleep_until(deadline.unwrap_or_else(Instant::now));
            tokio::select! {
                changed = routes.changed_after(generation) => {
                    if changed.is_err() {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
                Some(loaded) = loads.next() => self.loaded(loaded),
                true = writing.next(&mut done) => self.written(&mut done),
                () = due, if deadline.is_some() => self.tick(),
                _ = sweep.tick() => self.sweep(),
                () = self.woken.ready() => {}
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
    fn follow(
        &self,
        routes: &TopicRoutes,
        loads: &mut FuturesUnordered<Pin<Box<dyn Future<Output = Loaded>>>>,
    ) {
        let count = routes.metadata().partition_count() as u32;
        let mut state = self.state.borrow_mut();
        for number in 0..count {
            let route = routes.route(number).ok().flatten();
            let leader = route.and_then(|route| Some((route.leader?, route.view)));
            match leader {
                Some((leader, view)) if leader == self.local => {
                    let current = state.led.get(&number).map(Phase::lead);
                    if current.is_none_or(|lead| lead.view != view) {
                        state.loads += 1;
                        let load = state.loads;
                        // Dropping a coordinator ends its groups' waiting requests.
                        state
                            .led
                            .insert(number, Phase::Loading(Lead { load, view }));
                        let read = load::read(self.links.clone(), number, self.keeping.limits);
                        let wait = self.keeping.load_wait;
                        loads.push(Box::pin(async move {
                            let read = tokio::time::timeout(wait, read).await;
                            let read = read.unwrap_or_else(|_| Err("load timed out".to_owned()));
                            if read.is_err() {
                                tokio::time::sleep(LOAD_RETRY).await;
                            }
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
    /// loading. A failed load starts again, a moment after it failed.
    fn loaded(&self, (number, load, read): Loaded) {
        let mut state = self.state.borrow_mut();
        let Some(&Phase::Loading(loading)) = state.led.get(&number) else {
            return;
        };
        if loading.load != load {
            return;
        }
        match read {
            Ok(coordinator) => {
                state
                    .led
                    .insert(number, Phase::Active(loading, Box::new(coordinator)));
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

    /// Tell each record's coordinator what became of it, if it still
    /// serves.
    fn written(&self, done: &mut Vec<Written>) {
        let now = Instant::now();
        let mut state = self.state.borrow_mut();
        for written in done.drain(..) {
            let Written {
                number,
                load,
                id,
                confirmed,
            } = written;
            if let Some(Phase::Active(current, coordinator)) = state.led.get_mut(&number)
                && current.load == load
            {
                coordinator.written(now, id, confirmed);
            }
        }
    }

    /// The earliest deadline of any coordinator.
    fn deadline(&self) -> Option<Instant> {
        let state = self.state.borrow();
        let active = state.led.values().filter_map(|phase| match phase {
            Phase::Active(_, coordinator) => coordinator.deadline(),
            Phase::Loading(_) => None,
        });
        active.min()
    }

    fn tick(&self) {
        let now = Instant::now();
        for phase in self.state.borrow_mut().led.values_mut() {
            if let Phase::Active(_, coordinator) = phase {
                coordinator.tick(now);
            }
        }
    }

    fn sweep(&self) {
        let wall = wall();
        for phase in self.state.borrow_mut().led.values_mut() {
            if let Phase::Active(_, coordinator) = phase {
                coordinator.sweep(wall);
            }
        }
    }

    /// Queue every coordinator's records that are ready, and drop the
    /// queued records of coordinators that are gone.
    fn write(&self, writing: &mut Writing) {
        let phases = &mut self.state.borrow_mut().led;
        writing.retain(|number, load| {
            matches!(phases.get(&number), Some(Phase::Active(lead, _)) if lead.load == load)
        });
        for (number, phase) in phases.iter_mut() {
            if let Phase::Active(lead, coordinator) = phase {
                for outgoing in coordinator.take_writes() {
                    writing.queue(*number, lead.load, outgoing);
                }
            }
        }
    }
}

/// The partitions `asked` names, each with `code`.
fn refused(asked: &FetchGroup<'_>, code: i16) -> Vec<(String, Vec<FetchedPartition>)> {
    let topics = asked.topics.iter().flatten();
    let partition = |partition: &i32| FetchedPartition {
        partition: *partition,
        offset: sentinel::NO_OFFSET,
        epoch: sentinel::NO_EPOCH,
        metadata: String::new(),
        error: code,
    };
    let topic = |(name, partitions): &(&str, Vec<i32>)| {
        (
            (*name).to_owned(),
            partitions.iter().map(partition).collect(),
        )
    };
    topics.map(topic).collect()
}

/// The codes of `committing`, `count` of them, once its writes are
/// answered: error 16 for each if the coordinator went first.
async fn settled(committing: Committing, count: usize) -> Vec<i16> {
    committing
        .wait(|| vec![error::NOT_COORDINATOR; count])
        .await
}

/// The time now in Unix milliseconds.
fn wall() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests;
