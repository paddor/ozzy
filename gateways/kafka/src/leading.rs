//! The partitions of one of the gateways' own topics that this gateway
//! serves: those that its broker leads.
//!
//! A gateway reads such a partition from its first record into a state, a
//! [`Kept`], which then answers requests and has records to write. The gateway
//! goes on reading for as long as it serves the partition: other gateways write
//! to it too. When its broker loses the lead, it drops the state.
//!
//! One owner on one thread holds all of it, without locks. [`Leading::run`]
//! follows the leaders, reads, writes, and drives the states' timers; requests
//! borrow a state only between awaits.

use crate::api::error;
use crate::writing::{Outgoing, Sending, Writing, Written};
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use ozzy::replicated::TopicRoutes;
use ozzy::{
    BrokerLinks, NodeId, ReaderStart, TopicReader, TopicReaderConfig, TopicReaderError, TopicRecord,
};
use ozzy_io::signal::DataSignal;
use std::collections::BTreeMap;
use std::convert::Infallible;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use std::{cell::RefCell, pin::Pin};
use tokio::time::Instant;

/// How long a failed load waits before the partition loads again.
const LOAD_RETRY: Duration = Duration::from_secs(1);

/// Records taken at once from a partition, before others on the thread have
/// their turn.
const TAKEN: usize = 256;

/// What the records of one partition make.
pub trait Kept: Sized + 'static {
    /// Take a record that the partition had before it was served.
    fn load(&mut self, now: Instant, read: &Record<'_>);
    /// Take a record that came since, this gateway's own ones too.
    fn follow(&mut self, now: Instant, read: &Record<'_>);
    /// The records to send to the partition now, in order. Each is answered
    /// with [`Self::written`].
    fn take_writes(&mut self) -> Vec<Outgoing>;
    /// Record `id` was confirmed at `offset`, or not. One that was not may
    /// still land.
    fn written(&mut self, now: Instant, id: u64, offset: Option<u64>);
    /// When [`Self::tick`] has work next, if ever.
    fn deadline(&self) -> Option<Instant> {
        None
    }
    /// Do what is due at `now`.
    fn tick(&mut self, _now: Instant) {}
    /// Do what is due now and then, at `wall` Unix ms.
    fn sweep(&mut self, wall: i64);
}

/// How a gateway keeps the partitions of one topic.
#[derive(Debug, Clone)]
pub struct Keeping {
    /// How the topic's records are sent.
    pub sending: Sending,
    /// How long loading a partition may wait for the next record before it
    /// starts again. All of it may take longer: a partition can be large.
    pub load_wait: Duration,
    /// How often [`Kept::sweep`] runs.
    pub sweep: Duration,
}

/// One record of the gateways' own topics.
#[derive(Debug, Clone, Copy)]
pub struct Record<'a> {
    /// Its offset in the partition.
    pub offset: u64,
    /// The message ID that its writer gave it.
    pub id: ozzy::MessageId,
    /// Its parts.
    pub parts: &'a [Bytes],
}

impl<'a> Record<'a> {
    fn new(read: &'a TopicRecord) -> Self {
        Self {
            offset: read.offset.get(),
            id: read.message_id,
            parts: read.payload.as_slice(),
        }
    }

    /// The bytes of its parts.
    pub fn bytes(&self) -> u64 {
        self.parts.iter().map(Bytes::len).sum::<usize>() as u64
    }
}

/// Where one led partition stands, with the load that read it.
#[derive(Debug)]
enum Phase<K> {
    /// Being read.
    Loading(Lead),
    /// Serving.
    Active(Lead, Box<K>),
}

/// One load of a led partition: its number, and the election view whose
/// leader it serves. Another view may have had another leader in between,
/// so a new view loads the partition again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Lead {
    load: u64,
    view: u64,
}

impl<K> Phase<K> {
    const fn lead(&self) -> Lead {
        match self {
            Self::Loading(lead) | Self::Active(lead, _) => *lead,
        }
    }
}

#[derive(Debug)]
struct State<K> {
    routes: Option<TopicRoutes>,
    /// The partitions this gateway's broker leads.
    led: BTreeMap<u32, Phase<K>>,
    /// Loads begun so far. Each has the next number.
    loads: u64,
}

/// What came of reading a partition, by its number and load.
type Source<K> = Pin<Box<dyn Future<Output = (u32, u64, Read<K>)>>>;

enum Read<K> {
    /// What the partition held when it was opened, and the reader to go on with.
    Loaded(Result<(Box<K>, TopicReader), String>),
    /// The records that came since.
    Followed(TopicReader, Result<Vec<TopicRecord>, String>),
}

/// The reads of every led partition.
type Sources<K> = FuturesUnordered<Source<K>>;

/// The led partitions of one topic, each with its `K`.
#[derive(Debug)]
pub struct Leading<K> {
    links: BrokerLinks,
    local: NodeId,
    topic: &'static str,
    keeping: Keeping,
    state: RefCell<State<K>>,
    /// Wakes [`Self::run`] after a request, which may have made records to
    /// write or moved a deadline.
    woken: DataSignal,
}

impl<K: Kept> Leading<K> {
    /// The partitions of `topic` that broker `local` leads, kept as `keeping`
    /// says. None is served until [`Self::run`] runs.
    pub fn new(links: BrokerLinks, local: NodeId, topic: &'static str, keeping: Keeping) -> Self {
        Self {
            links,
            local,
            topic,
            keeping,
            state: RefCell::new(State {
                routes: None,
                led: BTreeMap::new(),
                loads: 0,
            }),
            woken: DataSignal::default(),
        }
    }

    /// Serve the partitions until the future is dropped, each from what `make`
    /// gives.
    pub async fn run(&self, make: impl Fn() -> K) -> Infallible {
        let routes = self.resolve().await;
        let mut writing = Writing::new(self.links.clone(), self.topic, &self.keeping.sending);
        let mut sources = Sources::default();
        let mut sweep = tokio::time::interval(self.keeping.sweep);
        let mut done = Vec::new();
        loop {
            let generation = routes.generation();
            let deadline = self.woken.drain(|| {
                self.update(&routes, &sources, &make);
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
                Some((number, load, read)) = sources.next() => {
                    if let Some(reader) = self.read(number, load, read) {
                        sources.push(Box::pin(async move {
                            let (reader, records) = follow_on(reader).await;
                            (number, load, Read::Followed(reader, records))
                        }));
                    }
                }
                true = writing.next(&mut done) => self.written(&mut done),
                () = due, if deadline.is_some() => {
                    let now = Instant::now();
                    self.each(|_, _, kept| kept.tick(now));
                }
                _ = sweep.tick() => {
                    let wall = wall();
                    self.each(|_, _, kept| kept.sweep(wall));
                }
                () = self.woken.ready() => {}
            }
        }
    }

    /// Have [`Self::run`] look for records to write and deadlines.
    pub fn wake(&self) {
        self.woken.mark();
    }

    /// The broker beside whose gateway `key` is coordinated, or the Kafka code
    /// why none is known.
    pub fn coordinator(&self, key: &str) -> Result<NodeId, i16> {
        let state = self.state.borrow();
        let routes = (state.routes.as_ref()).ok_or(error::COORDINATOR_NOT_AVAILABLE)?;
        let number = routes.metadata().coordinator(key).number;
        let route = routes.route(number).ok().flatten();
        route
            .and_then(|route| route.leader)
            .ok_or(error::COORDINATOR_NOT_AVAILABLE)
    }

    /// [`Self::coordinator`], waiting until `deadline` while the key's
    /// partition has no known leader, as an election leaves it briefly.
    pub async fn coordinator_by(&self, key: &str, deadline: Instant) -> Result<NodeId, i16> {
        loop {
            let routes = self.state.borrow().routes.clone();
            let Some(routes) = routes else {
                return Err(error::COORDINATOR_NOT_AVAILABLE);
            };
            let generation = routes.generation();
            let found = self.coordinator(key);
            if found != Err(error::COORDINATOR_NOT_AVAILABLE) {
                return found;
            }
            let changed = routes.changed_after(generation);
            if !matches!(tokio::time::timeout_at(deadline, changed).await, Ok(Ok(()))) {
                return self.coordinator(key);
            }
        }
    }

    /// Run `apply` on the partition of `key`, if this gateway serves it, or
    /// give the Kafka code why it does not.
    pub fn with<T>(&self, key: &str, apply: impl FnOnce(&mut K) -> T) -> Result<T, i16> {
        self.wake();
        let mut state = self.state.borrow_mut();
        let state = &mut *state;
        let routes = (state.routes.as_ref()).ok_or(error::COORDINATOR_LOAD_IN_PROGRESS)?;
        let number = routes.metadata().coordinator(key).number;
        match state.led.get_mut(&number) {
            // Not served yet: what the route says decides the answer.
            None => Err(
                match routes.route(number).ok().flatten().and_then(|r| r.leader) {
                    Some(leader) if leader == self.local => error::COORDINATOR_LOAD_IN_PROGRESS,
                    Some(_) => error::NOT_COORDINATOR,
                    None => error::COORDINATOR_NOT_AVAILABLE,
                },
            ),
            Some(Phase::Loading(_)) => Err(error::COORDINATOR_LOAD_IN_PROGRESS),
            Some(Phase::Active(_, kept)) => Ok(apply(kept)),
        }
    }

    /// Run `apply` on each partition that is served, with its number and load.
    /// `false` if another one loads.
    pub fn each(&self, mut apply: impl FnMut(u32, u64, &mut K)) -> bool {
        let mut loaded = true;
        for (number, phase) in &mut self.state.borrow_mut().led {
            match phase {
                Phase::Loading(_) => loaded = false,
                Phase::Active(lead, kept) => apply(*number, lead.load, kept),
            }
        }
        loaded
    }

    /// Run `apply` on partition `number`, if it is still served by `load`.
    pub fn at<T>(&self, number: u32, load: u64, apply: impl FnOnce(&mut K) -> T) -> Option<T> {
        match self.state.borrow_mut().led.get_mut(&number) {
            Some(Phase::Active(held, kept)) if held.load == load => Some(apply(kept)),
            _ => None,
        }
    }

    /// The topic's routes, once a broker gives them.
    async fn resolve(&self) -> TopicRoutes {
        loop {
            let resolved = async {
                let metadata = self.links.topic(self.topic).await?;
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
                    eprintln!("ozzy-kafka: topic {}: no routes yet: {failure}", self.topic);
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }

    /// Start loading the partitions that this gateway's broker came to lead,
    /// each into what `make` gives, and drop those it lost. A partition without
    /// a known leader stays as it is until one is known.
    fn update(&self, routes: &TopicRoutes, sources: &Sources<K>, make: impl Fn() -> K) {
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
                        // Dropping what was kept ends its waiting requests.
                        state
                            .led
                            .insert(number, Phase::Loading(Lead { load, view }));
                        let wait = self.keeping.load_wait;
                        let read = load_from(self.links.clone(), self.topic, number, wait, make());
                        sources.push(Box::pin(async move {
                            let read = read.await;
                            if read.is_err() {
                                tokio::time::sleep(LOAD_RETRY).await;
                            }
                            (number, load, Read::Loaded(read))
                        }));
                    }
                }
                // Dropping what was kept ends its waiting requests.
                Some(_) => drop(state.led.remove(&number)),
                None => {}
            }
        }
    }

    /// Queue every state's records that are ready, and drop the queued records
    /// of those that are gone.
    fn write(&self, writing: &mut Writing) {
        writing.retain(|number, load| self.at(number, load, |_| ()).is_some());
        self.each(|number, load, kept| {
            for outgoing in kept.take_writes() {
                writing.queue(number, load, outgoing);
            }
        });
    }

    /// Tell each record's maker what became of it, if it still serves.
    fn written(&self, done: &mut Vec<Written>) {
        let now = Instant::now();
        for written in done.drain(..) {
            let Written {
                number,
                load,
                id,
                offset,
            } = written;
            self.at(number, load, |kept| kept.written(now, id, offset));
        }
    }

    /// The earliest deadline of any state.
    fn deadline(&self) -> Option<Instant> {
        let mut earliest: Option<Instant> = None;
        self.each(|_, _, kept| earliest = kept.deadline().into_iter().chain(earliest).min());
        earliest
    }

    /// Take what a read of partition `number` by `load` gave. Gives the reader
    /// that goes on, unless the partition is no longer served by that load.
    fn read(&self, number: u32, load: u64, read: Read<K>) -> Option<TopicReader> {
        let mut state = self.state.borrow_mut();
        let current = state.led.get_mut(&number);
        let phase = current.filter(|phase| phase.lead().load == load)?;
        let (reader, failure) = match read {
            Read::Loaded(Ok((kept, reader))) => {
                *phase = Phase::Active(phase.lead(), kept);
                (Some(reader), None)
            }
            Read::Loaded(Err(failure)) => (None, Some(failure)),
            Read::Followed(reader, records) => {
                let (records, failure) = match records {
                    Ok(records) => (records, None),
                    Err(failure) => (Vec::new(), Some(failure)),
                };
                let now = Instant::now();
                if let Phase::Active(_, kept) = phase {
                    for record in &records {
                        kept.follow(now, &Record::new(record));
                    }
                }
                (failure.is_none().then_some(reader), failure)
            }
        };
        if let Some(failure) = failure {
            eprintln!(
                "ozzy-kafka: topic {} partition {number}: read failed: {failure}",
                self.topic
            );
            // Loaded again at the next update.
            state.led.remove(&number);
        }
        reader
    }
}

/// Read partition `number` of `topic` from its first record to the end it had
/// when the read began, into `kept`, unless a record takes longer than `wait`.
/// Gives the reader too, which goes on there.
async fn load_from<K: Kept>(
    links: BrokerLinks,
    topic: &str,
    number: u32,
    wait: Duration,
    kept: K,
) -> Result<(Box<K>, TopicReader), String> {
    let config = TopicReaderConfig {
        start: ReaderStart::Earliest,
        partitions: Some(vec![number]),
        ..TopicReaderConfig::default()
    };
    let mut kept = Box::new(kept);
    let opened = async {
        let mut reader = TopicReader::open(links, topic, config).await?;
        reader.subscribed().await?;
        Ok(reader)
    };
    let mut reader = in_time(wait, opened).await?;
    let position = reader.position(number).ok_or("no position")?;
    let now = Instant::now();
    let (mut next, mut taken) = (position.start.get(), 0);
    while next < position.end.get() {
        let read = in_time(wait, reader.next()).await?;
        next = read.offset.get().saturating_add(1);
        kept.load(now, &Record::new(&read));
        taken += 1;
        if taken % TAKEN == 0 {
            tokio::task::yield_now().await;
        }
    }
    Ok((kept, reader))
}

/// What `read` gives, or why it does not within `wait`.
async fn in_time<T>(
    wait: Duration,
    read: impl Future<Output = Result<T, TopicReaderError>>,
) -> Result<T, String> {
    let read = tokio::time::timeout(wait, read).await;
    read.map_err(|_| "load timed out".to_owned())?
        .map_err(|failure| failure.to_string())
}

/// The next records of `reader`, at least one and those ready behind it.
async fn follow_on(mut reader: TopicReader) -> (TopicReader, Result<Vec<TopicRecord>, String>) {
    let mut records = Vec::new();
    let read = async {
        records.push(reader.next().await?);
        while records.len() < TAKEN
            && let Some(record) = reader.try_next()?
        {
            records.push(record);
        }
        Ok::<_, TopicReaderError>(())
    };
    let read = read.await.map_err(|failure| failure.to_string());
    (reader, read.map(|()| records))
}

/// The time now in Unix milliseconds.
pub fn wall() -> i64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
}
