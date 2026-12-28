//! The partitions one connection reads, for Fetch.
//!
//! Each is a reader of one partition, kept between Fetch requests at the
//! offset the next one reads from. A Fetch at another offset opens it
//! again there. A record that does not fit an answer waits for the next.
//! A connection runs one Fetch at a time, so only that Fetch touches its
//! cursors.

use crate::api::{error, sentinel};
use crate::batch::{Builder, OVERHEAD};
use crate::cluster::{Cluster, Reading, Start};
use crate::fetch::{Fetched, Partition, Request};
use crate::record;
use crate::rights::Rights;
use futures::future::{self, FutureExt};
use ozzy::{TopicReaderError, TopicRecord};
use ozzy_proto::access::TopicRight;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;

/// Bounds of one connection's Fetch requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Bounds {
    /// Partition readers one connection keeps open. A Fetch that names
    /// more closes those the connection used least recently.
    pub readers: usize,
    /// How long a reader stays open while no Fetch names it.
    pub idle: Duration,
    /// Longest wait for records a Fetch may ask for.
    pub wait: Duration,
    /// Most bytes one Fetch answer's records take.
    pub bytes: usize,
}

/// One partition a connection reads.
#[derive(Debug)]
struct Cursor<'c> {
    reading: Reading<'c>,
    /// The offset of the next record a Fetch takes.
    next: i64,
    /// A record taken that did not fit an answer.
    held: Option<TopicRecord>,
    /// The reader failed; the cursor closes after this Fetch.
    failed: bool,
    /// When a Fetch last named it.
    used: Instant,
}

/// One Fetch: what it asks, why a partition has no cursor, and the batch
/// each partition's answer gets, in request order.
struct Plan<'r, 'a> {
    request: &'r Request<'a>,
    refused: Vec<Vec<Option<i16>>>,
    batches: Vec<Vec<Builder>>,
}

/// One partition of a [`Plan`]: its topic, what it asks, why it has no
/// cursor, and its batch.
type Planned<'a, 'r, 'p> = (&'a str, &'r Partition, &'p mut Option<i16>, &'p mut Builder);

impl<'r, 'a> Plan<'r, 'a> {
    /// Refuses the topics that a client with `rights` may not read.
    fn new(request: &'r Request<'a>, rights: &Rights) -> Self {
        let each = |topic: &crate::fetch::Topic<'_, Partition>| topic.partitions.len();
        Self {
            request,
            refused: (request.topics.iter())
                .map(|topic| {
                    let allowed = rights.allows(TopicRight::Read, topic.name);
                    let refused = (!allowed).then_some(error::TOPIC_AUTHORIZATION_FAILED);
                    vec![refused; each(topic)]
                })
                .collect(),
            batches: (request.topics.iter())
                .map(|topic| (0..each(topic)).map(|_| Builder::default()).collect())
                .collect(),
        }
    }

    fn partitions(&mut self) -> impl Iterator<Item = Planned<'a, 'r, '_>> {
        let topics = self.request.topics.iter();
        let topics = topics.zip(&mut self.refused).zip(&mut self.batches);
        topics.flat_map(|((topic, refused), batches)| {
            let name = topic.name;
            let partitions = topic.partitions.iter().zip(refused).zip(batches);
            partitions.map(move |((asked, refused), batch)| (name, asked, refused, batch))
        })
    }

    /// Whether the Fetch names partition `index` of `name`.
    fn names(&self, name: &str, index: i32) -> bool {
        let topics = self
            .request
            .topics
            .iter()
            .filter(|topic| topic.name == name);
        let mut partitions = topics.flat_map(|topic| &topic.partitions);
        partitions.any(|asked| asked.index == index)
    }

    /// Whether the Fetch reads partition `index` of `name`: names it and
    /// has not refused it.
    fn reads(&self, name: &str, index: i32) -> bool {
        let topics = self.request.topics.iter().zip(&self.refused);
        let mut partitions = topics
            .filter(|(topic, _)| topic.name == name)
            .flat_map(|(topic, refused)| topic.partitions.iter().zip(refused));
        partitions.any(|(asked, refused)| asked.index == index && refused.is_none())
    }

    /// Refuse partition `index` of `name` with `code`.
    fn refuse(&mut self, name: &str, index: i32, code: i16) {
        for (topic, asked, refused, _) in self.partitions() {
            if topic == name && asked.index == index {
                *refused = Some(code);
            }
        }
    }
}

/// The answer bytes one Fetch holds, and how many more it may take.
struct Room<'p, 's> {
    held: &'p mut SemaphorePermit<'s>,
    buffered: &'s Semaphore,
    left: usize,
    /// Record bytes taken so far.
    taken: usize,
    /// A record did not fit, so waiting would not grow the answer.
    full: bool,
}

/// A connection's partition readers.
#[derive(Debug)]
pub struct Cursors<'c> {
    cluster: &'c Cluster,
    /// What the connection's client may read.
    rights: Rights,
    bounds: Bounds,
    /// By topic name, then partition index.
    open: BTreeMap<String, BTreeMap<i32, Cursor<'c>>>,
}

impl<'c> Cursors<'c> {
    /// No readers yet, for a client with `rights`.
    pub const fn new(cluster: &'c Cluster, rights: Rights, bounds: Bounds) -> Self {
        Self {
            cluster,
            rights,
            bounds,
            open: BTreeMap::new(),
        }
    }

    /// Answer `request`. Its records' bytes come from `buffered` and join
    /// `held`, which the answer keeps until it is written.
    pub async fn fetch<'a, 's>(
        &mut self,
        request: &Request<'a>,
        buffered: &'s Semaphore,
        held: &mut SemaphorePermit<'s>,
    ) -> Vec<(&'a str, Vec<Fetched>)> {
        let now = Instant::now();
        let wait = u64::try_from(request.max_wait_ms).unwrap_or(0);
        let wait = if request
            .topics
            .iter()
            .all(|topic| topic.partitions.is_empty())
        {
            // A closing consumer names nothing. There is nothing to wait for.
            Duration::ZERO
        } else {
            Duration::from_millis(wait).min(self.bounds.wait)
        };
        let deadline = now + wait;
        let mut plan = Plan::new(request, &self.rights);
        let missing = self.close_stale(&plan, now);
        self.open_missing(&mut plan, missing, now).await;
        let max_bytes = usize::try_from(request.max_bytes).unwrap_or(0);
        let mut room = Room {
            held,
            buffered,
            left: max_bytes.min(self.bounds.bytes),
            taken: 0,
            full: false,
        };
        let least = usize::try_from(request.min_bytes).unwrap_or(0).max(1);
        loop {
            let refused = self.take(&mut plan, &mut room, deadline).await;
            if refused || room.full || room.taken >= least || Instant::now() >= deadline {
                break;
            }
            if !self.wait(&mut plan, deadline).await {
                break;
            }
        }
        let answer = self.answer(&mut plan);
        for partitions in self.open.values_mut() {
            partitions.retain(|_, cursor| !cursor.failed);
        }
        self.open.retain(|_, partitions| !partitions.is_empty());
        answer
    }

    /// Close idle cursors and those at another offset than the Fetch asks,
    /// then, for room, those used least recently that it does not name.
    /// The partitions that need a new cursor.
    fn close_stale<'a>(&mut self, plan: &Plan<'_, 'a>, now: Instant) -> Vec<(&'a str, i32, i64)> {
        let idle = self.bounds.idle;
        for partitions in self.open.values_mut() {
            partitions.retain(|_, cursor| now.duration_since(cursor.used) < idle);
        }
        let mut missing = Vec::new();
        for topic in &plan.request.topics {
            if !self.rights.allows(TopicRight::Read, topic.name) {
                continue;
            }
            for asked in &topic.partitions {
                match self.cursor(topic.name, asked.index) {
                    Some(cursor) if cursor.next == asked.offset => cursor.used = now,
                    _ => missing.push((topic.name, asked.index, asked.offset)),
                }
            }
        }
        for &(name, index, _) in &missing {
            if let Some(partitions) = self.open.get_mut(name) {
                partitions.remove(&index);
            }
        }
        while self.count() + missing.len() > self.bounds.readers {
            let open = self.open.iter().flat_map(|(name, partitions)| {
                let partitions = partitions.iter();
                partitions.map(move |(index, cursor)| (name, *index, cursor.used))
            });
            let unnamed = open.filter(|(name, index, _)| !plan.names(name, *index));
            let Some((name, index, _)) = unnamed.min_by_key(|(_, _, used)| *used) else {
                break;
            };
            let name = name.clone();
            if let Some(partitions) = self.open.get_mut(&name) {
                partitions.remove(&index);
            }
        }
        self.open.retain(|_, partitions| !partitions.is_empty());
        missing
    }

    /// Open a cursor for each `missing` partition, all at once. A
    /// partition that gets none is refused with the reason.
    async fn open_missing(
        &mut self,
        plan: &mut Plan<'_, '_>,
        missing: Vec<(&str, i32, i64)>,
        now: Instant,
    ) {
        let deadline = now + self.cluster.leader_wait();
        let cluster = self.cluster;
        let opening = missing.into_iter().map(|(name, index, offset)| {
            let reader = cluster.reader(name, index, Start::Offset(offset), deadline);
            reader.map(move |opened| (name, index, offset, opened))
        });
        for (name, index, offset, opened) in future::join_all(opening).await {
            let reading = match opened {
                Ok(reading) if self.count() < self.bounds.readers => reading,
                // Kafka consumers know no error 5 in a Fetch answer; after 6
                // they ask Metadata again.
                Ok(_) | Err(error::LEADER_NOT_AVAILABLE) => {
                    plan.refuse(name, index, error::NOT_LEADER_OR_FOLLOWER);
                    continue;
                }
                Err(code) => {
                    plan.refuse(name, index, code);
                    continue;
                }
            };
            let cursor = Cursor {
                reading,
                next: offset,
                held: None,
                failed: false,
                used: now,
            };
            let partitions = self.open.entry(name.to_owned()).or_default();
            partitions.insert(index, cursor);
        }
    }

    /// Readers open now.
    fn count(&self) -> usize {
        self.open.values().map(BTreeMap::len).sum()
    }

    fn cursor(&mut self, name: &str, index: i32) -> Option<&mut Cursor<'c>> {
        self.open.get_mut(name)?.get_mut(&index)
    }

    /// Take the ready records of each partition, in request order, as far
    /// as `room` allows. Whether a partition is refused.
    async fn take(
        &mut self,
        plan: &mut Plan<'_, '_>,
        room: &mut Room<'_, '_>,
        deadline: Instant,
    ) -> bool {
        let cluster = self.cluster;
        let mut refused_any = false;
        for (name, asked, refused, batch) in plan.partitions() {
            if refused.is_none()
                && let Some(cursor) = self.cursor(name, asked.index)
            {
                let most = usize::try_from(asked.max_bytes).unwrap_or(0);
                if let Err(failure) = cursor.take(batch, most, room, deadline).await {
                    cursor.failed = true;
                    *refused = Some(cluster.read_failed(name, &failure));
                }
            }
            refused_any |= refused.is_some();
        }
        refused_any
    }

    /// Wait until a partition's reader has a record, or until `deadline`.
    /// Whether a record came.
    async fn wait(&mut self, plan: &mut Plan<'_, '_>, deadline: Instant) -> bool {
        let mut waiting = Vec::new();
        for (name, partitions) in &mut self.open {
            for (index, cursor) in partitions {
                if plan.reads(name, *index) && cursor.held.is_none() && !cursor.failed {
                    let key = (name.as_str(), *index);
                    let next = cursor.reading.reader.next();
                    waiting.push(next.map(move |next| (key, next)).boxed_local());
                }
            }
        }
        if waiting.is_empty() {
            tokio::time::sleep_until(deadline).await;
            return false;
        }
        let woke = tokio::time::timeout_at(deadline, future::select_all(waiting));
        // The other readers' waits lose nothing when they are dropped.
        let (name, index, next) = match woke.await {
            Ok((((name, index), next), _, _)) => (name.to_owned(), index, next),
            Err(_) => return false,
        };
        let cluster = self.cluster;
        if let Some(cursor) = self.cursor(&name, index) {
            match next {
                Ok(record) => cursor.held = Some(record),
                Err(failure) => {
                    cursor.failed = true;
                    plan.refuse(&name, index, cluster.read_failed(&name, &failure));
                }
            }
        }
        true
    }

    /// Each partition's answer, in request order.
    fn answer<'a>(&mut self, plan: &mut Plan<'_, 'a>) -> Vec<(&'a str, Vec<Fetched>)> {
        let mut topics: Vec<(&'a str, Vec<Fetched>)> =
            Vec::with_capacity(plan.request.topics.len());
        for (name, asked, refused, batch) in plan.partitions() {
            if topics.last().is_none_or(|(last, _)| *last != name) {
                topics.push((name, Vec::new()));
            }
            let error = refused.unwrap_or(error::NONE);
            let mut fetched = Fetched {
                index: asked.index,
                error,
                high_watermark: sentinel::NO_OFFSET,
                records: Vec::new(),
            };
            if error == error::NONE
                && let Some(cursor) = self.cursor(name, asked.index)
            {
                let position = cursor.reading.reader.position(cursor.reading.partition);
                let end = position.and_then(|position| i64::try_from(position.end.get()).ok());
                fetched.high_watermark = end.unwrap_or(sentinel::NO_OFFSET);
                fetched.records = batch.finish();
            }
            if let Some((_, partitions)) = topics.last_mut() {
                partitions.push(fetched);
            }
        }
        topics
    }
}

impl Cursor<'_> {
    /// Take ready records into `batch` while they fit `most` bytes and
    /// `room`. The first record of an answer always fits.
    async fn take(
        &mut self,
        batch: &mut Builder,
        most: usize,
        room: &mut Room<'_, '_>,
        deadline: Instant,
    ) -> Result<(), TopicReaderError> {
        while !room.full {
            let record = match self.held.take() {
                Some(record) => record,
                None => match self.reading.reader.try_next()? {
                    Some(record) => record,
                    None => return Ok(()),
                },
            };
            let parts: Vec<&[u8]> = record
                .payload
                .as_slice()
                .iter()
                .map(AsRef::as_ref)
                .collect();
            let mut joined = Vec::new();
            let kafka = record::served(&parts, &mut joined);
            let need = Builder::bound(&kafka) + if batch.is_empty() { OVERHEAD } else { 0 };
            let first = room.taken == 0;
            if !first && batch.len() + need > most {
                // This partition is full; the others may still take some.
                self.held = Some(record);
                return Ok(());
            }
            let share = u32::try_from(need).unwrap_or(u32::MAX);
            let reserved = if first {
                let reserved = room.buffered.acquire_many(share);
                let reserved = tokio::time::timeout_at(deadline, reserved).await;
                reserved.ok().and_then(Result::ok)
            } else if need <= room.left {
                room.buffered.try_acquire_many(share).ok()
            } else {
                None
            };
            let Some(reserved) = reserved else {
                room.full = true;
                self.held = Some(record);
                return Ok(());
            };
            room.held.merge(reserved);
            room.left = room.left.saturating_sub(need);
            room.taken += need;
            let offset = i64::try_from(record.offset.get()).unwrap_or(i64::MAX);
            batch.push(offset, &kafka);
            self.next = offset.saturating_add(1);
        }
        Ok(())
    }
}
