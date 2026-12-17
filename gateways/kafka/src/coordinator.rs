//! Kafka's classic group coordinator for the groups of one groups-topic
//! partition, without I/O.
//!
//! Requests and the passing of time are inputs; answers and group images
//! to store are outputs. A request that waits for others (a `JoinGroup`
//! during a rebalance, a `SyncGroup` before the leader's) is answered
//! through a oneshot channel. Dropping the coordinator drops its senders,
//! which tells every waiting request that this gateway no longer
//! coordinates.
//!
//! The rules follow Kafka's classic coordinator: group states, member IDs
//! handed out before a first join, an initial delay for an empty group,
//! rebalance and session timeouts, and static members by instance ID. A
//! static member that joins again under a new member ID rebalances the
//! group; Kafka's shortcut that skips the rebalance is not taken.

mod group;
mod member;
mod roster;
mod store;

use crate::api::{error, sentinel};
use crate::deleting::{self, OffsetDelete};
use crate::groups::record::{Committed, Image, ImageMember, Key, OffsetKey, Value};
use crate::membership::{Heartbeat, Join, JoinAnswer, Leave, Left, Sync, SyncAnswer};
use crate::offsets::{Commit, FetchGroup, FetchedPartition};
use group::Group;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
pub use store::{Committing, OVERHEAD, Outgoing};
use store::{Done, Store};
use tokio::sync::oneshot;
use tokio::time::Instant;

/// Bounds of a coordinator. Kafka's names are in brackets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// Shortest session timeout a member may ask for
    /// (`group.min.session.timeout.ms`).
    pub min_session: Duration,
    /// Longest session timeout (`group.max.session.timeout.ms`).
    pub max_session: Duration,
    /// How long an empty group waits for more members before its first
    /// generation (`group.initial.rebalance.delay.ms`).
    pub initial_delay: Duration,
    /// Members of one group, with those given an ID that did not join yet
    /// (`group.max.size`).
    pub members: usize,
    /// Groups of one coordinator.
    pub groups: usize,
    /// Retention bytes of a groups-topic partition: a live record is
    /// written again once a quarter of them came after it, and live records
    /// may take an eighth.
    pub retention_bytes: u64,
    /// Bytes of one record. A larger group record is kept without its
    /// members' subscriptions and assignments.
    pub record_bytes: usize,
    /// How long an empty group keeps an offset after it was committed
    /// (`offsets.retention.minutes`).
    pub offsets_retention: Duration,
    /// Bytes of a committed offset's metadata
    /// (`offset.metadata.max.bytes`).
    pub metadata_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            min_session: Duration::from_secs(6),
            max_session: Duration::from_mins(30),
            initial_delay: Duration::from_secs(3),
            members: 1000,
            groups: 65_536,
            retention_bytes: 64 << 20,
            record_bytes: 1 << 20,
            offsets_retention: Duration::from_hours(24 * 7),
            metadata_bytes: 4096,
        }
    }
}

/// An answer given at once, or held until the coordinator gives it.
#[derive(Debug)]
pub enum Answer<T> {
    /// Answered at once.
    Now(T),
    /// Answered later. The sender is gone once the coordinator is.
    Held(oneshot::Receiver<T>),
}

impl<T> Answer<T> {
    /// The answer, or `gone()` if the coordinator was dropped first.
    pub async fn wait(self, gone: impl FnOnce() -> T) -> T {
        match self {
            Self::Now(answer) => answer,
            Self::Held(held) => held.await.unwrap_or_else(|_| gone()),
        }
    }
}

/// The answer to a `JoinGroup`, now or once the rebalance completes.
pub type Joined = Answer<JoinAnswer>;

/// The answer to a `SyncGroup`, now or once the leader's assignment is
/// stored.
pub type Synced = Answer<SyncAnswer>;

/// Who sent a `JoinGroup`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Client<'a> {
    /// The client's ID from the request header.
    pub id: &'a str,
    /// The client's address.
    pub host: &'a str,
    /// The request's version: from 4 a new member is handed an ID first.
    pub version: i16,
}

/// A group as `DescribeGroups` gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Described {
    /// Its state, as Kafka names it: `Dead` for none.
    pub state: &'static str,
    /// Its kind, such as `consumer`, or empty.
    pub protocol_type: String,
    /// Its protocol once stable, or empty.
    pub protocol: String,
    /// Its members, with their metadata and assignment once stable.
    pub members: Vec<ImageMember>,
}

impl Described {
    /// What Kafka gives for a group that is not there.
    pub const fn dead() -> Self {
        Self {
            state: "Dead",
            protocol_type: String::new(),
            protocol: String::new(),
            members: Vec::new(),
        }
    }
}

/// A group as `ListGroups` gives it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    /// Its name.
    pub group: String,
    /// Its kind, or empty.
    pub protocol_type: String,
    /// Its state.
    pub state: &'static str,
}

/// The groups of one groups-topic partition.
#[derive(Debug)]
pub struct Coordinator {
    limits: Limits,
    groups: BTreeMap<String, Group>,
    /// Each group's next deadline.
    timers: BTreeSet<(Instant, String)>,
    /// The records of the partition.
    store: Store,
    /// Since when each group without members was seen so, in Unix ms.
    empty: BTreeMap<String, i64>,
}

impl Coordinator {
    /// A coordinator without groups.
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            groups: BTreeMap::new(),
            timers: BTreeSet::new(),
            store: Store::default(),
            empty: BTreeMap::new(),
        }
    }

    /// Answer a `JoinGroup` from `client` at `now`.
    pub fn join(&mut self, now: Instant, join: &Join<'_>, client: Client<'_>) -> Joined {
        let refused = |code| Joined::Now(JoinAnswer::error(code, join.member));
        if join.group.is_empty() {
            return refused(error::INVALID_GROUP_ID);
        }
        let session = Duration::from_millis(u64::try_from(join.session_ms).unwrap_or(0));
        if !(self.limits.min_session..=self.limits.max_session).contains(&session) {
            return refused(error::INVALID_SESSION_TIMEOUT);
        }
        if !self.groups.contains_key(join.group) {
            if !join.member.is_empty() {
                return refused(error::UNKNOWN_MEMBER_ID);
            }
            if self.groups.len() >= self.limits.groups {
                return refused(error::COORDINATOR_NOT_AVAILABLE);
            }
            self.groups.insert(join.group.to_owned(), Group::new());
        }
        self.with(join.group, |group, limits| {
            group.join(now, limits, join, client)
        })
        .unwrap_or_else(|| refused(error::UNKNOWN_MEMBER_ID))
    }

    /// Answer a `SyncGroup` at `now`.
    pub fn sync(&mut self, now: Instant, sync: &Sync<'_>) -> Synced {
        self.with(sync.group, |group, _| group.sync(now, sync))
            .unwrap_or(Synced::Now(SyncAnswer::error(error::UNKNOWN_MEMBER_ID)))
    }

    /// Answer a `Heartbeat` at `now` with its Kafka code.
    pub fn heartbeat(&mut self, now: Instant, beat: &Heartbeat<'_>) -> i16 {
        self.with(beat.group, |group, _| group.heartbeat(now, beat))
            .unwrap_or(error::UNKNOWN_MEMBER_ID)
    }

    /// Answer a `LeaveGroup` at `now`: what became of each member.
    pub fn leave(&mut self, now: Instant, leave: &Leave<'_>) -> Vec<Left> {
        let left = self.with(leave.group, |group, limits| {
            let left = leave.members.iter();
            left.map(|leaving| group.leave(now, limits, leaving))
                .collect()
        });
        left.unwrap_or_else(|| vec![error::UNKNOWN_MEMBER_ID; leave.members.len()])
            .into_iter()
            .zip(&leave.members)
            .map(|(error, leaving)| Left {
                member: leaving.member.to_owned(),
                instance: leaving.instance.map(str::to_owned),
                error,
            })
            .collect()
    }

    /// Run `apply` on group `name`, then take its image if it made one and
    /// set its next deadline.
    fn with<T>(&mut self, name: &str, apply: impl FnOnce(&mut Group, &Limits) -> T) -> Option<T> {
        let group = self.groups.get_mut(name)?;
        let applied = apply(group, &self.limits);
        settle(name, group, &mut self.store, &mut self.timers);
        Some(applied)
    }

    /// The next time [`Self::tick`] has work, if any.
    pub fn deadline(&self) -> Option<Instant> {
        self.timers.first().map(|(due, _)| *due)
    }

    /// Expire members and complete rebalances whose time has come.
    /// Each group due is taken once; what it still has due waits for the
    /// next tick.
    pub fn tick(&mut self, now: Instant) {
        let mut due = Vec::new();
        while let Some((at, _)) = self.timers.first()
            && *at <= now
            && let Some((_, name)) = self.timers.pop_first()
        {
            due.push(name);
        }
        for name in due {
            self.with(&name, |group, limits| {
                group.due = None;
                group.tick(now, limits);
            });
        }
    }

    /// The records to send to the partition now, in order. Each is
    /// answered with [`Self::written`].
    pub fn take_writes(&mut self) -> Vec<Outgoing> {
        let limits = &self.limits;
        self.store.take(limits.retention_bytes, limits.record_bytes)
    }

    /// Whether record `id` was confirmed. A stored generation's held
    /// `SyncGroup` requests are answered; a failed store fails them and
    /// rebalances. A stored commit is answered once all its offsets are.
    pub fn written(&mut self, now: Instant, id: u64, ok: bool) {
        match self.store.written(id, ok) {
            Some(Done::Image(name, generation, stored)) => {
                self.with(&name, |group, limits| {
                    group.stored(now, limits, generation, stored);
                });
            }
            Some(Done::Deleted(name)) => self.forget(&name),
            None => {}
        }
    }

    /// Take a record read from the partition, `bytes` long, as a coordinator
    /// does when it loads its groups. Restored members get a full session
    /// from `now`.
    pub fn load(&mut self, now: Instant, key: &Key, value: Option<Value>, bytes: u64) {
        match (key, &value) {
            (Key::Group(_), Some(Value::Group(image))) => self.restore(now, image),
            (Key::Group(name), None) => self.drop_group(name),
            (Key::Offset(key), Some(_)) => {
                let name = &key.group;
                if !self.groups.contains_key(name) {
                    self.groups.insert(name.clone(), Group::new());
                }
            }
            _ => {}
        }
        self.store.load(key, value, bytes);
    }

    /// Count a record of `bytes` read from the partition that is not the
    /// gateway's.
    pub fn skip(&mut self, bytes: u64) {
        self.store.skip(bytes);
    }

    /// Take a stored image as the group's state.
    pub fn restore(&mut self, now: Instant, image: &Image) {
        self.drop_group(&image.group);
        let restored = || Group::restore(now, image);
        let group = self
            .groups
            .entry(image.group.clone())
            .or_insert_with(restored);
        settle(&image.group, group, &mut self.store, &mut self.timers);
    }

    fn drop_group(&mut self, name: &str) {
        if let Some(group) = self.groups.remove(name)
            && let Some(due) = group.due
        {
            self.timers.remove(&(due, name.to_owned()));
        }
        self.empty.remove(name);
    }

    /// Drop group `name` if it has no members and nothing stored.
    fn forget(&mut self, name: &str) {
        let empty = self.groups.get(name).is_some_and(Group::is_empty);
        if empty && !self.store.holds(name) {
            self.drop_group(name);
        }
    }
}

impl Coordinator {
    /// Answer an `OffsetCommit` at `now`, `wall` Unix ms: one code per
    /// partition, in request order. Offsets are answered once stored.
    pub fn commit(&mut self, now: Instant, wall: i64, commit: &Commit<'_>) -> Committing {
        let count = commit.topics.iter().map(|(_, given)| given.len()).sum();
        let code = self.commit_code(now, commit);
        let mut codes = vec![code; count];
        if code != error::NONE {
            return Committing::Now(codes);
        }
        let mut offsets = Vec::with_capacity(count);
        let partitions = (commit.topics.iter())
            .flat_map(|(topic, given)| given.iter().map(move |given| (*topic, given)));
        for (slot, (topic, given)) in partitions.enumerate() {
            let metadata = given.metadata.unwrap_or_default();
            if metadata.len() > self.limits.metadata_bytes {
                codes[slot] = error::OFFSET_METADATA_TOO_LARGE;
                continue;
            }
            let key = OffsetKey {
                group: commit.group.to_owned(),
                topic: topic.to_owned(),
                partition: given.partition,
            };
            let committed = Committed {
                offset: given.offset,
                epoch: given.epoch,
                metadata: metadata.to_owned(),
                time: wall,
            };
            offsets.push((slot, key, committed));
        }
        let most = self.limits.retention_bytes / 8;
        self.store.commit(offsets, codes, most)
    }

    /// The code for every partition of `commit`, as the group decides it.
    /// A commit outside group management makes an unknown group, as Kafka
    /// does.
    fn commit_code(&mut self, now: Instant, commit: &Commit<'_>) -> i16 {
        if commit.group.is_empty() {
            return error::INVALID_GROUP_ID;
        }
        let (member, instance, generation) = (commit.member, commit.instance, commit.generation);
        let apply = |group: &mut Group, _: &Limits| group.commit(now, member, instance, generation);
        if let Some(code) = self.with(commit.group, apply) {
            return code;
        }
        if generation >= 0 {
            return error::ILLEGAL_GENERATION;
        }
        if self.groups.len() >= self.limits.groups {
            return error::COORDINATOR_NOT_AVAILABLE;
        }
        self.groups.insert(commit.group.to_owned(), Group::new());
        self.with(commit.group, apply)
            .unwrap_or(error::UNKNOWN_MEMBER_ID)
    }

    /// The stored offsets `asked` names, or all of the group's: -1 for a
    /// partition without one.
    pub fn fetch(&self, asked: &FetchGroup<'_>) -> Vec<(String, Vec<FetchedPartition>)> {
        let Some(topics) = &asked.topics else {
            let mut all: Vec<(String, Vec<FetchedPartition>)> = Vec::new();
            for (key, committed) in self.store.offsets(asked.group) {
                let partition = fetched(Some(committed), key.partition);
                match all.last_mut() {
                    Some((topic, partitions)) if *topic == key.topic => partitions.push(partition),
                    _ => all.push((key.topic.clone(), vec![partition])),
                }
            }
            return all;
        };
        let one = |topic: &str, partition: i32| {
            let key = Key::Offset(OffsetKey {
                group: asked.group.to_owned(),
                topic: topic.to_owned(),
                partition,
            });
            fetched(self.store.offset(&key), partition)
        };
        (topics.iter())
            .map(|(topic, partitions)| {
                let partitions = partitions.iter().map(|partition| one(topic, *partition));
                ((*topic).to_owned(), partitions.collect())
            })
            .collect()
    }

    /// Group `name` as `DescribeGroups` gives it, if known.
    pub fn describe(&self, name: &str) -> Option<Described> {
        self.groups.get(name).map(Group::describe)
    }

    /// Every group, as `ListGroups` gives them.
    pub fn list(&self) -> impl Iterator<Item = Listed> + '_ {
        self.groups.iter().map(|(name, group)| Listed {
            group: name.clone(),
            protocol_type: group.protocol_type().to_owned(),
            state: group.state_name(),
        })
    }

    /// Expire at `wall` Unix ms: an offset of a group without members once
    /// the retention passed since its commit and since the group emptied,
    /// then the group once it has no offset left, as Kafka does.
    pub fn sweep(&mut self, wall: i64) {
        let retention = self.limits.offsets_retention.as_millis();
        let retention = i64::try_from(retention).unwrap_or(i64::MAX);
        let mut gone = Vec::new();
        for (name, group) in &self.groups {
            if !group.is_empty() {
                self.empty.remove(name);
                continue;
            }
            let since = *self.empty.entry(name.clone()).or_insert(wall);
            let due = |committed: &Committed| since.max(committed.time).saturating_add(retention);
            let expired: Vec<Key> = (self.store.offsets(name))
                .filter(|(_, committed)| due(committed) <= wall)
                .map(|(key, _)| Key::Offset(key.clone()))
                .collect();
            for key in &expired {
                self.store.delete(key);
            }
            if self.store.offsets(name).next().is_none() {
                self.store.delete(&Key::Group(name.clone()));
                gone.push(name.clone());
            }
        }
        for name in gone {
            self.forget(&name);
        }
    }

    /// Answer a `DeleteGroups` of `name`: error 68 while it has members,
    /// otherwise once its offsets and image are deleted.
    pub fn delete_group(&mut self, name: &str) -> Committing {
        let code = match self.groups.get(name) {
            None => error::GROUP_ID_NOT_FOUND,
            Some(group) if !group.is_empty() => error::NON_EMPTY_GROUP,
            Some(_) => error::NONE,
        };
        if code != error::NONE {
            return Committing::Now(vec![code]);
        }
        let keys = (self.store.keys(name).into_iter()).map(|key| (0, key));
        let deleting = self.store.erase(keys.collect(), vec![error::NONE]);
        self.forget(name);
        deleting
    }

    /// Answer an `OffsetDelete`: the group's code, then each partition's,
    /// in request order, once its offset is deleted. A topic that members
    /// read keeps its offsets. Until the group is stable, its members show
    /// no subscription, so every topic counts as read, as in Kafka.
    pub fn delete_offsets(&mut self, asked: &OffsetDelete<'_>) -> (i16, Committing) {
        let Some(group) = self.groups.get(asked.group) else {
            return (error::GROUP_ID_NOT_FOUND, Committing::Now(Vec::new()));
        };
        let members = (!group.is_empty()).then(|| group.describe());
        if (members.as_ref()).is_some_and(|members| members.protocol_type != "consumer") {
            return (error::NON_EMPTY_GROUP, Committing::Now(Vec::new()));
        }
        let read = |topic: &str| {
            (members.iter().flat_map(|group| &group.members))
                .any(|member| deleting::subscribes(&member.subscription, topic))
        };
        let (mut codes, mut keys) = (Vec::new(), Vec::new());
        for (topic, partitions) in &asked.topics {
            let code = if read(topic) {
                error::GROUP_SUBSCRIBED_TO_TOPIC
            } else {
                error::NONE
            };
            for &partition in partitions {
                if code == error::NONE {
                    let (group, topic) = (asked.group.to_owned(), (*topic).to_owned());
                    let key = OffsetKey {
                        group,
                        topic,
                        partition,
                    };
                    keys.push((codes.len(), Key::Offset(key)));
                }
                codes.push(code);
            }
        }
        (error::NONE, self.store.erase(keys, codes))
    }
}

/// Take group `name`'s image if it made one, and file its deadline.
fn settle(
    name: &str,
    group: &mut Group,
    store: &mut Store,
    timers: &mut BTreeSet<(Instant, String)>,
) {
    if let Some(image) = group.take_image(name) {
        store.image(image);
    }
    if let Some(due) = group.due.take() {
        timers.remove(&(due, name.to_owned()));
    }
    group.due = group.deadline();
    if let Some(due) = group.due {
        timers.insert((due, name.to_owned()));
    }
}

/// A partition's answer to `OffsetFetch`: -1 without a committed offset.
fn fetched(committed: Option<&Committed>, partition: i32) -> FetchedPartition {
    FetchedPartition {
        partition,
        offset: committed.map_or(sentinel::NO_OFFSET, |committed| committed.offset),
        epoch: committed.map_or(sentinel::NO_EPOCH, |committed| committed.epoch),
        metadata: committed
            .map(|committed| committed.metadata.clone())
            .unwrap_or_default(),
        error: error::NONE,
    }
}

/// A new member ID: `prefix`, a dash, and 32 random hex digits.
fn member_id(prefix: &str) -> String {
    use std::fmt::Write as _;
    let id = ozzy::MessageId::new();
    let mut member = String::with_capacity(prefix.len() + 33);
    member.push_str(prefix);
    member.push('-');
    for byte in id.as_bytes() {
        let _ = write!(member, "{byte:02x}");
    }
    member
}

#[cfg(test)]
mod tests;
