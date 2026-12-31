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

mod answer;
mod group;
mod member;
mod roster;
mod store;

use crate::api::error;
use crate::deleting::{self, OffsetDelete};
use crate::groups::record::{
    Committed, Image, ImageMember, Key, OffsetKey, Pending, PendingKey, Said, Value,
};
use crate::membership::{Heartbeat, Join, JoinAnswer, Leave, Left, Sync, SyncAnswer};
use crate::offsets::{Commit, FetchGroup, FetchedPartition};
use crate::writing::Outgoing;
pub use answer::{Answer, Client, Described, Joined, Listed, Synced};
use group::Group;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
pub use store::{Committing, OVERHEAD};
use store::{Done, Store};
#[cfg(test)]
use tokio::sync::oneshot;
use tokio::time::Instant;

/// How long an offset waits for its transaction. No transaction takes as long:
/// what still waits then was never part of one.
const PENDING: Duration = Duration::from_hours(24);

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
    /// Bytes of metadata and assignments the members of all its groups have
    /// before it refuses further ones.
    pub members_bytes: usize,
    /// Retention bytes of a groups-topic partition: a live record is
    /// written again once a quarter of them came after it, and live records
    /// may take an eighth.
    pub retention_bytes: u64,
    /// Bytes of one record. A larger group record is kept without its
    /// members' subscriptions and assignments, and no member joins with more
    /// metadata.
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
            members_bytes: 64 << 20,
            retention_bytes: 64 << 20,
            record_bytes: 1 << 20,
            offsets_retention: Duration::from_hours(24 * 7),
            metadata_bytes: 4096,
        }
    }
}

/// The groups of one groups-topic partition.
#[derive(Debug)]
pub struct Coordinator {
    limits: Limits,
    groups: BTreeMap<String, Group>,
    /// Bytes the members of all groups take.
    members_bytes: usize,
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
            members_bytes: 0,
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
        let bytes = join.protocols.iter().map(|(_, metadata)| metadata.len());
        let bytes: usize = bytes.sum();
        if bytes > self.limits.record_bytes {
            return refused(error::INVALID_REQUEST);
        }
        if self.members_bytes + bytes > self.limits.members_bytes {
            return refused(error::COORDINATOR_NOT_AVAILABLE);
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
        let before = group.roster.bytes();
        let applied = apply(group, &self.limits);
        self.members_bytes = self.members_bytes + group.roster.bytes() - before;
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

    /// Record `id` was confirmed at `offset`, or not. A stored generation's held
    /// `SyncGroup` requests are answered; a failed store fails them and
    /// rebalances. A stored commit is answered once all its offsets are.
    pub fn written(&mut self, now: Instant, id: u64, offset: Option<u64>) {
        match self.store.written(id, offset) {
            Some(Done::Image(name, generation, stored)) => {
                self.with(&name, |group, limits| {
                    group.stored(now, limits, generation, stored);
                });
            }
            Some(Done::Deleted(name)) => self.forget(&name),
            None => {}
        }
    }

    /// Take a record read from the partition at `offset`, `bytes` long, as a
    /// coordinator does when it loads its groups. Restored members get a full
    /// session from `now`.
    pub fn load(&mut self, now: Instant, said: Said, offset: u64, bytes: u64) {
        let name = said.key.group().to_owned();
        let image = match &said.value {
            Some(Value::Group(image)) => Some(image.clone()),
            _ => None,
        };
        if said.key == Key::Group(name.clone()) && image.is_none() {
            self.drop_group(&name);
        }
        let taken = self.store.load(said, offset, bytes);
        if let Some(image) = image
            && taken
        {
            self.restore(now, &image);
        }
        if !self.groups.contains_key(&name) && self.store.holds(&name) {
            self.groups.insert(name, Group::new());
        }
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
        self.members_bytes += group.roster.bytes();
        settle(&image.group, group, &mut self.store, &mut self.timers);
    }

    fn drop_group(&mut self, name: &str) {
        if let Some(group) = self.groups.remove(name) {
            self.members_bytes -= group.roster.bytes();
            if let Some(due) = group.due {
                self.timers.remove(&(due, name.to_owned()));
            }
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
    /// Answer an `OffsetCommit` or a `TxnOffsetCommit` at `now`, `wall` Unix ms:
    /// one code per partition, in request order. Offsets are answered once
    /// stored. Those of a transaction wait for its mark.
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
            let (group, topic) = (commit.group.to_owned(), topic.to_owned());
            let partition = given.partition;
            let committed = Committed {
                offset: given.offset,
                epoch: given.epoch,
                metadata: metadata.to_owned(),
                time: wall,
            };
            let (key, value) = match commit.transaction {
                None => {
                    let key = OffsetKey {
                        group,
                        topic,
                        partition,
                    };
                    (Key::Offset(key), Value::Offset(committed))
                }
                Some((producer, epoch)) => {
                    let key = PendingKey {
                        group,
                        producer,
                        topic,
                        partition,
                    };
                    let offset = committed;
                    (Key::Pending(key), Value::Pending(Pending { epoch, offset }))
                }
            };
            offsets.push((slot, key, value));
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
        if let Some((producer, epoch)) = commit.transaction {
            let fence = self.store.fence(commit.group, producer);
            if fence.is_some_and(|fence| epoch < fence) {
                return error::INVALID_PRODUCER_EPOCH;
            }
        }
        let generation = commit.generation;
        let apply = |group: &mut Group, _: &Limits| group.commit(now, commit);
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
    /// partition without one, and error 88 for one whose offset a transaction
    /// may be changing, if `asked` minds.
    pub fn fetch(&self, asked: &FetchGroup<'_>) -> Vec<(String, Vec<FetchedPartition>)> {
        let mut unstable = BTreeSet::new();
        if asked.stable {
            for (key, _) in self.store.facts(asked.group) {
                if let Key::Pending(key) = key {
                    unstable.insert((key.topic.as_str(), key.partition));
                }
            }
        }
        let fetched = |committed: Option<&Committed>, topic: &str, partition: i32| {
            if unstable.contains(&(topic, partition)) {
                return FetchedPartition::none(partition, error::UNSTABLE_OFFSET_COMMIT);
            }
            committed.map_or_else(
                || FetchedPartition::none(partition, error::NONE),
                |committed| FetchedPartition {
                    partition,
                    offset: committed.offset,
                    epoch: committed.epoch,
                    metadata: committed.metadata.clone(),
                    error: error::NONE,
                },
            )
        };
        let Some(topics) = &asked.topics else {
            let mut all: Vec<(String, Vec<FetchedPartition>)> = Vec::new();
            for (key, committed) in self.store.offsets(asked.group) {
                let partition = fetched(Some(committed), &key.topic, key.partition);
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
            fetched(self.store.offset(&key), topic, partition)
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
    /// then the group once it has nothing left, as Kafka does. A transaction's
    /// mark expires as long after it.
    pub fn sweep(&mut self, wall: i64) {
        let millis = |kept: Duration| i64::try_from(kept.as_millis()).unwrap_or(i64::MAX);
        let retention = millis(self.limits.offsets_retention);
        let mut gone = Vec::new();
        for (name, group) in &self.groups {
            let since = if group.is_empty() {
                Some(*self.empty.entry(name.clone()).or_insert(wall))
            } else {
                self.empty.remove(name);
                None
            };
            let due = |value: &Value| match value {
                Value::Offset(committed) => {
                    since.map(|since| since.max(committed.time).saturating_add(retention))
                }
                Value::Pending(pending) => {
                    Some((pending.offset.time).saturating_add(millis(PENDING)))
                }
                Value::Mark(mark) => Some(mark.time.saturating_add(retention)),
                Value::Group(_) => None,
            };
            let expired: Vec<Key> = (self.store.facts(name))
                .filter(|(_, value)| due(value).is_some_and(|due| due <= wall))
                .map(|(key, _)| key.clone())
                .collect();
            for key in &expired {
                self.store.delete(key);
            }
            if since.is_some() && self.store.facts(name).next().is_none() {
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
