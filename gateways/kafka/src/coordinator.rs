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

use crate::api::error;
use crate::membership::{Heartbeat, Join, JoinAnswer, Leave, Left, Sync, SyncAnswer};
use bytes::Bytes;
use group::Group;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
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
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            min_session: Duration::from_secs(6),
            max_session: Duration::from_mins(30),
            initial_delay: Duration::from_secs(3),
            members: 1000,
            groups: 65_536,
        }
    }
}

/// The answer to a `JoinGroup`, now or once the rebalance completes.
#[derive(Debug)]
pub enum Joined {
    /// Answered at once.
    Now(JoinAnswer),
    /// Answered when the group's generation completes.
    Held(oneshot::Receiver<JoinAnswer>),
}

/// The answer to a `SyncGroup`, now or once the leader's assignment is
/// stored.
#[derive(Debug)]
pub enum Synced {
    /// Answered at once.
    Now(SyncAnswer),
    /// Answered when the assignment is stored.
    Held(oneshot::Receiver<SyncAnswer>),
}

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

/// A group as the groups topic keeps it: its last completed generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Image {
    /// The group's name.
    pub group: String,
    /// The generation.
    pub generation: i32,
    /// The group's kind.
    pub protocol_type: Option<String>,
    /// The generation's protocol.
    pub protocol: Option<String>,
    /// The leader's member ID.
    pub leader: Option<String>,
    /// The generation's members, in join order.
    pub members: Vec<ImageMember>,
}

/// One member of a stored generation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageMember {
    /// The member's ID.
    pub member: String,
    /// Its instance ID, if static.
    pub instance: Option<String>,
    /// Its client ID.
    pub client: String,
    /// Its client's address.
    pub host: String,
    /// Its session timeout.
    pub session: Duration,
    /// Its rebalance timeout.
    pub rebalance: Duration,
    /// Its metadata for the generation's protocol.
    pub subscription: Bytes,
    /// The partitions the leader gave it.
    pub assignment: Bytes,
}

/// The groups of one groups-topic partition.
#[derive(Debug)]
pub struct Coordinator {
    limits: Limits,
    groups: BTreeMap<String, Group>,
    /// Each group's next deadline.
    timers: BTreeSet<(Instant, String)>,
    /// Images to store, in the order they were made.
    images: Vec<Image>,
}

impl Coordinator {
    /// A coordinator without groups.
    pub const fn new(limits: Limits) -> Self {
        Self {
            limits,
            groups: BTreeMap::new(),
            timers: BTreeSet::new(),
            images: Vec::new(),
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
        self.settle(name);
        Some(applied)
    }

    /// Take group `name`'s image if it made one, and file its deadline.
    fn settle(&mut self, name: &str) {
        let Some(group) = self.groups.get_mut(name) else {
            return;
        };
        if let Some(image) = group.take_image(name) {
            self.images.push(image);
        }
        if let Some(due) = group.due.take() {
            self.timers.remove(&(due, name.to_owned()));
        }
        group.due = group.deadline();
        if let Some(due) = group.due {
            self.timers.insert((due, name.to_owned()));
        }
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
            if let Some(group) = self.groups.get_mut(&name) {
                group.due = None;
                group.tick(now, &self.limits);
            }
            self.settle(&name);
        }
    }

    /// The group images made since the last call, to store in order. Each
    /// is answered with [`Self::stored`].
    pub fn take_images(&mut self) -> Vec<Image> {
        std::mem::take(&mut self.images)
    }

    /// Whether `image` was stored. A stored generation's held `SyncGroup`
    /// requests are answered; a failed store fails them and rebalances.
    pub fn stored(&mut self, now: Instant, image: &Image, stored: bool) {
        self.with(&image.group, |group, limits| {
            group.stored(now, limits, image.generation, stored);
        });
    }

    /// Take a stored image as the group's state, as a coordinator does when
    /// it loads its groups. Its members get a full session from `now`.
    pub fn restore(&mut self, now: Instant, image: &Image) {
        let group = Group::restore(now, image);
        self.groups.insert(image.group.clone(), group);
        self.settle(&image.group);
    }

    /// The names of the coordinator's groups.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.groups.keys().map(String::as_str)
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
