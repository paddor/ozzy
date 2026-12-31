//! The gateway's consumer groups, kept in the groups topic.
//!
//! Each partition of the groups topic holds the groups that hash to it.
//! The gateway beside a partition's leader coordinates those groups: it
//! reads the partition into a [`Coordinator`], as [`crate::leading`] says, then
//! answers their requests and writes their generations and offsets back.
//! When its broker loses the lead it drops the partition's groups, and
//! their waiting requests learn that this gateway no longer coordinates.
//!
//! One owner on a thread of its own holds all of it.
//! It never waits for a record to be sent: records queue, and one waiting
//! for room holds up only the records behind it. Connection workers send
//! their group requests to the owner: see [`asking`] and [`answering`].

pub mod answering;
pub mod asking;
pub mod permitted;
pub mod record;

use crate::api::error;
use crate::coordinator::{Client, Committing, Coordinator, Described, Limits, Listed};
use crate::deleting::OffsetDelete;
use crate::leading::{Keeping, Kept, Leading, Record, wall};
use crate::listing::List;
use crate::membership::{Heartbeat, Join, JoinAnswer, Leave, Left, Sync, SyncAnswer};
use crate::offsets::{Commit, FetchGroup, FetchedGroup};
use crate::writing::Outgoing;
use ozzy::{BrokerLinks, NodeId};
use std::convert::Infallible;
use tokio::time::Instant;

/// The topic that holds Kafka groups. Every gateway uses the same.
pub const NAME: &str = ozzy_proto::access::KAFKA_GROUPS_TOPIC;

/// The consumer groups of one gateway.
#[derive(Debug)]
pub struct Groups {
    limits: Limits,
    pub(crate) leading: Leading<Coordinator>,
}

impl Groups {
    /// The groups beside broker `local`, kept as `keeping` says within `limits`.
    /// Nothing is served until [`Self::run`] runs.
    pub fn new(links: BrokerLinks, local: NodeId, limits: Limits, keeping: Keeping) -> Self {
        let leading = Leading::new(links, local, NAME, keeping);
        Self { limits, leading }
    }

    /// The broker beside whose gateway group `group` is coordinated, or the
    /// Kafka code why none is known by `deadline`.
    pub async fn coordinator_by(&self, group: &str, deadline: Instant) -> Result<NodeId, i16> {
        self.leading.coordinator_by(group, deadline).await
    }

    /// Run `apply` on the coordinator of `group`, if this gateway is it.
    fn with<T>(
        &self,
        group: &str,
        apply: impl FnOnce(&mut Coordinator, Instant) -> T,
    ) -> Result<T, i16> {
        let now = Instant::now();
        (self.leading).with(group, |coordinator| apply(coordinator, now))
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
        left.unwrap_or_else(|code| leave.refused(code))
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

    /// Answer an `OffsetFetch` for one group. If this gateway cannot answer
    /// for the group, it gets the code, and so does each partition asked for.
    pub fn fetch(&self, asked: &FetchGroup<'_>) -> FetchedGroup {
        match self.with(asked.group, |coordinator, _| coordinator.fetch(asked)) {
            Ok(topics) => FetchedGroup {
                group: asked.group.to_owned(),
                error: error::NONE,
                topics,
            },
            Err(code) => asked.refused(code),
        }
    }

    /// Answer a `DescribeGroups` for one group, or the code why not.
    pub fn describe(&self, name: &str) -> Result<Described, i16> {
        let described = self.with(name, |coordinator, _| coordinator.describe(name))?;
        described.ok_or(error::GROUP_ID_NOT_FOUND)
    }

    /// Answer a `ListGroups`: the groups of the partitions this gateway's
    /// broker leads, or error 14 while one of them loads.
    pub fn list(&self, asked: &List<'_>) -> (i16, Vec<Listed>) {
        let mut listed = Vec::new();
        let loaded = self.leading.each(|_, _, coordinator| {
            listed.extend(coordinator.list().filter(|group| asked.admits(group)));
        });
        if loaded {
            (error::NONE, listed)
        } else {
            (error::COORDINATOR_LOAD_IN_PROGRESS, Vec::new())
        }
    }

    /// Keep the groups until the future is dropped.
    pub async fn run(&self) -> Infallible {
        self.leading.run(|| Coordinator::new(self.limits)).await
    }
}

impl Kept for Coordinator {
    fn load(&mut self, now: Instant, read: &Record<'_>) {
        match record::read(read.parts) {
            Ok(Some(said)) => self.load(now, said, read.offset, read.bytes()),
            Ok(None) => self.skip(read.bytes()),
            Err(_) => {
                eprintln!(
                    "ozzy-kafka: topic {} offset {}: damaged record skipped",
                    NAME, read.offset
                );
                self.skip(read.bytes());
            }
        }
    }

    /// The coordinator knows what it wrote itself. Others write marks.
    fn follow(&mut self, now: Instant, read: &Record<'_>) {
        if record::marks(read.parts) {
            Kept::load(self, now, read);
        }
    }

    fn take_writes(&mut self) -> Vec<Outgoing> {
        self.take_writes()
    }

    fn written(&mut self, now: Instant, id: u64, offset: Option<u64>) {
        self.written(now, id, offset);
    }

    fn deadline(&self) -> Option<Instant> {
        self.deadline()
    }

    fn tick(&mut self, now: Instant) {
        self.tick(now);
    }

    fn sweep(&mut self, wall: i64) {
        self.sweep(wall);
    }
}

/// The codes of `committing`, `count` of them, once its writes are
/// answered: error 16 for each if the coordinator went first.
async fn settled(committing: Committing, count: usize) -> Vec<i16> {
    committing
        .wait(|| vec![error::NOT_COORDINATOR; count])
        .await
}

#[cfg(test)]
mod tests;
