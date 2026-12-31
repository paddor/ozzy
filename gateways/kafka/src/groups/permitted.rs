//! A gateway's groups as one client may use them. A group the client has no
//! right on is refused whether or not it exists. Offsets need the right to
//! read their topic too, as reading its records does.

use super::Groups;
use crate::api::error::{
    GROUP_AUTHORIZATION_FAILED, NONE, TOPIC_AUTHORIZATION_FAILED,
    TRANSACTIONAL_ID_AUTHORIZATION_FAILED, UNKNOWN_SERVER_ERROR,
};
use crate::coordinator::{Client, Described, Listed};
use crate::deleting::OffsetDelete;
use crate::listing::List;
use crate::membership::{
    GROUP_KEY, Heartbeat, Join, JoinAnswer, Leave, Left, Sync, SyncAnswer, TRANSACTION_KEY,
};
use crate::offsets::{Commit, FetchGroup, FetchedGroup, FetchedPartition};
use crate::rights::Rights;
use crate::transactions::{Transactions, allowed};
use ozzy::NodeId;
use ozzy_proto::access::TopicRight;
use tokio::time::Instant;

/// The groups of a gateway for a client with some rights.
#[derive(Debug)]
pub struct Permitted<'g> {
    groups: &'g Groups,
    /// Without a transactions topic, none.
    transactions: Option<&'g Transactions>,
    rights: Rights,
}

/// Topics and what a request names of each.
type Named<'a, T> = Vec<(&'a str, Vec<T>)>;

impl<'g> Permitted<'g> {
    /// `groups` and `transactions` for a client with `rights`.
    pub const fn new(
        groups: &'g Groups,
        transactions: Option<&'g Transactions>,
        rights: Rights,
    ) -> Self {
        Self {
            groups,
            transactions,
            rights,
        }
    }

    /// The transactions, and what the client may do.
    pub const fn transactions(&self) -> (Option<&'g Transactions>, &Rights) {
        (self.transactions, &self.rights)
    }

    /// Refuses `group` unless the client may use it.
    fn check(&self, group: &str) -> Result<(), i16> {
        let allowed = self.rights.uses(group);
        allowed.then_some(()).ok_or(GROUP_AUTHORIZATION_FAILED)
    }

    /// The broker whose gateway coordinates the group or the transactional ID
    /// `key`, by `deadline`.
    pub async fn coordinator(
        &self,
        key_type: i8,
        key: &str,
        deadline: Instant,
    ) -> Result<NodeId, i16> {
        if key_type != GROUP_KEY {
            let transactions = self.transactions.filter(|_| key_type == TRANSACTION_KEY);
            let transactions = transactions.ok_or(TRANSACTIONAL_ID_AUTHORIZATION_FAILED)?;
            allowed(&self.rights, key)?;
            return transactions.coordinator_by(key, deadline).await;
        }
        self.check(key)?;
        self.groups.coordinator_by(key, deadline).await
    }

    /// [`Groups::join`].
    pub async fn join(&self, join: &Join<'_>, client: Client<'_>) -> JoinAnswer {
        match self.check(join.group) {
            Ok(()) => self.groups.join(join, client).await,
            Err(code) => JoinAnswer::error(code, join.member),
        }
    }

    /// [`Groups::sync`].
    pub async fn sync(&self, sync: &Sync<'_>) -> SyncAnswer {
        match self.check(sync.group) {
            Ok(()) => self.groups.sync(sync).await,
            Err(code) => SyncAnswer::error(code),
        }
    }

    /// [`Groups::heartbeat`].
    pub fn heartbeat(&self, beat: &Heartbeat<'_>) -> i16 {
        match self.check(beat.group) {
            Ok(()) => self.groups.heartbeat(beat),
            Err(code) => code,
        }
    }

    /// [`Groups::leave`].
    pub fn leave(&self, leave: &Leave<'_>) -> Vec<Left> {
        match self.check(leave.group) {
            Ok(()) => self.groups.leave(leave),
            Err(code) => leave.refused(code),
        }
    }

    /// [`Self::commit`] in a transaction of `id`.
    pub async fn commit_transactional(&self, id: &str, commit: &Commit<'_>) -> Vec<i16> {
        if let Err(code) = allowed(&self.rights, id) {
            return vec![code; commit.topics.iter().map(|(_, given)| given.len()).sum()];
        }
        self.commit(commit).await
    }

    /// [`Groups::commit`].
    pub async fn commit(&self, commit: &Commit<'_>) -> Vec<i16> {
        if let Err(code) = self.check(commit.group) {
            return vec![code; commit.topics.iter().map(|(_, given)| given.len()).sum()];
        }
        let readable = Commit {
            topics: self.readable(&commit.topics),
            ..commit.clone()
        };
        let codes = self.groups.commit(&readable).await;
        self.merged(&commit.topics, codes)
    }

    /// [`Groups::fetch`].
    pub fn fetch(&self, asked: &[FetchGroup<'_>]) -> Vec<FetchedGroup> {
        let one = |asked: &FetchGroup<'_>| {
            if let Err(code) = self.check(asked.group) {
                return asked.refused(code);
            }
            let mut fetched = self.groups.fetch(asked);
            let readable = |name: &str| self.rights.allows(TopicRight::Read, name);
            if asked.topics.is_none() {
                fetched.topics.retain(|(name, _)| readable(name));
            }
            for (_, partitions) in fetched
                .topics
                .iter_mut()
                .filter(|(name, _)| !readable(name))
            {
                for partition in partitions {
                    *partition =
                        FetchedPartition::none(partition.partition, TOPIC_AUTHORIZATION_FAILED);
                }
            }
            fetched
        };
        asked.iter().map(one).collect()
    }

    /// [`Groups::describe`].
    pub fn describe<'a>(&self, names: &[&'a str]) -> Vec<(&'a str, i16, Described)> {
        let one = |name: &&'a str| {
            let described = self.check(name).and_then(|()| self.groups.describe(name));
            match described {
                Ok(described) => (*name, NONE, described),
                Err(code) => (*name, code, Described::dead()),
            }
        };
        names.iter().map(one).collect()
    }

    /// [`Groups::list`], without the groups the client may not use.
    pub fn list(&self, asked: &List<'_>) -> (i16, Vec<Listed>) {
        let (error, mut listed) = self.groups.list(asked);
        listed.retain(|group| self.rights.uses(&group.group));
        (error, listed)
    }

    /// [`Groups::delete`].
    pub async fn delete<'a>(&self, names: &[&'a str]) -> Vec<(&'a str, i16)> {
        let allowed = names.iter().copied().filter(|name| self.rights.uses(name));
        let allowed: Vec<&str> = allowed.collect();
        let mut deleted = self.groups.delete(&allowed).await.into_iter();
        let one = |name: &&'a str| match self.check(name) {
            Ok(()) => deleted.next().unwrap_or((*name, UNKNOWN_SERVER_ERROR)),
            Err(code) => (*name, code),
        };
        names.iter().map(one).collect()
    }

    /// [`Groups::delete_offsets`].
    pub async fn delete_offsets(&self, asked: &OffsetDelete<'_>) -> (i16, Vec<i16>) {
        if let Err(code) = self.check(asked.group) {
            return (code, Vec::new());
        }
        let readable = OffsetDelete {
            group: asked.group,
            topics: self.readable(&asked.topics),
        };
        let (error, codes) = self.groups.delete_offsets(&readable).await;
        if error == NONE {
            (NONE, self.merged(&asked.topics, codes))
        } else {
            (error, codes)
        }
    }

    /// The topics of `asked` that the client may read.
    fn readable<'a, T: Clone>(&self, asked: &Named<'a, T>) -> Named<'a, T> {
        let readable = |(name, _): &&(&str, Vec<T>)| self.rights.allows(TopicRight::Read, name);
        asked.iter().filter(readable).cloned().collect()
    }

    /// One code for each partition of `asked`: those of the topics the
    /// client may read from `codes`, in order.
    fn merged<T>(&self, asked: &Named<'_, T>, codes: Vec<i16>) -> Vec<i16> {
        let mut codes = codes.into_iter();
        let mut merged = Vec::new();
        for (name, partitions) in asked {
            let allowed = self.rights.allows(TopicRight::Read, name);
            merged.extend(partitions.iter().map(|_| {
                if allowed {
                    codes.next().unwrap_or(UNKNOWN_SERVER_ERROR)
                } else {
                    TOPIC_AUTHORIZATION_FAILED
                }
            }));
        }
        merged
    }
}
