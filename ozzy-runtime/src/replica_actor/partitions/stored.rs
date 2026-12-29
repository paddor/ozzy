//! What one partition stores, for the check that reads it again.

use super::{PartitionActor, PartitionActors};
use crate::replica_journal::{JournalCompletion, ReplicaJournal, StorageCheck, SubmitError};
use ozzy_proto::GroupId;

/// The journal of one partition, whoever leads it.
#[derive(Debug)]
pub struct Stored<'a> {
    /// What the log calls the partition.
    pub name: &'a str,
    /// Whether no other broker has a copy.
    pub only_copy: bool,
    journal: &'a mut ReplicaJournal,
}

impl<'a> Stored<'a> {
    /// What the partition of `group` stores. `None` if `actors` do not have it,
    /// or while it recovers, which reads all of its store anyway.
    pub fn of(actors: &'a mut PartitionActors, group: GroupId) -> Option<Self> {
        let slot = &mut actors.slots[*actors.index.get(&group)?];
        let only_copy = matches!(slot.actor, PartitionActor::Local(_));
        let (_, journal) = slot.actor.read_access()?;
        Some(Self {
            name: slot.name.as_deref().unwrap_or("?"),
            only_copy,
            journal,
        })
    }

    /// Start one step of the check: see [`ReplicaJournal::check_storage`].
    pub fn check(
        &mut self,
        after: Option<u64>,
        bytes: u64,
    ) -> Result<JournalCompletion<StorageCheck>, SubmitError> {
        self.journal.check_storage(after, bytes)
    }
}
