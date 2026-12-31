//! The partitions one shard hosts, configured ones and runtime logs alike,
//! and the services each one gets. A partition gets its client services
//! the same way at start, after a recovery, and when it joins a running
//! shard.

use super::{Bootstrap, Config, failure};
use crate::{PartitionJournal, StartupError};
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation};
use ozzy_runtime::{
    frontend::{Links, ShardGrants},
    log::LogPort,
    replica_actor::{
        GroupCoordinator, LogLane, NativeIntake, PartitionActors, SharedReaderConfig, TopicTopology,
    },
};
use std::{collections::BTreeMap, sync::Arc};

/// Who reaches a partition.
#[derive(Debug, Clone)]
pub(super) enum Reach {
    /// SDK clients: the partition has an intake, readers, a group
    /// coordinator, and a route the frontend publishes. Its coordinator
    /// works with the shape of its topic.
    Clients(Arc<TopicTopology>),
    /// Only the embedder, through the partition's log handle.
    Embedder,
}

/// What clients reach one partition through: its intake and its group
/// coordinator, built on the actor's proposal lanes. Its readers are made
/// when the services are installed.
pub(super) struct ClientServices {
    pub(super) group: GroupId,
    pub(super) partition: PartitionIncarnation,
    pub(super) native: NativeIntake,
    pub(super) coordinator: GroupCoordinator,
}

impl ClientServices {
    /// Attach the intake, the coordinator, and the readers to the
    /// partition's actor in `actors`, on the frontend's `links`.
    pub(super) fn install(
        self,
        actors: &mut PartitionActors,
        config: &Config,
        links: &Links,
        grants: Option<ShardGrants>,
    ) -> Result<(), StartupError> {
        actors
            .install_native(self.native, links.clone())
            .map_err(failure)?;
        actors
            .install_coordinator(self.coordinator, links.clone())
            .map_err(failure)?;
        actors
            .install_readers(
                self.group,
                SharedReaderConfig {
                    partition: self.partition,
                    limits: config.limits,
                    subscriptions: config.clients.maximum,
                },
                links.clone(),
                grants,
            )
            .map_err(failure)
    }
}

/// The services of a partition opened at start, held until the frontend
/// binding arrives.
pub(super) struct Waiting {
    pub(super) group: GroupId,
    /// Absent while the copy recovers.
    pub(super) clients: Option<ClientServices>,
    pub(super) port: LogPort,
    /// Absent while the copy recovers.
    pub(super) lane: Option<LogLane>,
}

/// One partition on the shard.
pub(super) struct Partition {
    pub(super) group: GroupId,
    pub(super) incarnation: PartitionIncarnation,
    pub(super) reach: Reach,
    /// The broker that led it when it was new, and leads it by default. It
    /// takes turns by partition, so all brokers lead equally many that way.
    pub(super) first_leader: NodeId,
    /// The proposal that creates the partition. Absent while the copy
    /// recovers.
    pub(super) bootstrap: Option<Bootstrap>,
    /// The plan a copy that recovers builds its services from once it
    /// rejoined. Absent from then on, and for a copy that votes.
    pub(super) recovery: Option<PartitionJournal>,
    pub(super) waiting: Option<Waiting>,
}

impl Partition {
    /// The catalog gave the partition another policy, which `plan` has, or its
    /// topic more partitions, which `topology` has.
    pub(super) fn change(&mut self, plan: PartitionJournal, topology: Arc<TopicTopology>) {
        self.reach = Reach::Clients(topology);
        if let Some(bootstrap) = &mut self.bootstrap {
            bootstrap.change(plan);
        } else {
            // The copy proposes from its plan once it rejoined.
            self.recovery = Some(plan);
        }
    }
}

/// The shard's partitions, in the order they joined it.
pub(super) struct Partitions {
    entries: Vec<Partition>,
    indices: BTreeMap<GroupId, usize>,
}

impl Partitions {
    pub(super) fn new(entries: Vec<Partition>) -> Self {
        let indices = entries
            .iter()
            .enumerate()
            .map(|(index, partition)| (partition.group, index))
            .collect();
        Self { entries, indices }
    }

    pub(super) const fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn get(&self, index: usize) -> Option<&Partition> {
        self.entries.get(index)
    }

    /// The partition of `group`.
    pub(super) fn of(&self, group: GroupId) -> Option<&Partition> {
        self.entries.get(*self.indices.get(&group)?)
    }

    /// The partition of `group`.
    pub(super) fn of_mut(&mut self, group: GroupId) -> Option<&mut Partition> {
        self.entries.get_mut(*self.indices.get(&group)?)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Partition> {
        self.entries.iter()
    }

    /// Whether every copy votes: none recovers.
    pub(super) fn voting(&self) -> bool {
        let mut copies = self.entries.iter();
        copies.all(|partition| partition.bootstrap.is_some())
    }

    /// The group and incarnation of every partition clients reach, in
    /// shard order.
    pub(super) fn reached_by_clients(
        &self,
    ) -> impl Iterator<Item = (GroupId, PartitionIncarnation)> + '_ {
        self.entries
            .iter()
            .filter(|partition| matches!(partition.reach, Reach::Clients(_)))
            .map(|partition| (partition.group, partition.incarnation))
    }

    /// Add a partition after the shard's last one.
    pub(super) fn push(&mut self, partition: Partition) {
        self.indices.insert(partition.group, self.entries.len());
        self.entries.push(partition);
    }

    /// Take the partition of `group` out. Later partitions move up.
    pub(super) fn remove(&mut self, group: GroupId) -> Option<Partition> {
        let index = self.indices.remove(&group)?;
        for later in self.indices.values_mut() {
            if *later > index {
                *later -= 1;
            }
        }
        Some(self.entries.remove(index))
    }

    /// The services that waited for the frontend binding, in shard order.
    pub(super) fn take_waiting(&mut self) -> Vec<Waiting> {
        self.entries
            .iter_mut()
            .filter_map(|partition| partition.waiting.take())
            .collect()
    }
}
