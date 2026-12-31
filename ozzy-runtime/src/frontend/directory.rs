//! What clients look up on one dispatcher: topic metadata and each
//! partition's current leader. A shard installs and withdraws one partition
//! at a time, together with its route to that shard.

use super::{CatalogError, Placement, RouteState, RoutingTable, TopicCatalog, WatchError};
use super::{WatchRegistry, port::InstallError};
use ozzy_proto::{GroupId, PartitionIncarnation, directory::TopicPage};

/// Reserve of a control reply beside its topic or snapshot metadata.
pub(super) const REPLY_RESERVE: usize = 80;

/// The dispatcher's topic catalog and partition watch registry.
#[derive(Debug, Default)]
pub(super) struct Directory {
    pub(super) watches: Option<WatchRegistry>,
    pub(super) catalog: Option<TopicCatalog>,
    /// Largest topic metadata of one partition that fits a control reply.
    /// Set with the catalog.
    pub(super) page_bytes: usize,
}

impl Directory {
    /// The topic of the partition `group`, when clients reach it.
    pub(super) fn topic(&self, group: ozzy_proto::GroupId) -> Option<&str> {
        self.catalog.as_ref()?.topic(group)
    }

    /// Make one partition reachable by clients: route it to `shard`, list
    /// it in its topic, and hold `route` as its first observation. `page`
    /// carries the topic header and this partition alone. Its topic is
    /// served once every partition is installed. If it had fewer before,
    /// clients that watch those are told the new count. A refusal changes
    /// nothing.
    pub(super) fn install(
        &mut self,
        routes: &mut RoutingTable,
        shard: u32,
        page: &TopicPage,
        route: &RouteState,
    ) -> Result<(), InstallError> {
        let (Some(catalog), Some(watches)) = (&mut self.catalog, &mut self.watches) else {
            return Err(InstallError::Destination);
        };
        let [partition] = page.partitions.as_slice() else {
            return Err(InstallError::Conflict);
        };
        if partition.group != route.group
            || partition.incarnation != route.partition
            || partition.config_epoch != route.config_epoch
            || partition.members.as_slice() != &*route.members
        {
            return Err(InstallError::Conflict);
        }
        if page
            .metadata_bytes()
            .ok()
            .is_none_or(|bytes| bytes > self.page_bytes)
        {
            return Err(InstallError::Size);
        }
        if routes.full() {
            return Err(InstallError::Full);
        }
        let placement = Placement {
            group: route.group,
            partition: route.partition,
            shard,
        };
        routes
            .insert(placement)
            .map_err(|_| InstallError::Conflict)?;
        if let Err(error) = watches.insert(route.clone()) {
            routes.remove(route.group);
            return Err(match error {
                WatchError::Full => InstallError::Full,
                _ => InstallError::Conflict,
            });
        }
        match catalog.insert(page) {
            Ok(false) => {}
            Ok(true) => watches.repeat(|group| catalog.topic(group) == Some(&*page.name)),
            Err(error) => {
                watches.remove(route.group);
                routes.remove(route.group);
                return Err(match error {
                    CatalogError::Full => InstallError::Full,
                    _ => InstallError::Conflict,
                });
            }
        }
        Ok(())
    }

    /// Take one of `shard`'s partitions away from clients: its route, its
    /// topic entry, and its watches. Watching clients are told to resync.
    pub(super) fn withdraw(
        &mut self,
        routes: &mut RoutingTable,
        shard: u32,
        group: GroupId,
        partition: PartitionIncarnation,
    ) -> Result<(), InstallError> {
        if routes
            .partitions
            .get(&group)
            .is_none_or(|placement| placement.shard != shard || placement.partition != partition)
        {
            return Err(InstallError::Destination);
        }
        routes.remove(group);
        if let Some(catalog) = &mut self.catalog {
            catalog.remove(group);
        }
        if let Some(watches) = &mut self.watches {
            watches.remove(group);
        }
        Ok(())
    }
}
