//! One partition's journal from the persisted IDs that bind it.

use super::limits::{Settings, Shape};
use super::{Expansion, JournalConfig, PartitionJournal};
use crate::{ActorSettings, CheckedConfig, StartupError};
use ozzy_config::{LogExpansion, PartitionPlacement};
use ozzy_journal_segment::GroupIdentity;
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, StoreId, VolumeId};
use ozzy_replication::{ConfigurationRecord, ConfiguredVoter, Digest, local};
use std::collections::BTreeMap;
use uuid::Uuid;

/// Where this broker keeps its copy.
pub(crate) struct Store {
    pub(crate) broker: Uuid,
    pub(crate) volume: Uuid,
    pub(crate) id: Uuid,
    pub(crate) generation: u64,
}

/// What a partition's journal is built from, whether the deployment names
/// its topic or the brokers created it.
pub(crate) struct Binding<'a> {
    pub(crate) placement: &'a PartitionPlacement,
    pub(crate) shape: Shape,
    pub(crate) group: GroupId,
    pub(crate) incarnation: Uuid,
    pub(crate) config_epoch: u64,
    pub(crate) store: Store,
    /// The brokers that hold a copy: one, or three.
    pub(crate) members: &'a [Uuid],
    /// The single broker's group this one came from, if any.
    pub(crate) expansion: Option<LogExpansion>,
}

impl Binding<'_> {
    /// This broker's journal of the partition: local for one member,
    /// replicated for three.
    pub(crate) fn journal(
        &self,
        checked: &CheckedConfig,
        principals: &BTreeMap<Uuid, Digest>,
    ) -> Result<PartitionJournal, StartupError> {
        let placement = self.placement;
        let settings = Settings::new(&checked.deployment, &checked.plan, placement, self.shape)?;
        if !settings.deduplication_fits(placement) {
            return Err(self.error("deduplication max_bytes cannot hold max_entries"));
        }
        let identity = GroupIdentity {
            group_id: self.group,
            replica_node_id: NodeId::from_bytes(*self.store.broker.as_bytes()),
            volume_id: VolumeId::from_bytes(*self.store.volume.as_bytes()),
            store_id: StoreId::from_bytes(*self.store.id.as_bytes()),
            store_generation: self.store.generation,
        };
        let config = match self.members {
            [_] => {
                let configuration = self.local(principals)?;
                JournalConfig::Local(settings.config(placement, identity, configuration))
            }
            [first, second, third] => {
                let configuration = self.replicated(principals, [first, second, third])?;
                JournalConfig::Replicated(settings.config(placement, identity, configuration))
            }
            _ => return Err(self.error("expected one broker member or three")),
        };
        Ok(PartitionJournal {
            cluster: checked.identity.cluster,
            actors: ActorSettings::new(checked, placement, &config, self.shape.sharers)?,
            placement: placement.clone(),
            incarnation: PartitionIncarnation::from_bytes(*self.incarnation.as_bytes()),
            config,
            expansion: self.expansion(),
        })
    }

    fn local(
        &self,
        principals: &BTreeMap<Uuid, Digest>,
    ) -> Result<local::Configuration, StartupError> {
        let own = self.voter(principals, &self.store.broker)?;
        local::Configuration::new(self.group, self.config_epoch, own.node_id, own.principal)
            .map_err(|error| self.error(&error.to_string()))
    }

    /// The fixed-three voter configuration.
    fn replicated(
        &self,
        principals: &BTreeMap<Uuid, Digest>,
        members: [&Uuid; 3],
    ) -> Result<ConfigurationRecord, StartupError> {
        let [first, second, third] = members.map(|member| self.voter(principals, member));
        ConfigurationRecord::new(self.group, self.config_epoch, [first?, second?, third?])
            .map_err(|error| self.error(&error.to_string()))
    }

    fn voter(
        &self,
        principals: &BTreeMap<Uuid, Digest>,
        broker: &Uuid,
    ) -> Result<ConfiguredVoter, StartupError> {
        let principal = principals.get(broker).copied();
        Ok(ConfiguredVoter {
            node_id: NodeId::from_bytes(*broker.as_bytes()),
            principal: principal.ok_or_else(|| self.error("missing broker principal"))?,
        })
    }

    /// The expansion the group came from, with the view its source leads
    /// first. A group of one broker has none.
    fn expansion(&self) -> Option<Expansion> {
        let LogExpansion { source, newcomer } = self.expansion?;
        if self.members.len() == 1 {
            return None;
        }
        let view = self.members.iter().position(|member| *member == source)?;
        Some(Expansion {
            source: NodeId::from_bytes(*source.as_bytes()),
            view: view as u64,
            newcomer,
        })
    }

    fn error(&self, reason: &str) -> StartupError {
        StartupError::Runtime(format!("partition {}: {reason}", self.placement))
    }
}
