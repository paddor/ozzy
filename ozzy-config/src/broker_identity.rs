use crate::{
    ConfigError, DeploymentIdentity, ValidatedDeployment, invalid,
    validate::{optional_id, require},
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// Broker-local storage bindings. Provision once and retain separately from the
/// shared deployment identity. Normal startup must not discover replacement IDs
/// from whichever directory happens to be present at the configured location.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BrokerIdentity {
    /// Persistent cluster namespace.
    pub cluster: Uuid,
    /// Persistent local broker ID.
    pub broker: Uuid,
    /// Physical volume IDs by configured device name.
    pub volumes: BTreeMap<String, Uuid>,
    /// Local partition-store bindings in numeric partition order.
    pub topics: BTreeMap<String, Vec<PartitionStore>>,
}

/// Expected local copy of a shared partition. Moving it between application
/// shards keeps these IDs. Moving storage requires explicit verified relocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionStore {
    /// Zero-based topic partition number.
    pub partition: u32,
    /// Persistent partition replication-group ID.
    pub group: Uuid,
    /// Persistent containing volume ID.
    pub volume: Uuid,
    /// Persistent local journal-store ID.
    pub store: Uuid,
    /// Store incarnation fenced against obsolete physical work.
    pub generation: u64,
}

/// Identity placed on the provisioned device itself. Checking this independently
/// of partition files prevents a missing mount from becoming an empty store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeIdentity {
    /// Persistent cluster namespace.
    pub cluster: Uuid,
    /// Persistent owning broker ID.
    pub broker: Uuid,
    /// Persistent physical volume ID.
    pub volume: Uuid,
}

impl VolumeIdentity {
    /// Encode a checksummed persistent volume identity.
    pub fn encode(&self) -> Result<String, ConfigError> {
        crate::record::encode("volume", self)
    }

    /// Check integrity and parse a persistent volume identity.
    pub fn decode(input: &str) -> Result<Self, ConfigError> {
        crate::record::decode("volume", input)
    }
}

impl BrokerIdentity {
    /// Expected device marker, derived from established local bindings.
    pub fn volume(&self, device: &str) -> Option<VolumeIdentity> {
        self.volumes.get(device).map(|volume| VolumeIdentity {
            cluster: self.cluster,
            broker: self.broker,
            volume: *volume,
        })
    }

    /// Bind `devices` to new volumes with new stores. Their old disks are
    /// foreign from then on, should one come back with votes it forgot.
    pub fn renew_volumes(&mut self, devices: &[String], mut next_id: impl FnMut() -> Uuid) {
        for (name, volume) in &mut self.volumes {
            if !devices.contains(name) {
                continue;
            }
            let lost = std::mem::replace(volume, next_id());
            let stores = self.topics.values_mut().flatten();
            for store in stores.filter(|store| store.volume == lost) {
                store.volume = *volume;
                store.store = next_id();
            }
        }
    }

    /// Integrity detects corruption, not an administrator changing authority.
    pub fn encode(&self) -> Result<String, ConfigError> {
        crate::record::encode("broker", self)
    }
    /// Validate the decoded record against deployment and shared identity next.
    pub fn decode(input: &str) -> Result<Self, ConfigError> {
        crate::record::decode("broker", input)
    }
}

impl ValidatedDeployment {
    /// Explicit storage identity provisioning, before formatting any journals.
    /// A failed initialization never authorizes a second ID source on restart.
    pub fn initialize_broker_identity(
        &self,
        shared: &DeploymentIdentity,
        broker: &str,
        mut next_id: impl FnMut() -> Uuid,
    ) -> Result<BrokerIdentity, ConfigError> {
        self.check_identity(shared)?;
        let configured = self
            .deployment
            .brokers
            .get(broker)
            .ok_or_else(|| invalid("broker", "unknown broker"))?;
        let volumes: BTreeMap<_, _> = configured
            .devices
            .keys()
            .map(|name| (name.clone(), next_id()))
            .collect();
        let mut topics = BTreeMap::<String, Vec<PartitionStore>>::new();
        for placement in self.partition_placements(broker)? {
            let group = shared
                .partition(&placement.topic, placement.partition)?
                .group;
            let volume = *volumes
                .get(&placement.device)
                .ok_or_else(|| invalid(&placement.device, "unknown device"))?;
            topics
                .entry(placement.topic)
                .or_default()
                .push(PartitionStore {
                    partition: placement.partition,
                    group,
                    volume,
                    store: next_id(),
                    generation: 1,
                });
        }
        let identity = BrokerIdentity {
            cluster: shared.cluster,
            broker: shared.broker_id(broker)?,
            volumes,
            topics,
        };
        self.check_broker_identity(shared, broker, &identity)?;
        Ok(identity)
    }

    /// Validate bindings without touching storage. Reject missing volumes,
    /// changed group/partition mapping and another broker's local identities.
    pub fn check_broker_identity(
        &self,
        shared: &DeploymentIdentity,
        broker: &str,
        identity: &BrokerIdentity,
    ) -> Result<(), ConfigError> {
        self.check_identity(shared)?;
        let configured = self
            .deployment
            .brokers
            .get(broker)
            .ok_or_else(|| invalid("broker", "unknown broker"))?;
        let path = "broker_identity";
        require(
            identity.cluster == shared.cluster
                && Some(&identity.broker) == shared.brokers.get(broker)
                && identity.volumes.len() == configured.devices.len()
                && identity.topics.len() == shared.topics.len(),
            path,
            "wrong broker, cluster or storage metadata set",
        )?;
        let mut used = shared_ids(shared);
        for name in configured.devices.keys() {
            let id = identity
                .volumes
                .get(name)
                .ok_or_else(|| invalid(path, "missing device volume identity"))?;
            optional_id(Some(*id), &mut used, path)?;
        }
        for (name, topic) in &shared.topics {
            let stores = identity
                .topics
                .get(name)
                .ok_or_else(|| invalid(path, "missing topic storage bindings"))?;
            require(
                stores.len() == topic.partitions.len(),
                path,
                "partition storage binding count changed",
            )?;
            for (store, partition) in stores.iter().zip(&topic.partitions) {
                require(
                    store.partition == partition.partition
                        && store.group == partition.group
                        && store.generation > 0,
                    path,
                    "wrong partition storage binding or zero store generation",
                )?;
                optional_id(Some(store.store), &mut used, path)?;
            }
        }
        for placement in self.partition_placements(broker)? {
            let stored = identity.store(&placement.topic, placement.partition)?;
            require(
                identity.volumes.get(&placement.device) == Some(&stored.volume),
                path,
                "partition moved to another volume without explicit storage relocation",
            )?;
        }
        Ok(())
    }
}

fn shared_ids(identity: &DeploymentIdentity) -> BTreeSet<Uuid> {
    let mut used = BTreeSet::from([identity.cluster]);
    used.extend(identity.brokers.values().copied());
    for topic in identity.topics.values() {
        used.insert(topic.id);
        for partition in &topic.partitions {
            used.extend([partition.group, partition.incarnation]);
        }
    }
    used
}
