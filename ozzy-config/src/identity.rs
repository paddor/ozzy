use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::validate::{optional_id, require};
use crate::{ConfigError, DeploymentMode, ValidatedDeployment};

/// Shared provisioning output. Persist exactly once and distribute unchanged to
/// all brokers. Decoding alone does not validate it against a deployment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeploymentIdentity {
    /// Persistent cluster namespace.
    pub cluster: Uuid,
    /// Provisioned single-broker or fixed-three mode.
    pub mode: DeploymentMode,
    /// Persistent broker IDs by configured name.
    pub brokers: BTreeMap<String, Uuid>,
    /// Independently generated persistent bindings for a trusted broker domain.
    /// These identify principals, but do not authenticate transport connections.
    pub principals: BTreeMap<String, [u8; 32]>,
    /// Persistent topic and partition identities by name.
    pub topics: BTreeMap<String, TopicIdentity>,
    /// The broker this three-broker group was expanded from, which held
    /// every record before the other two.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expanded_from: Option<Uuid>,
}

/// Persistent topic metadata, excluding local execution topology and endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicIdentity {
    /// Persistent topic ID.
    pub id: Uuid,
    /// Fixed keyed partition algorithm name.
    pub partitioner: String,
    /// Persistent seed used by SDK keyed routing.
    pub partitioner_seed: u64,
    /// Fixed first-wins window; resource limits do not change event identity.
    pub dedup_window_millis: Option<std::num::NonZeroU64>,
    /// Fixed maximum delay; the held record limit may change.
    pub delay_max_millis: Option<std::num::NonZeroU64>,
    /// Numeric partition order, never sorted by random group IDs.
    pub partitions: Vec<PartitionIdentity>,
}

/// One partition's persistent identity and ordered broker membership.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionIdentity {
    /// Zero-based topic partition number.
    pub partition: u32,
    /// Persistent partition replication-group ID.
    pub group: Uuid,
    /// Provisioned configuration epoch. Online membership changes are absent.
    pub config_epoch: u64,
    /// Partition record namespace, independent of election view.
    pub incarnation: Uuid,
    /// The brokers that hold it, in the order in which they lead its views.
    pub members: Vec<Uuid>,
}

/// What one generated ID of a deployment identity names.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Purpose<'a> {
    /// The broker of this configured name.
    Broker(&'a str),
    /// One half of the named broker's principal binding.
    Principal(&'a str, u32),
    /// The topic of this configured name.
    Topic(&'a str),
    /// The replication group of a topic's partition.
    Group(&'a str, u32),
    /// The record namespace of a topic's partition.
    Incarnation(&'a str, u32),
}

fn topic_identity(
    topic: &crate::Topic,
    id: Uuid,
    partitions: Vec<PartitionIdentity>,
) -> TopicIdentity {
    TopicIdentity {
        id,
        partitioner: "xxh3-64".to_owned(),
        partitioner_seed: topic.partitioner_seed,
        dedup_window_millis: topic
            .deduplication
            .and_then(|policy| std::num::NonZeroU64::new(policy.window_millis)),
        delay_max_millis: topic.delay_max_millis(),
        partitions,
    }
}

impl DeploymentIdentity {
    /// Encode a checksummed TOML record. Integrity detects corruption, not hostile edits.
    pub fn encode(&self) -> Result<String, ConfigError> {
        crate::record::encode("deployment", self)
    }

    /// Check integrity and parse persisted bytes. Validate against deployment next.
    pub fn decode(input: &str) -> Result<Self, ConfigError> {
        crate::record::decode("deployment", input)
    }
}

impl ValidatedDeployment {
    /// Create identities only during explicit provisioning, never normal startup.
    /// Injected identity generation makes initialization deterministic in tests.
    /// The returned document is shared by every broker, not generated per broker.
    pub fn initialize(
        &self,
        mut next_id: impl FnMut() -> Uuid,
    ) -> Result<DeploymentIdentity, ConfigError> {
        let cluster = self.deployment.cluster.id.unwrap_or_else(&mut next_id);
        self.identify(cluster, &mut |_| next_id())
    }

    /// The identity of `cluster` with every ID `id` gives for its purpose,
    /// unless the configuration fixes it.
    pub(crate) fn identify(
        &self,
        cluster: Uuid,
        id: &mut dyn FnMut(Purpose<'_>) -> Uuid,
    ) -> Result<DeploymentIdentity, ConfigError> {
        let config = &self.deployment;
        let brokers: BTreeMap<_, _> = config
            .brokers
            .iter()
            .map(|(name, broker)| {
                let broker = broker.id.unwrap_or_else(|| id(Purpose::Broker(name)));
                (name.clone(), broker)
            })
            .collect();
        let members: Vec<_> = brokers.values().copied().collect();
        let mut topics = BTreeMap::new();
        let mut ordinal = 0;
        for (name, topic) in &config.topics {
            let topic_id = topic.id.unwrap_or_else(|| id(Purpose::Topic(name)));
            let mut partitions = Vec::with_capacity(topic.partitions as usize);
            for partition in 0..topic.partitions {
                let mut ordered = members.clone();
                ordered.rotate_left(ordinal % members.len());
                partitions.push(PartitionIdentity {
                    partition,
                    group: id(Purpose::Group(name, partition)),
                    config_epoch: 1,
                    incarnation: id(Purpose::Incarnation(name, partition)),
                    members: ordered,
                });
                ordinal += 1;
            }
            topics.insert(name.clone(), topic_identity(topic, topic_id, partitions));
        }
        let principals = brokers
            .keys()
            .map(|name| {
                let mut binding = [0; 32];
                binding[..16].copy_from_slice(id(Purpose::Principal(name, 0)).as_bytes());
                binding[16..].copy_from_slice(id(Purpose::Principal(name, 1)).as_bytes());
                (name.clone(), binding)
            })
            .collect();
        let expanded_from = config
            .cluster
            .expanded_from
            .as_ref()
            .and_then(|name| brokers.get(name).copied());
        let identity = DeploymentIdentity {
            cluster,
            mode: config.cluster.mode,
            brokers,
            principals,
            topics,
            expanded_from,
        };
        self.check_identity(&identity)?;
        Ok(identity)
    }

    /// Fail closed on changed identity, membership, hash parameters or policy.
    /// Local shard counts, CPUs, roots and worker budgets are deliberately absent.
    pub fn check_identity(&self, identity: &DeploymentIdentity) -> Result<(), ConfigError> {
        let config = &self.deployment;
        let mut used = BTreeSet::new();
        optional_id(Some(identity.cluster), &mut used, "identity.cluster")?;
        require(
            identity.mode == config.cluster.mode
                && config.cluster.id.is_none_or(|id| id == identity.cluster)
                && identity.brokers.len() == config.brokers.len()
                && identity.principals.len() == config.brokers.len()
                && identity.topics.len() == config.topics.len()
                && identity.expanded_from
                    == config
                        .cluster
                        .expanded_from
                        .as_ref()
                        .and_then(|name| identity.brokers.get(name).copied()),
            "identity",
            "cluster identity, mode, expansion or metadata set changed",
        )?;
        self.check_broker_identities(identity, &mut used)?;
        self.check_topic_identities(identity, &mut used)
    }

    fn check_broker_identities(
        &self,
        identity: &DeploymentIdentity,
        used: &mut BTreeSet<Uuid>,
    ) -> Result<(), ConfigError> {
        let config = &self.deployment;
        let mut principals = BTreeSet::new();
        for (name, broker) in &config.brokers {
            let id = identity.brokers.get(name);
            require(
                id.is_some() && broker.id.is_none_or(|expected| Some(&expected) == id),
                "identity.brokers",
                "broker identity or name changed",
            )?;
            optional_id(id.copied(), used, "identity.brokers")?;
            require(
                identity.principals.get(name).is_some_and(|principal| {
                    principal != &[0; 32] && principals.insert(*principal)
                }),
                "identity.principals",
                "broker principal binding is missing, zero or reused",
            )?;
        }
        Ok(())
    }

    fn check_topic_identities(
        &self,
        identity: &DeploymentIdentity,
        used: &mut BTreeSet<Uuid>,
    ) -> Result<(), ConfigError> {
        let config = &self.deployment;
        let members: Vec<_> = identity.brokers.values().copied().collect();
        // Counts partitions across all topics in name order. `identify` rotated
        // the members by the same number.
        let mut ordinal = 0;
        for (name, topic) in &config.topics {
            let stored = identity
                .topics
                .get(name)
                .ok_or_else(|| crate::invalid("identity.topics", "topic set changed"))?;
            optional_id(Some(stored.id), used, "identity.topics")?;
            require(
                topic.id.is_none_or(|id| id == stored.id)
                    && stored.partitioner == "xxh3-64"
                    && stored.partitioner_seed == topic.partitioner_seed
                    && stored.dedup_window_millis.map(std::num::NonZeroU64::get)
                        == topic.deduplication.map(|policy| policy.window_millis)
                    && stored.delay_max_millis == topic.delay_max_millis()
                    && stored.partitions.len() == topic.partitions as usize,
                "identity.topics",
                "topic identity, hash parameters, partition count, window or maximum delay changed",
            )?;
            for (index, partition) in stored.partitions.iter().enumerate() {
                let mut ordered = members.clone();
                ordered.rotate_left(ordinal % members.len());
                require(
                    partition.partition as usize == index
                        && partition.config_epoch == 1
                        && partition.members == ordered,
                    "identity.partitions",
                    "partition order, configuration epoch or persisted membership changed",
                )?;
                optional_id(Some(partition.group), used, "identity.partitions.group")?;
                optional_id(
                    Some(partition.incarnation),
                    used,
                    "identity.partitions.incarnation",
                )?;
                ordinal += 1;
            }
        }
        Ok(())
    }
}
