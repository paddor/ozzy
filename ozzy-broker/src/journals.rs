//! Native partition journal construction from persisted deployment bindings.

mod binding;
pub(crate) mod limits;
mod recovery;
pub(crate) use binding::{Binding, Store};
pub use limits::check_partition_limits;
pub(crate) use recovery::OpenedRecovery;
pub use recovery::{RecoveryIntent, RecoverySelection};

use ozzy_config::{BrokerIdentity, LogExpansion, PartitionPlacement};
use ozzy_io::Local;
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation};
use ozzy_replication::{Digest, JournalGeneration, local};
use ozzy_runtime::replica_journal::{JournalError, JournalStartup, OwnedConfig, OwnedJournal};
use std::collections::BTreeMap;
use std::pin::Pin;
use uuid::Uuid;

use crate::{ActorSettings, CheckedConfig, StartupError};

/// A generation for one open of a journal, later than every earlier one.
pub(crate) fn generation() -> JournalGeneration {
    JournalGeneration(Uuid::now_v7().as_u128())
}

/// The generations of one nonvoting recovery.
pub(crate) fn recovery_generations() -> ozzy_runtime::replica_journal::OwnedRecoveryGenerations {
    ozzy_runtime::replica_journal::OwnedRecoveryGenerations {
        attempt: generation(),
        temporary: generation(),
    }
}

/// Fully checked construction inputs. No files, worker threads or runtime state.
#[derive(Debug, Clone)]
pub struct JournalPlan {
    /// Broker-local partitions in the validated construction plan.
    pub partitions: Vec<PartitionJournal>,
    pub(crate) recovery: BTreeMap<GroupId, RecoveryIntent>,
    /// How to build runtime logs, when the deployment has a log class.
    pub(crate) logs: Option<std::sync::Arc<crate::logs::LogSetup>>,
    /// The root of each of this broker's devices.
    roots: BTreeMap<String, std::path::PathBuf>,
    /// How the shards of a device check what it stores.
    checks: BTreeMap<String, StorageCheckPace>,
}

/// How one shard checks what its device stores.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StorageCheckPace {
    /// From the start of one pass to the next.
    pub(crate) interval: std::time::Duration,
    /// The shard's part of what the device's shards may read together.
    bytes_per_second: u64,
}

impl StorageCheckPace {
    pub(crate) fn new(check: ozzy_config::StorageCheck, shards: usize) -> Self {
        Self {
            interval: std::time::Duration::from_secs(check.interval_secs),
            bytes_per_second: (check.bytes_per_second / shards.max(1) as u64).max(1),
        }
    }

    /// How long `bytes` take at this pace.
    pub(crate) fn time(self, bytes: u64) -> std::time::Duration {
        let nanos = u128::from(bytes) * 1_000_000_000 / u128::from(self.bytes_per_second);
        std::time::Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
    }
}

/// One broker-local journal, independent of its actor's leadership role.
#[derive(Debug, Clone)]
pub struct PartitionJournal {
    /// Persistent cluster namespace used by the canonical partition address.
    pub cluster: Uuid,
    /// Exact local journal directory and application owner.
    pub placement: PartitionPlacement,
    /// Partition record namespace, independent of election view.
    pub incarnation: PartitionIncarnation,
    /// Explicit local-durable or replicated journal configuration.
    pub config: JournalConfig,
    /// Partition actor timing, confirmation, and work bounds.
    pub actors: ActorSettings,
    /// The expansion this partition's group came from, if any.
    pub expansion: Option<Expansion>,
}

/// A partition of a group expanded from a single broker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Expansion {
    /// The broker that held the group alone.
    pub source: NodeId,
    /// The view the source leads first: its position in the member order.
    pub view: u64,
    /// This copy is a newcomer's that never finished a recovery: it may
    /// take the source's history on the source's word.
    pub newcomer: bool,
}

/// Explicit mode. A failed replicated open never tries the local variant.
#[derive(Debug, Clone)]
pub enum JournalConfig {
    /// Explicit single-broker locally durable journal.
    Local(OwnedConfig<local::Configuration>),
    /// Explicit fixed-three quorum journal configuration.
    Replicated(OwnedConfig),
}

/// Authority returned by the native segment runtime. Replicated restart still
/// requires election; an opened journal is not permission to serve APPENDs.
#[derive(Debug)]
pub enum PartitionAuthority {
    /// Recovered locally durable driver; no election or failover.
    Local(local::Driver),
    /// Recovered replicated startup; election is required before leadership.
    Replicated(JournalStartup),
}

#[derive(Debug)]
/// Opened journal and exact recovered authority awaiting actor construction.
pub struct OpenedPartition {
    /// Persistent cluster namespace.
    pub cluster: Uuid,
    /// Exact local journal directory and application owner.
    pub placement: PartitionPlacement,
    /// Partition record namespace, independent of election view.
    pub incarnation: PartitionIncarnation,
    /// Exclusive application-shard journal state.
    pub journal: OwnedJournal,
    /// Recovered local driver or fenced replicated startup evidence.
    pub authority: PartitionAuthority,
    /// Partition actor timing, confirmation, and work bounds.
    pub actors: ActorSettings,
}

impl JournalPlan {
    /// Use the separately provisioned bindings in an explicitly trusted broker
    /// transport domain. No principal is derived from a routing node ID or
    /// endpoint. The caller establishes transport trust independently.
    pub fn from_trusted_deployment(
        checked: &CheckedConfig,
        local: &BrokerIdentity,
    ) -> Result<Self, StartupError> {
        checked.deployment.check_identity(&checked.identity)?;
        let principals = checked
            .identity
            .brokers
            .iter()
            .map(|(name, id)| Ok((*id, Digest::from_bytes(checked.identity.principal(name)?))))
            .collect::<Result<_, StartupError>>()?;
        Self::new(checked, local, &principals)
    }

    /// Bind journals to the adapter's exact principal fingerprints. These must
    /// come from its established identity mapping, never endpoint hashes or
    /// freshly generated restart IDs. This does not authenticate any connection.
    pub fn new(
        checked: &CheckedConfig,
        local: &BrokerIdentity,
        principals: &BTreeMap<Uuid, Digest>,
    ) -> Result<Self, StartupError> {
        checked
            .deployment
            .check_broker_identity(&checked.identity, &checked.plan.name, local)?;
        check_principals(checked, principals)?;
        let mut partitions = Vec::with_capacity(checked.plan.partitions.len());
        for placement in &checked.plan.partitions {
            let binding = binding(checked, local, placement)?;
            partitions.push(binding.journal(checked, principals)?);
        }
        Ok(Self {
            partitions,
            recovery: BTreeMap::new(),
            logs: crate::logs::LogSetup::new(checked, local, principals).map(std::sync::Arc::new),
            roots: (checked.local_broker()?.devices.iter())
                .map(|(name, device)| (name.clone(), device.root.clone()))
                .collect(),
            checks: (checked.local_broker()?.devices.iter())
                .filter_map(|(name, device)| {
                    let shards = checked.plan.shards.iter();
                    let shards = shards.filter(|shard| shard.device == *name).count();
                    Some((name.clone(), StorageCheckPace::new(device.check?, shards)))
                })
                .collect(),
        })
    }

    /// How a shard of `device` checks what it stores, if it does.
    pub(crate) fn storage_check(&self, device: &str) -> Option<StorageCheckPace> {
        self.checks.get(device).copied()
    }

    /// The root of `device`, and the largest segment size in the deployment.
    /// A created topic may name a larger one.
    pub(crate) fn device(&self, name: &str) -> Result<(std::path::PathBuf, u64), StartupError> {
        let root = self.roots.get(name).cloned();
        let root = root.ok_or_else(|| crate::failure(format!("unknown device {name}")))?;
        let configured = self.partitions.iter().map(|plan| match &plan.config {
            JournalConfig::Local(config) => config.limits.io.max_segment_bytes,
            JournalConfig::Replicated(config) => config.limits.io.max_segment_bytes,
        });
        let created = self.logs.iter().flat_map(|logs| logs.segment_bytes());
        Ok((root, configured.chain(created).max().unwrap_or(0)))
    }
}

/// Every broker has exactly one nonzero principal, and no two share one.
fn check_principals(
    checked: &CheckedConfig,
    principals: &BTreeMap<Uuid, Digest>,
) -> Result<(), StartupError> {
    if principals.len() != checked.identity.brokers.len()
        || checked.identity.brokers.values().any(|id| {
            principals
                .get(id)
                .is_none_or(|principal| *principal == Digest::ZERO)
        })
    {
        return Err(StartupError::Runtime(
            "missing broker principal binding".into(),
        ));
    }
    let mut distinct = std::collections::BTreeSet::new();
    if principals
        .values()
        .any(|value| !distinct.insert(*value.as_bytes()))
    {
        return Err(StartupError::Runtime(
            "duplicate broker principal binding".into(),
        ));
    }
    Ok(())
}

/// What the deployment and its identity records bind `placement` to.
fn binding<'a>(
    checked: &'a CheckedConfig,
    local: &BrokerIdentity,
    placement: &'a PartitionPlacement,
) -> Result<Binding<'a>, StartupError> {
    let (topic, number) = (&placement.topic, placement.partition);
    let partition = checked.identity.partition(topic, number)?;
    let store = local.store(topic, number)?;
    let source = checked.identity.expanded_from;
    Ok(Binding {
        placement,
        shape: limits::Shape::topic(&checked.deployment, &checked.plan, placement)?,
        group: GroupId::from_bytes(*partition.group.as_bytes()),
        incarnation: partition.incarnation,
        config_epoch: partition.config_epoch,
        store: Store {
            broker: local.broker,
            volume: store.volume,
            id: store.store,
            generation: store.generation,
        },
        members: &partition.members,
        expansion: source.map(|source| LogExpansion {
            source,
            newcomer: false,
        }),
    })
}

/// A journal startup on the heap that leaves what it opened there.
///
/// An opened journal takes 23 KiB by value and a debug build keeps one
/// stack slot per move of it, so a caller that awaits the startups in its
/// own frame holds hundreds of KiB for the whole recovery. A shard thread
/// recovers a journal several hundred KiB deeper than that. Here the
/// startup and its result stay off the caller's stack.
type Starting<T> = Pin<Box<dyn Future<Output = Result<Box<T>, JournalError>>>>;

#[inline(never)]
fn boxed<T, F>(starting: impl FnOnce() -> F) -> Starting<T>
where
    T: 'static,
    F: Future<Output = Result<T, JournalError>> + 'static,
{
    let starting = starting();
    Box::pin(async move { starting.await.map(Box::new) })
}

impl PartitionJournal {
    /// The broker that leads the partition in `view`, of those that hold it.
    pub(crate) fn leader(&self, view: u64) -> NodeId {
        match &self.config {
            JournalConfig::Local(config) => config.identity.replica_node_id,
            JournalConfig::Replicated(config) => config.configuration.configuration().primary(view),
        }
    }

    /// Explicit formatting only, below an existing topic directory. A partial
    /// or established store is an error, never removed or replaced here.
    pub async fn format(
        self,
        io: Local,
        generation: JournalGeneration,
    ) -> Result<OpenedPartition, StartupError> {
        self.start(io, generation, true).await
    }

    /// Normal startup never creates missing directories or fresh authority.
    pub async fn open(
        self,
        io: Local,
        generation: JournalGeneration,
    ) -> Result<OpenedPartition, StartupError> {
        self.start(io, generation, false).await
    }

    async fn start(
        self,
        io: Local,
        generation: JournalGeneration,
        format: bool,
    ) -> Result<OpenedPartition, StartupError> {
        let error = |source| StartupError::Journal {
            path: self.placement.directory.clone(),
            source,
        };
        let (journal, authority) = match self.config {
            JournalConfig::Local(config) => {
                let capacity = config.limits.io.max_segment_bytes;
                let started = if format {
                    boxed(|| OwnedJournal::format_local(config, io, generation, capacity)).await
                } else {
                    boxed(|| OwnedJournal::open_local(config, io, generation)).await
                }
                .map_err(error)?;
                let (journal, driver) = *started;
                (journal, PartitionAuthority::Local(driver))
            }
            JournalConfig::Replicated(config) => {
                let capacity = config.limits.io.max_segment_bytes;
                let started = if format {
                    boxed(|| OwnedJournal::format_new(config, io, generation, capacity)).await
                } else {
                    boxed(|| OwnedJournal::open(config, io, generation)).await
                }
                .map_err(error)?;
                let (journal, mut startup) = *started;
                if let Some(expansion) = self.expansion {
                    startup.resume_expansion(expansion.source);
                }
                (journal, PartitionAuthority::Replicated(startup))
            }
        };
        Ok(OpenedPartition {
            cluster: self.cluster,
            placement: self.placement,
            incarnation: self.incarnation,
            journal,
            authority,
            actors: self.actors,
        })
    }
}
