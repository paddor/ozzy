//! What a broker needs to turn a log spec into a record and a journal.

use super::stops::Stops;
use super::{CreateError, Creation, group};
use crate::journals::{Binding, Store, limits::Shape};
use crate::{CheckedConfig, PartitionJournal, StartupError, failure};
use ozzy_config::{
    BrokerIdentity, DeploymentMode, LogClass, LogExpansion, LogRecord, LogSizes, LogState,
    PartitionPlacement, TopicClass,
};
use ozzy_proto::{
    GroupId, NodeId, PartitionIncarnation, TopicId,
    directory::{TopicPage, TopicPartition},
};
use ozzy_replication::Digest;
use ozzy_runtime::{
    frontend::{Placement, RuntimeRoute},
    replica_actor::TopicTopology,
};
use std::{
    collections::BTreeMap,
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::sync::OnceCell;
use uuid::Uuid;

/// Checked deployment facts shared by every shard of one broker.
#[derive(Debug, Clone)]
pub(crate) struct LogSetup {
    checked: CheckedConfig,
    broker: Uuid,
    volumes: BTreeMap<String, Uuid>,
    principals: BTreeMap<Uuid, Digest>,
    /// The class of logs only the embedder reaches, when one is configured.
    pub(crate) logs: Option<LogClass>,
    /// The class of topics created at run time, when one is configured.
    pub(crate) topics: Option<TopicClass>,
    /// The lock of each device's log directory, held while the broker runs.
    locks: PerDevice<ozzy_io::Handle>,
    /// The clean stops found on each device, taken off it.
    stops: PerDevice<Arc<Stops>>,
    /// The records found on each device.
    records: PerDevice<Arc<[LogRecord]>>,
}

/// One value per device log directory, made by the first shard that
/// starts on the device and shared with the others.
#[derive(Debug)]
struct PerDevice<T>(Arc<Mutex<BTreeMap<PathBuf, Arc<OnceCell<T>>>>>);

impl<T> Default for PerDevice<T> {
    fn default() -> Self {
        Self(Arc::default())
    }
}

impl<T> Clone for PerDevice<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: Clone> PerDevice<T> {
    /// The value of `directory`, from `make` for the first caller.
    async fn get<F>(&self, directory: &Path, make: impl FnOnce() -> F) -> Result<T, StartupError>
    where
        F: Future<Output = Result<T, StartupError>>,
    {
        // The map is released before the wait for the value.
        let cell = {
            let mut cells = ozzy_io::lock_unpoisoned(&self.0);
            cells.entry(directory.to_path_buf()).or_default().clone()
        };
        cell.get_or_try_init(make).await.cloned()
    }
}

/// The file whose lock keeps other processes off a device's log stores.
const VOLUME_LOCK: &str = "volume.lock";

impl LogSetup {
    /// `None` when the deployment configures neither a log class nor a
    /// runtime topic class.
    pub(crate) fn new(
        checked: &CheckedConfig,
        local: &BrokerIdentity,
        principals: &BTreeMap<Uuid, Digest>,
    ) -> Option<Self> {
        let deployment = checked.deployment.deployment();
        let (logs, topics) = (deployment.logs, deployment.catalog_class());
        if logs.is_none() && topics.is_none() {
            return None;
        }
        Some(Self {
            logs,
            topics,
            checked: checked.clone(),
            broker: local.broker,
            volumes: local.volumes.clone(),
            principals: principals.clone(),
            locks: PerDevice::default(),
            stops: PerDevice::default(),
            records: PerDevice::default(),
        })
    }

    /// Logs and topic partitions this broker may hold at once, the catalog
    /// topic's one partition included.
    pub(crate) fn capacity(&self) -> usize {
        self.logs.map_or(0, |class| class.max_logs)
            + self.topics.map_or(0, |class| class.max_partitions + 1)
    }

    /// Every broker of the deployment, in the order all of them share.
    pub(crate) fn brokers(&self) -> Vec<NodeId> {
        let brokers = self.checked.identity.brokers.values();
        brokers
            .map(|id| NodeId::from_bytes(*id.as_bytes()))
            .collect()
    }

    /// The catalog topic of this deployment.
    pub(crate) fn catalog(&self) -> super::HeldTopic {
        super::HeldTopic::catalog(self.checked.identity.cluster)
    }

    /// The lane of `io` for the log stores below `directory`, which one
    /// lock guards as a whole: the stores lock no file of their own, so an
    /// idle log holds no descriptor. Shards of one device share the lock.
    /// Fails while another process holds it.
    pub(crate) async fn guarded(
        &self,
        io: &ozzy_io::Local,
        directory: &Path,
    ) -> Result<ozzy_io::Local, StartupError> {
        let lock = || super::registry::lock(io, directory.join(VOLUME_LOCK));
        Ok(io.guarded_by(self.locks.get(directory, lock).await?))
    }

    /// The clean stops the last run left below `directory`, taken off the
    /// device once for all its shards. `io` is the guarded lane.
    pub(crate) async fn stops(
        &self,
        io: &ozzy_io::Local,
        directory: &Path,
    ) -> Result<Arc<Stops>, StartupError> {
        let take = || async {
            super::stops::take(io, directory, self.capacity())
                .await
                .map(Arc::new)
        };
        self.stops.get(directory, take).await
    }

    /// The log records the last run left below `directory`, read once for
    /// all its shards, with what interrupted record writes left removed.
    /// A shard takes commands only after this, so the one reading never
    /// meets a record or a staged file another shard is writing.
    pub(crate) async fn records(
        &self,
        io: &ozzy_io::Local,
        directory: &Path,
    ) -> Result<Arc<[LogRecord]>, StartupError> {
        let load = || async {
            let records = super::registry::load(io, directory).await?;
            super::room::check(&records, self.logs, self.topics)?;
            Ok(Arc::from(records))
        };
        self.records.get(directory, load).await
    }

    /// Bytes per segment of each class's logs that name no size, and of the
    /// catalog topic.
    pub(crate) fn segment_bytes(&self) -> impl Iterator<Item = u64> + use<> {
        let logs = self.logs.map(|class| class.segment_bytes);
        logs.into_iter()
            .chain(self.topics.map(|class| class.segment_bytes))
            .chain(
                self.topics
                    .map(|_| ozzy_config::CATALOG_SIZES.segment_bytes),
            )
    }

    /// The shard of this broker that owns log `id`.
    pub(crate) fn shard(&self, id: GroupId) -> Result<u32, StartupError> {
        Ok(self.placement(&self.checked.plan.name, id)?.shard)
    }

    fn placement(&self, broker: &str, id: GroupId) -> Result<PartitionPlacement, StartupError> {
        Ok(self
            .checked
            .deployment
            .log_placement(broker, Uuid::from_bytes(*id.as_bytes()))?)
    }

    /// Where this broker keeps `record`, with the name, number and
    /// policies of its topic if it is a topic partition.
    fn placed(&self, record: &LogRecord) -> Result<PartitionPlacement, StartupError> {
        let placement = self.placement(&self.checked.plan.name, group(record))?;
        Ok(match &record.topic {
            Some(topic) => PartitionPlacement {
                topic: topic.name.clone(),
                partition: topic.number,
                retention: topic.retention,
                retention_revision: Some(topic.retention_revision),
                deduplication: topic.deduplication,
                delay: topic.delay,
                producer_idle_secs: topic.producer_idle_secs,
                ..placement
            },
            None => placement,
        })
    }

    /// The directory of a device that holds log records and log stores.
    pub(crate) fn directory(&self, device: &str) -> Result<PathBuf, StartupError> {
        Ok(self
            .checked
            .local_broker()?
            .device(device)?
            .root
            .join(ozzy_config::LOG_DIRECTORY))
    }

    /// The `creating` record of `creation` with a fresh store, once it
    /// names valid members for this broker and, for a topic partition, a
    /// topic its class admits.
    pub(crate) fn record(
        &self,
        creation: &Creation,
        store: Uuid,
    ) -> Result<LogRecord, CreateError> {
        let invalid = |reason: &str| CreateError::Invalid(reason.into());
        let zero = [0; 16];
        if creation.id.as_bytes() == &zero || creation.incarnation.as_bytes() == &zero {
            return Err(invalid("zero log ID or incarnation"));
        }
        let class = creation.class.or(self.logs.map(|class| class.sizes()));
        let LogSizes {
            segment_bytes,
            max_append_bytes,
        } = class.ok_or(CreateError::Disabled)?;
        let segment_bytes = creation.segment_bytes.unwrap_or(segment_bytes);
        let members = self.members(creation)?;
        if !ozzy_config::segment_fits(segment_bytes, max_append_bytes) {
            return Err(invalid(
                "segment_bytes must be 1 MiB or more, 4 KiB aligned, and twice the append bound",
            ));
        }
        // The class may have allowed more when the topic was asked for.
        if max_append_bytes > self.max_append_bytes() {
            return Err(CreateError::Failed(format!(
                "it takes appends of {max_append_bytes} bytes, more than this configuration allows"
            )));
        }
        let placement = self
            .placement(&self.checked.plan.name, creation.id)
            .map_err(|error| CreateError::Failed(error.to_string()))?;
        let volume = self
            .volumes
            .get(&placement.device)
            .ok_or_else(|| CreateError::Failed("the log's device has no volume".into()))?;
        let record = LogRecord {
            cluster: self.checked.identity.cluster,
            broker: self.broker,
            log: Uuid::from_bytes(*creation.id.as_bytes()),
            incarnation: Uuid::from_bytes(*creation.incarnation.as_bytes()),
            members,
            volume: *volume,
            store,
            generation: 1,
            segment_bytes,
            max_append_bytes,
            state: LogState::Creating,
            expansion: self.expansion(creation),
            topic: creation.topic.clone(),
        };
        if record.topic.is_some() {
            self.check_topic(&record)?;
        }
        Ok(record)
    }

    /// This broker's part when `creation` starts in the expansion of a single
    /// broker.
    fn expansion(&self, creation: &Creation) -> Option<LogExpansion> {
        let source = self.checked.identity.expanded_from?;
        creation.single.then_some(LogExpansion {
            source,
            newcomer: source != self.broker,
        })
    }

    /// The member brokers of `creation`: this broker alone, or the three
    /// brokers. A topic lives on every broker of the deployment.
    fn members(&self, creation: &Creation) -> Result<Vec<Uuid>, CreateError> {
        let invalid = |reason: &str| CreateError::Invalid(reason.into());
        let members: Vec<Uuid> = creation
            .members
            .iter()
            .map(|node| Uuid::from_bytes(*node.as_bytes()))
            .collect();
        let brokers = &self.checked.identity.brokers;
        let known = |member: &Uuid| brokers.values().any(|id| id == member);
        let replicated = self.checked.identity.mode == DeploymentMode::Three;
        match members.as_slice() {
            [one] if *one == self.broker => {}
            [_] => return Err(invalid("the only member is another broker")),
            [first, second, third]
                if replicated
                    && members.contains(&self.broker)
                    && members.iter().all(known)
                    && first != second
                    && first != third
                    && second != third => {}
            _ => return Err(invalid("members must be this broker or the three brokers")),
        }
        if creation.topic.is_some() && members.len() != brokers.len() {
            return Err(invalid("a topic's members are every broker"));
        }
        Ok(members)
    }

    /// Whether the topic partition `record` names its topic as a configured
    /// one would, derives its IDs from the topic, and has bounds this
    /// broker can serve.
    fn check_topic(&self, record: &LogRecord) -> Result<(), CreateError> {
        let invalid = |reason: &str| CreateError::Invalid(reason.into());
        let Some(topic) = &record.topic else {
            return Ok(());
        };
        topic
            .validate(record.segment_bytes)
            .map_err(|error| CreateError::Invalid(error.to_string()))?;
        ozzy_config::check_partitions(topic.partitions, record.max_append_bytes)
            .map_err(CreateError::Invalid)?;
        if ozzy_config::runtime_partition_ids(topic.id, topic.number)
            != (record.log, record.incarnation)
        {
            return Err(invalid("partition IDs do not follow from the topic ID"));
        }
        let deployment = self.checked.deployment.deployment();
        if deployment.topics.contains_key(&topic.name) {
            return Err(CreateError::Exists);
        }
        // The SDK forms batches up to the negotiated record bound.
        let records = crate::serving::native_limits(&self.checked)
            .map_err(|error| CreateError::Failed(error.to_string()))?
            .max_records as u64;
        let entries = topic
            .deduplication
            .map(|policy| policy.max_entries)
            .or(topic.delay.map(|delay| delay.max_entries));
        if entries.is_some_and(|entries| entries < records) {
            return Err(invalid(
                "deduplication or delay max_entries is below the broker's record bound",
            ));
        }
        self.journal(record)
            .map(drop)
            .map_err(|error| CreateError::Failed(error.to_string()))
    }

    /// The sizes `record`'s journal is opened with: those it was created with,
    /// but a topic takes every append its clients may have negotiated.
    fn sizes(&self, record: &LogRecord) -> LogSizes {
        let mut sizes = record.sizes();
        if record.topic.is_some() {
            let common = self.checked.deployment.deployment().common_append_bytes();
            sizes.max_append_bytes = sizes.max_append_bytes.max(common);
        }
        sizes
    }

    /// The largest append body this broker's transport was sized for.
    fn max_append_bytes(&self) -> u64 {
        self.checked.deployment.deployment().max_append_bytes()
    }

    /// Whether `record` is one of this broker's, on the volume its
    /// placement names, within the bounds the transport was sized for.
    pub(crate) fn check(&self, record: &LogRecord) -> Result<(), StartupError> {
        let placement = self.placement(&self.checked.plan.name, group(record))?;
        if record.cluster != self.checked.identity.cluster
            || record.broker != self.broker
            || !matches!(record.members.len(), 1 | 3)
            || (record.expansion)
                .is_some_and(|expansion| !record.members.contains(&expansion.source))
        {
            return Err(failure(format!(
                "log {} does not belong to this broker",
                record.log
            )));
        }
        if self.volumes.get(&placement.device) != Some(&record.volume) {
            return Err(failure(format!(
                "log {} belongs on device {}, but its store is on another one",
                record.log, placement.device
            )));
        }
        let topic = record.topic.as_ref();
        let name =
            || topic.map_or_else(|| format!("log {}", record.log), |topic| topic.name.clone());
        if record.max_append_bytes > self.max_append_bytes() {
            return Err(failure(format!(
                "{} takes appends of {} bytes, more than max_append_bytes allows anywhere",
                name(),
                record.max_append_bytes
            )));
        }
        let sizes = self.sizes(record);
        if !ozzy_config::segment_fits(sizes.segment_bytes, sizes.max_append_bytes) {
            return Err(failure(format!(
                "{} has segments of {} bytes, too small for the max_append_bytes of every topic",
                name(),
                sizes.segment_bytes
            )));
        }
        Ok(())
    }

    /// This broker's journal of the recorded log: local for one member,
    /// replicated for three.
    pub(crate) fn journal(&self, record: &LogRecord) -> Result<PartitionJournal, StartupError> {
        self.check(record)?;
        let checked = &self.checked;
        let placement = self.placed(record)?;
        let sizes = self.sizes(record);
        let sizes = (sizes.max_append_bytes, sizes.segment_bytes);
        let binding = Binding {
            placement: &placement,
            shape: Shape::runtime(&checked.deployment, &checked.plan, &placement, sizes),
            group: group(record),
            incarnation: record.incarnation,
            config_epoch: 1,
            store: Store {
                broker: self.broker,
                volume: record.volume,
                id: record.store,
                generation: record.generation,
            },
            members: &record.members,
            expansion: record.expansion,
        };
        binding.journal(checked, &self.principals)
    }

    /// The broker route of a replicated log: this broker's copy and the
    /// shard of each other member's. `None` for a local log, which takes
    /// no broker traffic.
    pub(crate) fn route(&self, record: &LogRecord) -> Result<Option<RuntimeRoute>, StartupError> {
        if record.members.len() != 3 {
            return Ok(None);
        }
        let group = group(record);
        let mut remote = Vec::with_capacity(2);
        for (name, id) in &self.checked.identity.brokers {
            if *id != self.broker && record.members.contains(id) {
                let shard = self.placement(name, group)?.shard;
                remote.push((NodeId::from_bytes(*id.as_bytes()), shard));
            }
        }
        let remote: [(NodeId, u32); 2] = remote
            .try_into()
            .map_err(|_| failure("replicated log without two other members"))?;
        Ok(Some(RuntimeRoute {
            placement: Placement {
                group,
                partition: PartitionIncarnation::from_bytes(*record.incarnation.as_bytes()),
                shard: self.shard(group)?,
            },
            remote,
        }))
    }

    /// The topic metadata of the recorded topic partition as clients look
    /// it up: the topic header and this partition alone. `None` for a log
    /// only the embedder reaches.
    pub(crate) fn page(&self, record: &LogRecord) -> Result<Option<TopicPage>, StartupError> {
        let Some(topic) = &record.topic else {
            return Ok(None);
        };
        let node = |id: &Uuid| NodeId::from_bytes(*id.as_bytes());
        Ok(Some(TopicPage {
            id: TopicId::from_bytes(*topic.id.as_bytes()),
            name: topic.name.clone(),
            partitioner_seed: topic.partitioner_seed,
            total: topic.partitions,
            coordinators: topic.coordinators(),
            policy: self.checked.identity.mode.policy(),
            max_delay_millis: topic.delay.and_then(ozzy_config::TopicDelay::max_millis),
            brokers: self.checked.broker_endpoints()?,
            first: topic.number,
            partitions: vec![TopicPartition {
                number: topic.number,
                group: group(record),
                config_epoch: 1,
                incarnation: PartitionIncarnation::from_bytes(*record.incarnation.as_bytes()),
                members: record.members.iter().map(node).collect(),
            }],
        }))
    }
}

/// The shape of a runtime topic that its group coordinators share. The
/// incarnations of its partitions follow from the topic ID.
pub(crate) fn topology(topic: &ozzy_config::RecordedTopic) -> TopicTopology {
    let partitions = (0..topic.partitions)
        .map(|number| {
            let (_, incarnation) = ozzy_config::runtime_partition_ids(topic.id, number);
            PartitionIncarnation::from_bytes(*incarnation.as_bytes())
        })
        .collect();
    TopicTopology {
        seed: topic.partitioner_seed,
        coordinators: topic.coordinators(),
        partitions,
    }
}
