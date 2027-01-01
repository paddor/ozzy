use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::path::PathBuf;

use crate::validate::require;
use crate::{
    Affinity, Broker, ConfigError, IoBackend, QueueBudget, StorageWorkers, ValidatedDeployment,
    invalid,
};

/// Connections one client has to a broker at most.
const CLIENT_FILES: u64 = 4;
/// Files of the process itself: threads, listeners, links to other brokers,
/// and connections that wait for their handshake.
const OWN_FILES: u64 = 256;
/// Room in a shard's device share for what a write adds to its records.
const WRITE_FRAMING_BYTES: u64 = 512 * 1024;

/// Effective resources available to this process, not the machine's full CPU set.
/// The caller supplies OS discovery or a deterministic simulator fixture.
#[derive(Debug, Clone)]
pub struct HostResources {
    /// Allowed OS CPU IDs and each CPU's NUMA node, if known.
    pub cpus: BTreeMap<u32, Option<u32>>,
    /// NUMA nodes available to this process.
    pub memory_nodes: BTreeSet<u32>,
    /// Memory this process may use: physical memory, bounded by its cgroup
    /// limits.
    pub memory_bytes: u64,
    /// Files and sockets this process may have open at once.
    pub open_files: u64,
    /// Whether this host supports the required Linux AIO backend.
    pub linux_aio: bool,
}

/// Validated local placement. Constructed before starting runtime workers.
#[derive(Debug, Clone)]
pub struct BrokerPlan {
    /// Selected configured broker name.
    pub name: String,
    /// Configured OMQ transport worker count, if any.
    pub omq_io_threads: Option<usize>,
    /// Aggregate incoming network byte allowance across broker sockets.
    pub omq_ingress: Option<crate::ByteRateLimit>,
    /// Aggregate outgoing network byte allowance across broker sockets.
    pub omq_egress: Option<crate::ByteRateLimit>,
    /// Validated transport-owner affinity.
    pub dispatcher: Affinity,
    /// Validated affinity of the owner of the traffic with other brokers.
    pub broker_dispatcher: Affinity,
    /// Application owners and their local budgets.
    pub shards: Vec<ShardPlan>,
    /// Shared physical backend owners.
    pub controllers: Vec<ControllerPlan>,
    /// Validated NUMA allocation domains.
    pub memory_pools: Vec<crate::MemoryPool>,
    /// Local journal directories and application owners.
    pub partitions: Vec<PartitionPlacement>,
}

/// One execution pool per used controller. Lanes follow the listed shard order;
/// sparse application shard IDs are not backend lane indexes.
#[derive(Debug, Clone)]
pub struct ControllerPlan {
    /// Controller name shared by its local devices.
    pub name: String,
    /// Application owner IDs in backend lane order.
    pub shards: Vec<u32>,
    /// Shared physical execution and retention bounds.
    pub workers: StorageWorkers,
}

#[derive(Debug, Clone)]
/// Validated application-owner placement and admission bounds.
pub struct ShardPlan {
    /// Broker-local application owner ID.
    pub id: u32,
    /// Validated application thread affinity.
    pub affinity: Affinity,
    /// Configured storage device name.
    pub device: String,
    /// Independent data and control admission bounds.
    pub budget: QueueBudget,
    /// Resolved read window bytes, reserved beside `budget.resident_bytes`.
    pub read_bytes: u64,
}

/// Local directory and execution owner; never advertised as SDK routing metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionPlacement {
    /// Configured topic name.
    pub topic: String,
    /// Zero-based topic partition number.
    pub partition: u32,
    /// Local application owner ID.
    pub shard: u32,
    /// Configured storage device name.
    pub device: String,
    /// Exact broker-local journal directory.
    pub directory: PathBuf,
    /// Current retention targets; canonical policy remains mutable.
    pub retention: crate::TopicRetention,
    /// The number the catalog gave `retention`, for a topic created at run
    /// time. Absent where the configuration decides.
    pub retention_revision: Option<NonZeroU64>,
    /// Optional per-partition deduplication policy and index resource bounds.
    pub deduplication: Option<crate::TopicDeduplication>,
    /// Optional delayed delivery limits.
    pub delay: Option<crate::TopicDelay>,
    /// Idle producer session expiry in seconds.
    pub producer_idle_secs: u64,
}

/// `orders/3`: the topic and the partition number.
impl std::fmt::Display for PartitionPlacement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.topic, self.partition)
    }
}

impl BrokerPlan {
    /// OMQ workers for a context the broker creates itself.
    pub fn owned_omq_io_threads(&self) -> usize {
        self.omq_io_threads.unwrap_or(crate::DEFAULT_OMQ_IO_THREADS)
    }
}

impl ValidatedDeployment {
    /// Resolve a selected broker against its current effective host restrictions.
    /// Filesystem aliases/symlinks must additionally be checked when opening roots.
    pub fn broker_plan(&self, name: &str, host: &HostResources) -> Result<BrokerPlan, ConfigError> {
        let broker = self
            .deployment
            .brokers
            .get(name)
            .ok_or_else(|| invalid("broker", "unknown selected broker"))?;
        require(!host.cpus.is_empty(), name, "process has no usable CPUs")?;
        let mut pinned = BTreeSet::new();
        let topology = &broker.topology;
        for affinity in [&topology.dispatcher, &topology.broker_dispatcher] {
            check_affinity(affinity, host, &mut pinned, name)?;
        }
        for pool in &broker.topology.memory_pools {
            require(
                host.memory_nodes.contains(&pool.numa_node),
                name,
                "memory pool NUMA node is outside process restrictions",
            )?;
        }
        check_controllers(broker, host, &mut pinned, name)?;
        self.check_open_files(broker, host, name)?;
        let shards = self.broker_shards(name)?;
        for shard in shards {
            check_affinity(&shard.affinity, host, &mut pinned, name)?;
        }
        let windows = read_windows(broker, shards, host, name)?;
        Ok(BrokerPlan {
            name: name.to_owned(),
            omq_io_threads: broker.topology.omq.io_threads,
            omq_ingress: broker.topology.omq.ingress,
            omq_egress: broker.topology.omq.egress,
            dispatcher: broker.topology.dispatcher.clone(),
            broker_dispatcher: broker.topology.broker_dispatcher.clone(),
            controllers: self.controller_plans(name)?,
            memory_pools: broker.topology.memory_pools.clone(),
            shards: shards
                .iter()
                .zip(windows)
                .map(|(shard, read_bytes)| ShardPlan {
                    id: shard.id,
                    device: shard.device.clone(),
                    affinity: shard.affinity.clone(),
                    budget: shard.budget.clone(),
                    read_bytes,
                })
                .collect(),
            partitions: self.partition_placements(name)?,
        })
    }

    /// Deterministic partition placement for a configured broker.
    pub fn partition_placements(&self, name: &str) -> Result<Vec<PartitionPlacement>, ConfigError> {
        let broker = self.deployment.broker(name)?;
        let shards = self.broker_shards(name)?;
        // Validation admits only overrides naming a local shard.
        let overrides: BTreeMap<_, _> = broker
            .topology
            .partitions
            .iter()
            .filter_map(|entry| {
                let shard = shards.iter().find(|shard| shard.id == entry.shard)?;
                Some(((entry.topic.as_str(), entry.partition), shard))
            })
            .collect();
        let mut placements = Vec::new();
        // Partitions without an override rotate over the shards in order.
        let mut rotation = shards.iter().cycle();
        for (topic_name, topic) in &self.deployment.topics {
            for partition in 0..topic.partitions {
                let next = rotation.next();
                let shard = overrides
                    .get(&(topic_name.as_str(), partition))
                    .copied()
                    .or(next)
                    .ok_or_else(|| invalid(name, "broker has no shards"))?;
                placements.push(PartitionPlacement {
                    topic: topic_name.clone(),
                    partition,
                    retention: topic.retention,
                    retention_revision: None,
                    deduplication: topic.deduplication,
                    delay: topic.delay,
                    producer_idle_secs: topic.producer_idle_secs,
                    shard: shard.id,
                    device: shard.device.clone(),
                    directory: broker
                        .device(&shard.device)?
                        .root
                        .join("topics")
                        .join(topic_name)
                        .join("partitions")
                        .join(partition.to_string()),
                });
            }
        }
        Ok(placements)
    }

    /// Placement of the runtime log or runtime topic partition `id` on
    /// broker `name`. It depends only on the ID and the broker's devices and
    /// shards, so every broker computes the same shard for each copy without
    /// exchanging it. The ID chooses the device first: other shards leave the
    /// store where it is.
    pub fn log_placement(
        &self,
        name: &str,
        id: uuid::Uuid,
    ) -> Result<PartitionPlacement, ConfigError> {
        require(
            self.deployment.logs.is_some() || self.deployment.catalog_class().is_some(),
            "logs",
            "no runtime log or topic class is configured",
        )?;
        let broker = self.deployment.broker(name)?;
        let shards = self.broker_shards(name)?;
        let hash = xxhash_rust::xxh3::xxh3_64(id.as_bytes());
        let devices = broker.devices.len().max(1) as u64;
        let device = broker.devices.keys().nth((hash % devices) as usize);
        let shards: Vec<_> = shards
            .iter()
            .filter(|shard| Some(&shard.device) == device)
            .collect();
        // The rest of the hash: its remainder is the same for all of a device.
        let index = (hash / devices) % shards.len().max(1) as u64;
        let shard = shards
            .get(index as usize)
            .ok_or_else(|| invalid(name, "device has no shards"))?;
        let label = crate::log_label(id);
        Ok(PartitionPlacement {
            topic: format!("l-{label}"),
            partition: 0,
            retention: crate::TopicRetention::default(),
            retention_revision: None,
            deduplication: None,
            delay: None,
            producer_idle_secs: crate::schema::default_producer_idle(),
            shard: shard.id,
            device: shard.device.clone(),
            directory: broker
                .device(&shard.device)?
                .root
                .join(crate::LOG_DIRECTORY)
                .join(label),
        })
    }

    /// Application shard IDs of one configured broker, in configured order.
    pub fn shard_ids(&self, name: &str) -> Result<Vec<u32>, ConfigError> {
        Ok(self
            .broker_shards(name)?
            .iter()
            .map(|shard| shard.id)
            .collect())
    }

    /// Whether the process may open the files of every storage controller, the
    /// lock of every configured partition, and the connections of every client.
    /// A broker without a descriptor for a file it needs stops, so it must not
    /// come to that.
    fn check_open_files(
        &self,
        broker: &Broker,
        host: &HostResources,
        name: &str,
    ) -> Result<(), ConfigError> {
        let controllers = broker.devices.values().map(|device| {
            let handles = device.workers.open_handles as u64;
            (&device.controller, handles)
        });
        let controllers: BTreeMap<_, _> = controllers.collect();
        let topics = self.deployment.topics.values();
        let locks = topics.map(|topic| u64::from(topic.partitions)).sum();
        let clients = self.deployment.limits.max_clients as u64;
        let needed = controllers
            .into_values()
            .chain([locks, clients.saturating_mul(CLIENT_FILES), OWN_FILES])
            .fold(0, u64::saturating_add);
        if needed > host.open_files {
            return Err(invalid(
                name,
                format!(
                    "the broker may need {needed} open files, and this process may have {}. \
                     Raise that limit (LimitNOFILE= in systemd, ulimit -Hn in a shell), or \
                     lower open_handles of the storage workers, max_clients, or the partitions \
                     of the topics",
                    host.open_files
                ),
            ));
        }
        Ok(())
    }

    /// Application shards of one configured broker.
    fn broker_shards(&self, name: &str) -> Result<&[crate::Shard], ConfigError> {
        self.shards
            .get(name)
            .map(Vec::as_slice)
            .ok_or_else(|| invalid(name, "unknown broker"))
    }

    /// The shards and workers of each storage controller. Limits too low for
    /// the shards that share them are raised: each shard needs room for two
    /// jobs and for a write of the largest append.
    fn controller_plans(&self, name: &str) -> Result<Vec<ControllerPlan>, ConfigError> {
        let broker = self.deployment.broker(name)?;
        let shards = self.broker_shards(name)?;
        let mut pools = BTreeMap::<String, ControllerPlan>::new();
        for shard in shards {
            let device = broker.device(&shard.device)?;
            pools
                .entry(device.controller.clone())
                .or_insert_with(|| ControllerPlan {
                    name: device.controller.clone(),
                    shards: Vec::new(),
                    workers: device.workers.clone(),
                })
                .shards
                .push(shard.id);
        }
        for pool in pools.values_mut() {
            let count = pool.shards.len();
            let w = &mut pool.workers;
            require(
                w.open_handles >= count && w.progress_bytes / count as u64 > 0,
                name,
                "controller must reserve handles and progress bytes for every assigned shard",
            )?;
            // One job may keep its result while it asks for the next.
            w.queued_jobs = w.queued_jobs.max(2 * count);
            w.progress_jobs = w.progress_jobs.max(2 * count);
            // A write keeps its records and a direct I/O image of them.
            let share = (self.deployment.max_append_bytes())
                .saturating_mul(2)
                .saturating_add(WRITE_FRAMING_BYTES);
            w.queued_bytes = w.queued_bytes.max(share.saturating_mul(count as u64));
            require(
                usize::try_from(w.queued_bytes).is_ok()
                    && usize::try_from(w.progress_bytes).is_ok(),
                name,
                "controller byte limits exceed native address space",
            )?;
        }
        Ok(pools.into_values().collect())
    }
}

/// Each storage controller's worker CPUs, checked once per controller.
fn check_controllers(
    broker: &Broker,
    host: &HostResources,
    pinned: &mut BTreeSet<u32>,
    name: &str,
) -> Result<(), ConfigError> {
    let mut controllers = BTreeSet::new();
    for device in broker.devices.values() {
        require(
            device.workers.backend != IoBackend::Aio || host.linux_aio,
            name,
            "Linux AIO requested but unsupported on this host",
        )?;
        if controllers.insert(&device.controller) {
            for cpu in device
                .workers
                .cpus
                .iter()
                .chain(device.workers.progress_cpu.iter())
                .chain(device.workers.aio_cpu.iter())
            {
                check_affinity(
                    &Affinity {
                        cpu: Some(*cpu),
                        numa_node: None,
                    },
                    host,
                    pinned,
                    name,
                )?;
            }
        }
    }
    Ok(())
}

/// Check one thread's placement. `pinned` holds the CPUs that the broker
/// already gave away.
fn check_affinity(
    affinity: &Affinity,
    host: &HostResources,
    pinned: &mut BTreeSet<u32>,
    path: &str,
) -> Result<(), ConfigError> {
    if let Some(cpu) = affinity.cpu {
        let node = host
            .cpus
            .get(&cpu)
            .ok_or_else(|| invalid(path, format!("CPU {cpu} is outside process restrictions")))?;
        require(
            pinned.insert(cpu),
            path,
            "explicit thread CPU assignments overlap",
        )?;
        if let Some(expected) = affinity.numa_node {
            require(
                *node == Some(expected) && host.memory_nodes.contains(&expected),
                path,
                "CPU locality is unknown, mismatched or outside memory restrictions",
            )?;
        }
    } else {
        require(
            affinity.numa_node.is_none(),
            path,
            "NUMA placement requires an explicit CPU",
        )?;
    }
    Ok(())
}

/// Automatic read windows take this share of host memory per broker. A
/// sixteenth slowed consumers that lag behind 100 partitions: with ~830 MiB
/// per shard they read 149-158k records/s, with 85 MiB 161-166k/s.
const AUTO_READ_SHARE: u64 = 128;
/// Smallest automatic read window of a shard.
const AUTO_READ_FLOOR: u64 = 64 * 1024 * 1024;

/// Each shard's read window. `Auto` splits a 128th of host memory evenly
/// across the broker's shards, at least `AUTO_READ_FLOOR` each. A
/// NUMA-placed shard's window also fits the room its pool has left.
fn read_windows(
    broker: &Broker,
    shards: &[crate::Shard],
    host: &HostResources,
    name: &str,
) -> Result<Vec<u64>, ConfigError> {
    let count = u64::try_from(shards.len()).unwrap_or(u64::MAX).max(1);
    let share = (host.memory_bytes / AUTO_READ_SHARE / count).max(AUTO_READ_FLOOR);
    // Each pool's bytes left after fixed reservations, and its automatic shards.
    let mut room = BTreeMap::<u32, (u64, u64)>::new();
    for pool in &broker.topology.memory_pools {
        room.insert(pool.numa_node, (pool.bytes, 0));
    }
    for shard in shards {
        if let Some(node) = shard.affinity.numa_node
            && let Some((left, automatic)) = room.get_mut(&node)
        {
            *left = left.saturating_sub(shard.budget.reserved_bytes().unwrap_or(u64::MAX));
            *automatic += u64::from(shard.budget.read_bytes == crate::ReadBytes::Auto);
        }
    }
    shards
        .iter()
        .map(
            |shard| match (shard.budget.read_bytes, shard.affinity.numa_node) {
                (crate::ReadBytes::Bytes(bytes), _) => Ok(bytes),
                (crate::ReadBytes::Auto, None) => Ok(share),
                (crate::ReadBytes::Auto, Some(node)) => {
                    let fit = room
                        .get(&node)
                        .map_or(0, |&(left, automatic)| left / automatic.max(1));
                    require(
                        fit > 0,
                        name,
                        "NUMA memory pool leaves no room for a read window",
                    )?;
                    Ok(share.min(fit))
                }
            },
        )
        .collect()
}
