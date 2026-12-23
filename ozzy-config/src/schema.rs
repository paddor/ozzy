use std::collections::BTreeMap;
use std::path::PathBuf;

use ozzy_proto::access::PublicKey;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod keys;
mod read_bytes;
mod topic_class;
pub use read_bytes::ReadBytes;
pub use topic_class::TopicClass;

/// One shared deployment document. Each process selects a named broker.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    /// Cluster identity and explicit broker mode.
    pub cluster: Cluster,
    #[serde(default)]
    /// Deployment-wide topic and partition bounds.
    pub limits: ResourceLimits,
    /// Named broker endpoints and local resources.
    pub brokers: BTreeMap<String, Broker>,
    /// Named topic policies and partition counts.
    pub topics: BTreeMap<String, Topic>,
    /// The class of logs an embedder creates while the broker runs. Omitted
    /// refuses every such log.
    pub logs: Option<LogClass>,
    /// The class of topics created while the broker runs. Omitted refuses
    /// every such topic.
    pub runtime_topics: Option<TopicClass>,
    /// Named administrators. They need brokers with keys.
    #[serde(default)]
    pub admins: BTreeMap<String, Admin>,
}

/// An administrator: every right on every topic, and the only one who
/// changes other principals.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Admin {
    /// The keys the administrator may hold. Two during a rotation.
    #[serde(deserialize_with = "keys::list")]
    pub keys: Vec<PublicKey>,
}

/// One class for every log created at run time. Such a log has one
/// partition, one writer, and no retention policy, deduplication or delay
/// of its own. The class is fixed while any of its logs exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogClass {
    /// Physical bytes per segment file of a log that names no size of its
    /// own.
    #[serde(default = "default_log_segment_bytes")]
    pub segment_bytes: u64,
    /// Maximum canonical append body.
    #[serde(default = "default_log_append_bytes")]
    pub max_append_bytes: u64,
    /// Logs one broker may hold at once.
    pub max_logs: usize,
}

impl LogClass {
    /// Whether a log of this class may have segments of `bytes`: at least
    /// 1 MiB, aligned to 4 KiB, and twice the class's append bound.
    pub const fn segment_fits(&self, bytes: u64) -> bool {
        segment_fits(bytes, self.max_append_bytes)
    }
}

/// Whether segments of `segment_bytes` suit appends of `max_append_bytes`:
/// at least 1 MiB, aligned to 4 KiB, and twice the append bound.
pub const fn segment_fits(segment_bytes: u64, max_append_bytes: u64) -> bool {
    segment_bytes >= 1024 * 1024
        && segment_bytes.is_multiple_of(4096)
        && max_append_bytes <= segment_bytes / 2
}

/// Deployment authority, independent of local topology.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cluster {
    /// Optional constraint on the identity generated at explicit initialization.
    pub id: Option<Uuid>,
    /// Single-broker or fixed-three deployment; never inferred from reachability.
    pub mode: DeploymentMode,
    /// Disagreement between broker clocks that clock-driven decisions allow.
    /// A single broker has no peers and ignores it.
    #[serde(default = "default_max_clock_offset_millis")]
    pub max_clock_offset_millis: u64,
    /// The broker of a three-broker deployment that served alone before.
    /// `ozzy expand` turns its single-broker stores into the first copies of
    /// the three; the other two take their history from it.
    #[serde(default)]
    pub expanded_from: Option<String>,
}

const fn default_max_clock_offset_millis() -> u64 {
    1000
}

/// No automatic fallback from three brokers to one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum DeploymentMode {
    /// One locally durable broker, without failover.
    Single,
    /// Three brokers with per-partition quorum replication.
    Three,
}

impl DeploymentMode {
    /// The confirmation policy this mode fixes for every topic: local durable
    /// for one broker, disk quorum for three.
    pub const fn policy(self) -> ozzy_proto::append::Policy {
        match self {
            Self::Single => ozzy_proto::append::Policy::LocalDurable,
            Self::Three => ozzy_proto::append::Policy::QuorumDurable,
        }
    }
}

/// Explicit bounds checked before allocating per-partition state.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResourceLimits {
    /// Maximum named topics.
    pub max_topics: usize,
    /// Maximum partitions across all topics.
    pub max_partitions: usize,
    /// SDK link owners each broker admits at once. Each owner holds one
    /// control and one data connection to every broker, so a process with
    /// one `BrokerLinks` counts once however many readers or writers it runs.
    pub max_clients: usize,
}

impl Default for ResourceLimits {
    fn default() -> Self {
        Self {
            max_topics: 1024,
            max_partitions: 65_536,
            max_clients: 128,
        }
    }
}

/// Broker-local endpoints, devices and execution layout.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Broker {
    /// Optional identity constraint checked during provisioning and restart.
    pub id: Option<Uuid>,
    /// The key this broker proves itself with. Either every broker has one,
    /// and the deployment authenticates everybody, or none has.
    #[serde(default, deserialize_with = "keys::optional")]
    pub public_key: Option<PublicKey>,
    /// Broker-owned control, data, and publication endpoints.
    pub endpoints: Endpoints,
    /// Named storage roots and controller resources.
    pub devices: BTreeMap<String, Device>,
    #[serde(default)]
    /// Local dispatcher, shard, memory, and partition placement.
    pub topology: Topology,
}

/// Each endpoint binds once. Values must also be usable by connecting clients.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoints {
    /// PEER endpoint for SDK control and confirmations.
    pub peer: String,
    /// PEER endpoint for SDK APPENDs and replay data.
    pub data_peer: String,
    /// PUB endpoint for confirmed live consumer records.
    pub reader_pub: String,
    /// Optional PUB endpoint for live follower replication.
    pub follower_pub: Option<String>,
    /// Optional PEER endpoint for the admin console. `ipc://` or `inproc://`
    /// only: it has no authentication, so any client that connects is an admin.
    // TODO(admin-auth): allow TCP once admins authenticate with CURVE keys.
    pub admin: Option<String>,
    /// Optional endpoints for clients on the broker's host, such as a
    /// gateway. The broker binds them beside `peer`, `data_peer`, and
    /// `reader_pub`.
    pub local: Option<LocalEndpoints>,
    /// Optional TCP address the Kafka gateway beside this broker listens
    /// on. All brokers set it, or none.
    pub kafka: Option<String>,
    /// Optional TCP address Kafka clients reach that gateway at, when it
    /// differs from `kafka`.
    pub kafka_advertised: Option<String>,
}

impl Endpoints {
    /// What a client connects to: the control endpoint, the data endpoint,
    /// and a reader endpoint to use instead of the one topic metadata
    /// names. A client `beside` the broker, on its host, takes the local
    /// endpoints when the broker has them.
    pub fn client(&self, beside: bool) -> (&str, &str, Option<&str>) {
        match self.local.as_ref().filter(|_| beside) {
            Some(local) => (&local.peer, &local.data_peer, Some(&local.reader_pub)),
            None => (&self.peer, &self.data_peer, None),
        }
    }

    /// The address Kafka clients reach this broker's gateway at.
    pub fn kafka_address(&self) -> Option<&str> {
        self.kafka_advertised.as_deref().or(self.kafka.as_deref())
    }
}

/// A second endpoint per client-facing socket, for clients on the broker's
/// host. Other hosts and topic metadata keep the broker's main endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LocalEndpoints {
    /// PEER endpoint for SDK control and confirmations.
    pub peer: String,
    /// PEER endpoint for SDK APPENDs and replay data.
    pub data_peer: String,
    /// PUB endpoint for confirmed live consumer records.
    pub reader_pub: String,
}

/// Persistent topic attributes and bounded APPEND admission.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Topic {
    /// Optional persistent topic identity constraint.
    pub id: Option<Uuid>,
    #[serde(default = "default_partitions")]
    /// Immutable number of partition journals.
    pub partitions: u32,
    #[serde(default)]
    /// Seed shared by SDK keyed partition routing.
    pub partitioner_seed: u64,
    #[serde(default = "default_segment_bytes")]
    /// Maximum physical bytes per segment file.
    pub segment_bytes: u64,
    #[serde(default = "default_append_bytes")]
    /// Maximum canonical APPEND body, including descriptors and payload bytes.
    /// Deployment validation caps this at 8 MiB.
    pub max_append_bytes: u64,
    /// Whole-segment retention targets per partition and per broker.
    #[serde(default)]
    pub retention: TopicRetention,
    /// Optional first-wins deduplication and per-partition resource limits.
    /// Omitted preserves every producer's records.
    pub deduplication: Option<TopicDeduplication>,
    /// Optional delayed delivery: producers may give each record a due time.
    /// Omitted refuses scheduled records.
    pub delay: Option<TopicDelay>,
    /// Seconds a producer session may stay unopened and without appends
    /// before the partition leader retires it with its retry results.
    #[serde(default = "default_producer_idle")]
    pub producer_idle_secs: u64,
}

/// Deduplicate event identities within each partition, independently of routing.
/// Live identities are never evicted to admit new events.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TopicDeduplication {
    /// Replicated logical-time window, fixed when the partition is created.
    #[serde(default = "default_dedup_window")]
    pub window_millis: u64,
    /// Maximum live and pending identities in each partition's owner-local index.
    pub max_entries: u64,
    /// Per-partition byte ceiling for index tables, queues, and scratch storage.
    pub max_bytes: u64,
}

impl Default for Topic {
    /// The topic an empty `[topics.<name>]` table configures.
    fn default() -> Self {
        Self {
            id: None,
            partitions: default_partitions(),
            partitioner_seed: 0,
            segment_bytes: default_segment_bytes(),
            max_append_bytes: default_append_bytes(),
            retention: TopicRetention::default(),
            deduplication: None,
            delay: None,
            producer_idle_secs: default_producer_idle(),
        }
    }
}

impl Topic {
    /// The fixed maximum delay in milliseconds, when delay is enabled.
    pub fn delay_max_millis(&self) -> Option<std::num::NonZeroU64> {
        self.delay.and_then(TopicDelay::max_millis)
    }
}

/// Hold scheduled records until their absolute due times.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TopicDelay {
    /// Maximum seconds between acceptance and due time, fixed when the
    /// partition is created.
    pub max_secs: u64,
    /// Maximum held records per partition. Admission backs off when full.
    #[serde(default = "default_delay_entries")]
    pub max_entries: u64,
}

impl TopicDelay {
    /// The maximum delay in milliseconds. `None` for a zero or overflowing
    /// `max_secs`, which validation refuses.
    pub fn max_millis(self) -> Option<std::num::NonZeroU64> {
        self.max_secs
            .checked_mul(1000)
            .and_then(std::num::NonZeroU64::new)
    }
}

const fn default_delay_entries() -> u64 {
    100_000
}

/// Upper bound on `delay.max_entries`, the canonical per-partition limit.
pub const MAX_DELAY_ENTRIES: u64 = 1 << 32;

const fn default_dedup_window() -> u64 {
    300_000
}

pub(crate) const fn default_producer_idle() -> u64 {
    7 * 24 * 60 * 60
}

/// Optional age and stored segment capacity targets. Either limit expires the
/// oldest sealed prefix; omitted limits keep history indefinitely.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TopicRetention {
    /// Positive age in seconds, using broker append timestamps.
    pub max_age_secs: Option<u64>,
    /// Positive selected segment capacities, including the active segment.
    pub max_bytes: Option<u64>,
}

/// Maximum configured broker APPEND message and canonical body size.
pub const MAX_APPEND_BYTES: u64 = 8 * 1024 * 1024;

/// Upper bound on `limits.max_clients`.
pub const MAX_CLIENTS: usize = 4096;

/// Segments one partition journal holds. Near this limit a partition refuses
/// new records, so a retention byte target may cover at most seven eighths.
pub const MAX_PARTITION_SEGMENTS: usize = 256;

const fn default_partitions() -> u32 {
    16
}

const fn default_segment_bytes() -> u64 {
    256 * 1024 * 1024
}

const fn default_append_bytes() -> u64 {
    MAX_APPEND_BYTES
}

const fn default_log_segment_bytes() -> u64 {
    2 * 1024 * 1024
}

const fn default_log_append_bytes() -> u64 {
    1024 * 1024
}

/// Ozzy-owned CPU affinity. OS identifiers, not hwloc logical indexes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Affinity {
    /// Optional OS CPU ID for this owner thread.
    pub cpu: Option<u32>,
    /// Optional NUMA node constraint for execution and allocation.
    pub numa_node: Option<u32>,
}

/// OMQ I/O threads of a broker that creates its own OMQ context. One thread
/// queued requests near saturation with many partitions.
pub const DEFAULT_OMQ_IO_THREADS: usize = 2;

/// OMQ workers and aggregate network byte limits. Affinity is unsupported.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Omq {
    /// OMQ transport threads per broker. Unset: [`DEFAULT_OMQ_IO_THREADS`]
    /// for the broker's own context, or the thread count of a context the
    /// embedding process supplies. A set count must match a supplied context.
    pub io_threads: Option<usize>,
    /// Optional aggregate incoming network bytes, after transport framing.
    pub ingress: Option<ByteRateLimit>,
    /// Optional aggregate outgoing network bytes, including each fan-out copy.
    pub egress: Option<ByteRateLimit>,
}

/// Network byte allowance shared by the broker's OMQ context.
/// Exhaustion backpressures network I/O. IPC, inproc, and SHM are exempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ByteRateLimit {
    /// Positive sustained refill rate in transport bytes per second.
    pub bytes_per_second: u64,
    /// Positive shared burst allowance. The bucket starts full.
    pub burst_bytes: u64,
}

/// Local topology. An omitted shard list becomes one shard on the sole device.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Topology {
    /// OMQ transport worker configuration.
    pub omq: Omq,
    /// Transport-owner thread affinity.
    pub dispatcher: Affinity,
    /// Application owners; omission selects one on the sole device.
    pub shards: Vec<Shard>,
    /// Explicit NUMA allocation domains.
    pub memory_pools: Vec<MemoryPool>,
    /// Optional overrides of deterministic local partition placement.
    pub partitions: Vec<PartitionOverride>,
}

/// A Ozzy allocation domain, first-touched after thread affinity is installed.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryPool {
    /// NUMA node whose pinned owner first touches the allocation.
    pub numa_node: u32,
    /// Allocation-domain byte allowance.
    pub bytes: u64,
}

/// An application shard hosts many independent partition actors.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Shard {
    /// Broker-local application owner ID, possibly sparse.
    pub id: u32,
    /// Named storage device used by this shard.
    pub device: String,
    #[serde(default)]
    /// Application-owner thread affinity.
    pub affinity: Affinity,
    #[serde(default)]
    /// Independent data and control admission bounds.
    pub budget: QueueBudget,
}

/// Data and control reservations are separate, not overlapping capacities.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct QueueBudget {
    /// Maximum outstanding APPEND reservations on the shard.
    pub append_slots: usize,
    /// Byte allowance for retained data backing.
    pub resident_bytes: u64,
    /// Written operations kept in memory for readers, reserved beside
    /// `resident_bytes`.
    pub read_bytes: ReadBytes,
    /// Independent control-message reservations.
    pub control_slots: usize,
    /// Independent retained control-byte allowance.
    pub control_bytes: u64,
}

impl Default for QueueBudget {
    fn default() -> Self {
        Self {
            append_slots: 8192,
            resident_bytes: 256 * 1024 * 1024,
            read_bytes: ReadBytes::Auto,
            control_slots: 64,
            control_bytes: 1024 * 1024,
        }
    }
}

impl QueueBudget {
    /// Data, control, and fixed read window bytes. An automatic read window
    /// adds its resolved size later. `None` on overflow.
    pub fn reserved_bytes(&self) -> Option<u64> {
        self.resident_bytes
            .checked_add(self.control_bytes)?
            .checked_add(self.read_bytes.fixed())
    }
}

/// Optional broker-local placement. No shard numbers enter SDK metadata.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PartitionOverride {
    /// Configured topic name.
    pub topic: String,
    /// Zero-based topic partition number.
    pub partition: u32,
    /// Configured local owner ID.
    pub shard: u32,
}

/// Storage root and shared controller execution. Roots contain topic/partition.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Device {
    /// Storage root containing topic and partition directories.
    pub root: PathBuf,
    /// Shared physical backend owner name within this broker.
    pub controller: String,
    #[serde(default)]
    /// Controller-wide execution and retention bounds.
    pub workers: StorageWorkers,
}

impl Device {
    /// A device at `root` on `controller` with the default workers.
    pub fn new(root: impl Into<PathBuf>, controller: impl Into<String>) -> Self {
        Self {
            root: root.into(),
            controller: controller.into(),
            workers: StorageWorkers::default(),
        }
    }
}

/// Pool sharing is by controller within one broker, not by partition.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct StorageWorkers {
    /// Explicit physical file execution backend.
    pub backend: IoBackend,
    /// Ordinary blocking helper workers per controller.
    pub write_threads: usize,
    /// Empty means no pinning; otherwise one CPU per ordinary blocking worker.
    pub cpus: Vec<u32>,
    /// Optional OS CPU for the reserved progress worker.
    pub progress_cpu: Option<u32>,
    /// Optional OS CPU for the Linux AIO submission and completion owner.
    pub aio_cpu: Option<u32>,
    /// Maximum kernel-outstanding direct writes for the AIO backend.
    pub aio_depth: usize,
    /// Maximum ordinary physical jobs across blocking and direct-write workers.
    pub max_inflight: usize,
    /// Total ordinary retained jobs, including queued, running and unread results.
    pub queued_jobs: usize,
    /// Ordinary retained physical-job byte allowance.
    pub queued_bytes: u64,
    /// Independent retained progress-job reservations.
    pub progress_jobs: usize,
    /// Independent retained progress-job byte allowance.
    pub progress_bytes: u64,
    /// Maximum backend-owned open file and directory handles.
    pub open_handles: usize,
}

impl Default for StorageWorkers {
    fn default() -> Self {
        Self {
            backend: IoBackend::default(),
            write_threads: 2,
            cpus: Vec::new(),
            progress_cpu: None,
            aio_cpu: None,
            aio_depth: 1,
            max_inflight: 64,
            queued_jobs: 256,
            queued_bytes: 128 * 1024 * 1024,
            progress_jobs: 8,
            progress_bytes: 8 * 1024 * 1024,
            open_handles: 4096,
        }
    }
}

/// File execution backend. No implicit fallback or `io_uring` default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum IoBackend {
    /// Linux AIO direct writes with bounded blocking file helpers.
    Aio,
    /// Explicit bounded blocking workers for all file operations.
    Pool,
}

impl Default for IoBackend {
    fn default() -> Self {
        if cfg!(target_os = "linux") {
            Self::Aio
        } else {
            Self::Pool
        }
    }
}
