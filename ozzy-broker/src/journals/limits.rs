use crate::StartupError;
use ozzy_config::{BrokerPlan, ControllerPlan, IoBackend, PartitionPlacement, ValidatedDeployment};
use ozzy_journal::operation::OperationLimits;
use ozzy_journal_segment::{
    CanonicalRecoveryLimits, CheckpointLimits, DecodeLimits, ENTRY_HEADER_BYTES, GROUP_SEAL_BYTES,
    GroupIdentity, IndexBuildLimits, JournalLimits, MetadataLimits, PartitionReadLimits,
    SEGMENT_HEADER_BYTES, SegmentOptions, SegmentWriteMode, WRITE_GROUP_ALIGNMENT,
};
use ozzy_replication::PipelineLimits;
use ozzy_runtime::replica_journal::{DedupLimits, DelayLimits, OwnedConfig};

const CORE_CHECKPOINT_BYTES: usize = 32 * 1024 * 1024;

/// Finite journal work bounds. Shared shard admission bounds aggregate live requests.
pub(crate) struct Settings {
    limits: JournalLimits,
    recovery: CanonicalRecoveryLimits,
    pipeline: PipelineLimits,
    reads: PartitionReadLimits,
    clients: usize,
}

/// The sizes one partition's bounds derive from, and how many partitions
/// share its shard's budgets.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Shape {
    /// Maximum canonical append body.
    pub(crate) max_append_bytes: u64,
    /// Maximum physical bytes per segment file.
    pub(crate) segment_bytes: u64,
    /// Partitions the shard's budgets are split across.
    pub(crate) sharers: usize,
}

impl Shape {
    /// The shape of a configured topic partition: it shares its shard with
    /// the other configured partitions placed there.
    pub(crate) fn topic(
        deployment: &ValidatedDeployment,
        plan: &BrokerPlan,
        placement: &PartitionPlacement,
    ) -> Result<Self, StartupError> {
        let topic = deployment.deployment().topic(&placement.topic)?;
        Ok(Self {
            max_append_bytes: topic.max_append_bytes,
            segment_bytes: topic.segment_bytes,
            sharers: placed(plan, placement.shard).max(1),
        })
    }

    /// The shape of a runtime log or a runtime topic partition, with the
    /// sizes its record fixed: it shares its shard with the configured
    /// partitions there and an even part of each runtime class's bound,
    /// the catalog topic's partition included.
    pub(crate) fn runtime(
        deployment: &ValidatedDeployment,
        plan: &BrokerPlan,
        placement: &PartitionPlacement,
        (max_append_bytes, segment_bytes): (u64, u64),
    ) -> Self {
        let config = deployment.deployment();
        let bound = config.logs.map_or(0, |logs| logs.max_logs)
            + config
                .catalog_class()
                .map_or(0, |class| class.max_partitions + 1);
        Self {
            max_append_bytes,
            segment_bytes,
            sharers: placed(plan, placement.shard) + bound.div_ceil(plan.shards.len().max(1)),
        }
    }
}

/// Configured partitions placed on `shard`.
fn placed(plan: &BrokerPlan, shard: u32) -> usize {
    plan.partitions
        .iter()
        .filter(|partition| partition.shard == shard)
        .count()
}

impl Settings {
    pub(crate) fn new(
        deployment: &ValidatedDeployment,
        plan: &BrokerPlan,
        placement: &PartitionPlacement,
        shape: Shape,
    ) -> Result<Self, StartupError> {
        let error =
            |reason: &str| StartupError::Runtime(format!("partition {placement}: {reason}"));
        let execution = execution(plan, placement, shape)?;
        let sizes = Sizes::check(shape, &execution).map_err(error)?;
        let pipeline = PipelineLimits {
            max_operations: sizes.operations,
            max_body_bytes: sizes.body,
        };
        let mut snapshot = CanonicalRecoveryLimits::default().snapshot;
        snapshot.max_snapshot_bytes = core_checkpoint_bytes().map_err(error)?;
        let checkpoint =
            checkpoint_limits(placement, sizes).map_err(|failure| error(&failure.to_string()))?;
        let index = IndexBuildLimits {
            max_entry_buffer_bytes: INDEX_ENTRY_BUFFER_BYTES,
            max_merge_fan_in: 8,
            max_resident_bytes: 0,
            ..IndexBuildLimits::default()
        };
        let limits = sizes.journal_limits(shape, execution.direct, checkpoint);
        limits
            .validate_backend(execution.backend, execution.lane, &placement.directory)
            .map_err(|failure| error(&failure.to_string()))?;
        let recovery = CanonicalRecoveryLimits {
            retained_identities: 4096,
            accepted_transitions: pipeline.backup().max_operations,
            checkpoint,
            index,
            snapshot,
            ..CanonicalRecoveryLimits::default()
        };
        Ok(Self {
            limits,
            recovery,
            pipeline,
            reads: reader_limits(
                index,
                execution.resident_operations,
                execution.resident_bytes,
            ),
            clients: deployment.deployment().limits.max_clients,
        })
    }

    pub(crate) fn config<C>(
        self,
        placement: &PartitionPlacement,
        identity: GroupIdentity,
        configuration: C,
    ) -> OwnedConfig<C> {
        OwnedConfig {
            root: placement.directory.clone(),
            identity,
            configuration,
            limits: self.limits,
            recovery: self.recovery,
            delay: delay_limits(placement),
            deduplication: self.deduplication(placement),
            // Native intake arenas, plus the actor's own receive, transfer,
            // and bootstrap leases.
            append_buffers: crate::serving::native_arenas(self.clients) + 32,
            append_limits: self.pipeline,
            writeback: self.pipeline,
            write_group_bytes: self.pipeline.max_body_bytes,
            reads: self.reads,
            producer_idle: Some(std::time::Duration::from_secs(placement.producer_idle_secs)),
        }
    }

    /// Whether the partition's deduplication bounds, if it has any, can
    /// size its identity index.
    pub(crate) fn deduplication_fits(&self, placement: &PartitionPlacement) -> bool {
        self.deduplication(placement)
            .is_none_or(|limits| limits.validate().is_ok())
    }

    /// The identity index this partition reserves, sized for its pipeline.
    fn deduplication(&self, placement: &PartitionPlacement) -> Option<DedupLimits> {
        placement.deduplication.map(|policy| {
            ozzy_runtime::replica_journal::dedup_limits(
                policy.window_millis,
                policy.max_entries as usize,
                policy.max_bytes as usize,
                self.limits.operations.max_records,
                self.pipeline,
            )
        })
    }
}

/// Derive every local partition's journal bounds as startup would, so a
/// deployment that cannot open fails before provisioning writes anything.
pub fn check_partition_limits(
    deployment: &ValidatedDeployment,
    plan: &BrokerPlan,
) -> Result<(), StartupError> {
    for placement in &plan.partitions {
        let shape = Shape::topic(deployment, plan, placement)?;
        let settings = Settings::new(deployment, plan, placement, shape)?;
        let Some(limits) = settings.deduplication(placement) else {
            continue;
        };
        if limits.validate().is_err() {
            let (entries, partition) = (limits.entries, placement.partition);
            let reason = match limits.required_bytes() {
                Some(needed) if needed > limits.bytes => format!(
                    "max_entries {entries} needs at least {needed} bytes on partition \
                     {partition}, not {}",
                    limits.bytes
                ),
                None => format!("max_entries {entries} needs more bytes than fit in memory"),
                Some(_) => format!("partition {partition} cannot size its identity index"),
            };
            return Err(ozzy_config::ConfigError::Invalid {
                path: format!("topics.{}.deduplication.max_bytes", placement.topic),
                reason,
            }
            .into());
        }
    }
    Ok(())
}

/// Sorted index entries one build holds before it writes a staging run. A segment
/// of small records has far more entry bytes than a physical transfer holds, and
/// each run is a file that later merges must read and rewrite.
const INDEX_ENTRY_BUFFER_BYTES: usize = 1024 * 1024;

/// Checked write path sizes of one partition, from its shape and its share of
/// the device lane.
#[derive(Debug, Clone, Copy)]
struct Sizes {
    operations: usize,
    body: usize,
    segment: usize,
    /// Physical transfer size.
    chunk: usize,
    /// Directory entries one listing may return.
    directory_entries: usize,
    /// Directory name bytes one listing may return.
    directory_name_bytes: usize,
}

impl Sizes {
    fn check(shape: Shape, execution: &Execution) -> Result<Self, &'static str> {
        let native = |bytes| usize::try_from(bytes).map_err(|_| "byte limit overflow");
        let (data, progress) = share_bytes(execution.backend, execution.lane)
            .map_err(|_| "device lane outside its backend")?;
        let operations = execution.operations;
        let body = native(shape.max_append_bytes)?;
        let segment = native(shape.segment_bytes)?;
        if body < 1024 || operations == 0 {
            return Err("journal needs at least 1 KiB APPEND and one operation");
        }
        check_write(operations, body, segment, data)?;
        let chunk = (progress / 4).min(64 * 1024) / WRITE_GROUP_ALIGNMENT * WRITE_GROUP_ALIGNMENT;
        if chunk < WRITE_GROUP_ALIGNMENT {
            return Err("backend progress share cannot fit a segment transfer");
        }
        Ok(Self {
            operations,
            body,
            segment,
            chunk,
            directory_entries: (progress / 256).min(1024),
            directory_name_bytes: (progress / 4).min(64 * 1024),
        })
    }

    fn journal_limits(
        self,
        shape: Shape,
        direct: bool,
        checkpoint: CheckpointLimits,
    ) -> JournalLimits {
        JournalLimits {
            metadata: MetadataLimits {
                max_manifest_bytes: 64 * 1024,
                max_segments: ozzy_config::MAX_STORE_SEGMENTS,
            },
            decode: DecodeLimits {
                max_groups: self.segment / WRITE_GROUP_ALIGNMENT,
                max_entries: self.operations,
                max_entry_bytes: self.body + ENTRY_HEADER_BYTES + 7,
                max_decoded_body_bytes: self.body,
                max_group_decoded_body_bytes: self.body,
                max_segment_decoded_body_bytes: self.segment,
            },
            operations: OperationLimits {
                max_body_bytes: self.body,
                max_records: 2048,
                max_payload_bytes: self.body,
                ..OperationLimits::default()
            },
            checkpoint,
            io: SegmentOptions {
                max_segment_bytes: shape.segment_bytes,
                chunk_bytes: self.chunk,
                direct,
                write_mode: SegmentWriteMode::DataSync,
            },
            directory_entries: self.directory_entries,
            directory_name_bytes: self.directory_name_bytes,
        }
    }
}

// Three in-flight APPENDs can move writeback ahead of PUB. Keep recent
// written operations in RAM for live reader publication. Share the existing
// read allowance with compact sealed indexes so repair pages avoid rescans.
fn reader_limits(
    index: IndexBuildLimits,
    max_resident_operations: usize,
    max_resident_bytes: usize,
) -> PartitionReadLimits {
    let cached_index_bytes = (max_resident_bytes / 2).min(2 * 1024 * 1024);
    PartitionReadLimits {
        index: IndexBuildLimits {
            max_resident_bytes: max_resident_bytes - cached_index_bytes,
            ..index
        },
        max_resident_operations,
        cached_index_bytes,
        cached_indexes: 4,
        concurrent_reads: 2,
    }
}

/// What a partition gets of its device and its shard.
struct Execution {
    /// Of the whole controller. The shard has the share of `lane`.
    backend: ozzy_io::Limits,
    lane: usize,
    direct: bool,
    /// Most operations in flight.
    operations: usize,
    resident_operations: usize,
    resident_bytes: usize,
}

fn execution(
    plan: &BrokerPlan,
    placement: &PartitionPlacement,
    shape: Shape,
) -> Result<Execution, StartupError> {
    let error = |reason: &str| StartupError::Runtime(format!("partition {placement}: {reason}"));
    let native = |bytes| usize::try_from(bytes).map_err(|_| error("byte limit overflow"));
    let shard = plan
        .shards
        .iter()
        .find(|shard| shard.id == placement.shard)
        .ok_or_else(|| error("missing application shard"))?;
    let (controller, lane) =
        controller_lane(plan, placement.shard).ok_or_else(|| error("missing device controller"))?;
    let backend = backend_limits(controller).map_err(error)?;
    let partitions = shape.sharers.max(1);
    Ok(Execution {
        backend,
        lane,
        direct: controller.workers.backend == IoBackend::Aio,
        operations: shard.budget.append_slots.min(256),
        // Partitions split the shard's read window. Retained operations pin
        // admission buffers; the shard owner reserves `read_slots` more.
        resident_operations: (crate::shards::read_slots(shard.read_bytes) / partitions).max(1),
        resident_bytes: native(shard.read_bytes)? / partitions,
    })
}

/// The device controller serving `shard`, and the shard's lane on it.
fn controller_lane(plan: &BrokerPlan, shard: u32) -> Option<(&ControllerPlan, usize)> {
    plan.controllers.iter().find_map(|controller| {
        let lane = controller.shards.iter().position(|id| *id == shard)?;
        Some((controller, lane))
    })
}

/// One controller's shared backend budget, split later across its lanes.
fn backend_limits(controller: &ControllerPlan) -> Result<ozzy_io::Limits, &'static str> {
    let bytes = |value: u64| usize::try_from(value).map_err(|_| "byte limit overflow");
    ozzy_io::Limits {
        shards: controller.shards.len(),
        data: ozzy_io::Quota {
            operations: controller.workers.queued_jobs,
            bytes: bytes(controller.workers.queued_bytes)?,
        },
        progress: ozzy_io::Quota {
            operations: controller.workers.progress_jobs,
            bytes: bytes(controller.workers.progress_bytes)?,
        },
    }
    .validate()
    .map_err(|_| "invalid shared backend budget")
}

/// Data and progress byte shares of one device lane.
fn share_bytes(backend: ozzy_io::Limits, lane: usize) -> std::io::Result<(usize, usize)> {
    let data = backend.share(lane, ozzy_io::Class::Data)?;
    let progress = backend.share(lane, ozzy_io::Class::Progress)?;
    Ok((data.bytes, progress.bytes))
}

fn check_write(
    operations: usize,
    body: usize,
    segment: usize,
    data: usize,
) -> Result<(), &'static str> {
    // Raw groups retain bodies, framing and a backend direct-I/O staging
    // image. Reserve doubling growth for reused framing and descriptor Vecs.
    // This is conservative across both pool and AIO execution.
    let framing = operations
        .checked_mul(ENTRY_HEADER_BYTES + 7)
        .and_then(|value| value.checked_add(GROUP_SEAL_BYTES + WRITE_GROUP_ALIGNMENT))
        .ok_or("physical framing limit overflow")?;
    let physical = body
        .checked_add(framing)
        .ok_or("physical group limit overflow")?;
    let required = body
        .checked_mul(2)
        .and_then(|value| value.checked_add(framing.checked_mul(3)?))
        .and_then(|value| value.checked_add(operations.checked_mul(256)?))
        .and_then(|value| value.checked_add(16 * 1024))
        .ok_or("backend staging limit overflow")?;
    if required > data || physical > segment.saturating_sub(SEGMENT_HEADER_BYTES) {
        return Err("APPEND framing and backend staging exceed the device or segment budget");
    }
    Ok(())
}

/// Core image bound: fixed metadata room and every retry span the canonical
/// limit allows. Held scheduled records stay in segment indexes.
fn core_checkpoint_bytes() -> Result<usize, &'static str> {
    ozzy_runtime::replica_journal::retry_span_snapshot_bytes()
        .and_then(|spans| spans.checked_add(CORE_CHECKPOINT_BYTES))
        .ok_or("retry spans overflow the core checkpoint bound")
}

fn delay_limits(placement: &PartitionPlacement) -> Option<DelayLimits> {
    placement
        .delay
        .map(|delay| DelayLimits::new(delay.max_entries))
}

fn checkpoint_limits(
    placement: &PartitionPlacement,
    sizes: Sizes,
) -> Result<CheckpointLimits, ozzy_journal_segment::CheckpointError> {
    CheckpointLimits::for_canonical_image(
        core_checkpoint_bytes()
            .map_err(|_| ozzy_journal_segment::CheckpointError::LengthOverflow)?,
        placement
            .deduplication
            .map_or(0, |policy| policy.max_entries),
        (sizes.directory_entries, sizes.directory_name_bytes),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn checkpoint_bound_covers_every_retry_span() {
        // Every retry span fits, so retirement never builds an image past the
        // bound.
        let spans = 1_048_576 * 40;
        assert_eq!(
            core_checkpoint_bytes().unwrap(),
            CORE_CHECKPOINT_BYTES + spans
        );
    }

    /// The shards of a disk split its job budget. The default one must hold
    /// each shard's largest write, however many there are.
    #[test]
    fn any_number_of_shards_fits_the_default_device_budget() {
        for shards in [1, 2, 8, 9, 16, 64] {
            let shard =
                |id| format!("[[brokers.b.topology.shards]]\nid = {id}\ndevice = \"ssd\"\n");
            let shard_tables = (0..shards).map(shard).collect::<Vec<_>>().concat();
            let config = format!(
                "[cluster]\nmode = \"single\"\n\
                 [brokers.b.endpoints]\npeer = \"inproc://peer\"\n\
                 data_peer = \"inproc://data\"\nreader_pub = \"inproc://pub\"\n\
                 [brokers.b.devices.ssd]\nroot = \"/data\"\ncontroller = \"ssd\"\n\
                 {shard_tables}[topics.orders]\npartitions = {shards}\n"
            );
            let deployment = ozzy_config::Deployment::parse(&config).unwrap();
            let deployment = deployment.validate().unwrap();
            let host = ozzy_config::HostResources {
                cpus: (0..64).map(|cpu| (cpu, None)).collect(),
                memory_nodes: BTreeSet::new(),
                memory_bytes: 256 << 30,
                open_files: 1 << 20,
                linux_aio: true,
            };
            let plan = deployment.broker_plan("b", &host).unwrap();
            check_partition_limits(&deployment, &plan)
                .unwrap_or_else(|error| panic!("{shards} shards: {error}"));
        }
    }

    #[test]
    fn the_smallest_automatic_window_keeps_two_maximum_appends_per_partition_pair() {
        let append = 8 * 1024 * 1024;
        let window = 64 * 1024 * 1024 / 2;
        let limits = reader_limits(IndexBuildLimits::default(), 128, window);
        assert!(limits.index.max_resident_bytes >= 2 * append + 512 * 1024);
        assert_eq!(
            limits.index.max_resident_bytes + limits.cached_index_bytes,
            window
        );
    }
}
