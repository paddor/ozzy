//! Timed workload configuration: validated arguments and the run sizes
//! derived from them. A run measures Ozzy brokers or one external system.

use ozzy_journal::operation::OperationLimits;
use ozzy_proto::{GroupId, MessageId};

use super::super::{Args, Result, System, error};
use ozzy_runtime::replicated::Policy;

mod limits;
mod memory;
#[cfg(test)]
mod tests;
mod validate;

pub(super) fn sdk_batch_target(args: &Args) -> usize {
    (args.writer_batch_target_kib as usize * 1024).max(args.record_bytes)
}

fn external(args: &Args) -> bool {
    #[cfg(feature = "comparisons")]
    {
        args.external_system.is_some()
    }
    #[cfg(not(feature = "comparisons"))]
    {
        let _ = args;
        false
    }
}

/// Shared topic partitions. External systems refuse every other native option.
fn partition_count(args: &Args) -> Result<usize> {
    if external(args) {
        let mut overrides = args.native.clone();
        overrides.partitions = None;
        if !overrides.is_default() {
            return Err(error(
                "external comparisons cannot configure native resources",
            ));
        }
    }
    Ok(args.native.partitions.unwrap_or(16) as usize)
}

/// Bound byte-targeted SDK groups so raw plus strictly smaller LZ4 fits one
/// indivisible canonical operation and an empty disk segment.
fn operation_limits(args: &Args, writers: usize) -> Result<OperationLimits> {
    let capacity = if external(args) {
        usize::MAX
    } else {
        ozzy_bench::native::segment_body_capacity(
            args.segment_mib * 1024 * 1024,
            args.segment_decoded_mib * 1024 * 1024,
        )
    };
    let (fixed_body_bytes, payload_bytes) = ozzy_bench::native::AppendBudget {
        writers,
        records: args.request_records,
        record_bytes: args.record_bytes,
        target_bytes: sdk_batch_target(args),
        metadata: ozzy_bench::native::AppendMetadata {
            resolved: args.native.dedup_window_secs.is_some(),
            scheduled: args.native.delay_millis.is_some(),
        },
    }
    .bounds(capacity)?;
    // Prepared LZ4 retains its exact block beside the raw canonical view.
    Ok(OperationLimits {
        max_body_bytes: fixed_body_bytes + 2 * payload_bytes,
        max_append_batches: writers,
        max_records: args.request_records,
        max_parts: args.request_records,
        max_payload_bytes: payload_bytes,
        ..OperationLimits::default()
    })
}

impl System {
    pub(in super::super) fn name(self) -> &'static str {
        match self {
            Self::SingleDurable => "single-durable",
            Self::DiskQuorum => "disk-quorum",
        }
    }
    pub(in super::super) fn brokers(self) -> usize {
        if self == Self::DiskQuorum { 3 } else { 1 }
    }
    pub(in super::super) fn policy(self) -> Policy {
        match self {
            Self::SingleDurable => Policy::LocalDurable,
            Self::DiskQuorum => Policy::QuorumDurable,
        }
    }
}

#[derive(Clone)]
pub(super) struct Config {
    pub args: Args,
    pub writers: usize,
    pub workers: usize,
    /// Bounds of one prepared operation.
    pub operation: OperationLimits,
    /// Broker and SDK sizes; an external system has none.
    pub native: Option<super::native::Settings>,
}

impl Config {
    /// Check the arguments of a run and size it before any worker starts.
    pub(super) fn new(mut args: Args) -> Result<Self> {
        #[cfg(feature = "comparisons")]
        if args.external_system.is_some() {
            args.system = args
                .external_policy
                .ok_or_else(|| error("missing external confirmation policy"))?
                .configuration_system();
        }
        let external = external(&args);
        let writers = args.window.unwrap_or(4);
        let workers = args.producer_workers.unwrap_or(1);
        let partitions = partition_count(&args)?;
        validate::reader_groups(&mut args)?;
        let reader_slots = partitions
            .checked_mul(args.readers_per_partition)
            .ok_or_else(|| error("reader subscription count overflow"))?;
        args.reader_workers.get_or_insert(reader_slots.min(4));
        if !external {
            super::native::Settings::check_overrides(&args)?;
        }
        let sizing = validate::Sizing {
            external,
            writers,
            workers,
            partitions,
            reader_slots,
        };
        if !validate::workload_valid(&args, &sizing) {
            return Err(error(
                "invalid timed native workload: one-part records and bounded time required",
            ));
        }
        let operation = operation_limits(&args, writers)?;
        validate::feeds(&args, &sizing)?;
        validate::delay(&args, &sizing)?;
        if !external && !validate::sdk_owner_counts_valid(&args, &sizing) {
            return Err(error(
                "native SDK owner count/request bounds exceeded before initialization",
            ));
        }
        let mut config = Self {
            args,
            writers,
            workers,
            operation,
            native: None,
        };
        if !external {
            config.size_native()?;
        }
        Ok(config)
    }

    /// Size the brokers and SDK clients of an Ozzy run.
    fn size_native(&mut self) -> Result<()> {
        self.native = Some(super::native::Settings::new(&self.args, self.operation)?);
        let clients = super::native::Clients::new(self)?;
        let payload_pools = super::producer::payload_pool_bytes(self)
            .checked_mul(self.writers as u64)
            .ok_or_else(|| error("native workload payload pool overflow"))?;
        self.native
            .as_mut()
            .ok_or_else(|| error("production config lacks native settings"))?
            .install_clients(clients, payload_pools)
    }

    /// How long brokers hold each record, in nanoseconds; zero stores at once.
    pub(super) fn delay_ns(&self) -> u64 {
        self.args.native.delay_millis.unwrap_or(0) * 1_000_000
    }

    pub(super) fn due_tolerance_ns(&self) -> u64 {
        self.args.native.due_tolerance_millis.unwrap_or(0) * 1_000_000
    }

    pub(super) fn logical_writers(&self) -> usize {
        self.args.native.feeds.logical_writers(self.writers)
    }

    pub(super) fn logical_lane(&self, writer: usize) -> usize {
        self.args.native.feeds.logical_lane(writer)
    }

    pub(super) fn feed_partition(&self, lane: usize, partitions: usize) -> usize {
        self.args
            .native
            .feeds
            .partition(lane, self.writers, partitions)
    }
}

pub(super) fn group(args: &Args) -> Result<GroupId> {
    Ok(GroupId::from_bytes(
        *args
            .group
            .ok_or_else(|| error("missing timed group"))?
            .as_bytes(),
    ))
}

pub(super) fn message_id(group: GroupId, lane: usize, sequence: u64) -> MessageId {
    let mut id = *group.as_bytes();
    id[7] ^= lane as u8;
    for (byte, sequence) in id[8..].iter_mut().zip(sequence.to_be_bytes()) {
        *byte ^= sequence;
    }
    MessageId::from_bytes(id)
}

pub(super) fn record_number(lane: usize, sequence: u64) -> Result<u64> {
    if sequence >= (1_u64 << 56) {
        return Err(error("benchmark sequence overflow"));
    }
    Ok((lane as u64) << 56 | sequence)
}
