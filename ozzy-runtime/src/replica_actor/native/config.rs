//! Fixed per-partition native intake resources and their startup checks.

use super::{NativeArenas, NativeIntakeError};
use ozzy_journal::operation::append_metadata_bound;
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, append, data::DataLimits};

/// Fixed per-partition resources. The broker link and its HELLO are shared;
/// journal proposals and logical writer authorization stay on this shard.
#[derive(Clone, Debug)]
pub struct NativeIntakeConfig {
    /// Broker process identity.
    pub local: NodeId,
    /// Immutable partition group.
    pub group: GroupId,
    /// Immutable partition incarnation.
    pub partition: PartitionIncarnation,
    /// Exact configured confirmation boundary.
    pub policy: append::Policy,
    /// Client identities served at the same time, 1..=4096. Each has its own
    /// slot for a refusal.
    pub clients: usize,
    /// Logical writers served at the same time across these clients, 1..=32.
    pub writers: usize,
    /// Full validation limits, independently bounded by journal arenas.
    pub limits: DataLimits,
    /// Reserve canonical outcome/fingerprint space for a dedup-enabled owner.
    /// This sizes arenas; the journal's persisted topic policy owns semantics.
    pub reserve_dedup_results: bool,
    /// Outstanding APPENDs per writer. Each also reserves one separate open slot.
    pub requests_per_writer: usize,
    /// Independent consumer control slots shared by durable progress and group
    /// activation requests; zero disables both services.
    pub progress_requests: usize,
    /// Progress updates one proposal may carry, at most the actor's live
    /// window. Updates that arrive while one is in flight join the next.
    /// One disables batching.
    pub progress_batch: usize,
    /// Slots polled per turn, including blocked destinations.
    pub turn_slots: usize,
}

impl NativeIntakeConfig {
    /// All startup arenas, including independent processing-progress requests.
    pub fn required_buffers(&self) -> Option<usize> {
        self.progress_start()?.checked_add(self.progress_requests)
    }

    /// The first consumer control slot, after every writer's slots and every
    /// client's refusal slot.
    pub(super) fn progress_start(&self) -> Option<usize> {
        self.writers
            .checked_mul(self.requests_per_writer.checked_add(1)?)?
            .checked_add(self.clients)
    }

    /// Canonical body of the largest APPEND. Disk groups store codec metadata
    /// before the exact raw or LZ4 payload.
    fn append_body_bytes(&self) -> Option<usize> {
        let limits = &self.limits;
        append_metadata_bound(1, limits.max_records, self.reserve_dedup_results)?
            .checked_sub(limits.max_records.checked_mul(4)?)?
            .checked_add(limits.max_parts.checked_mul(4)?)?
            .checked_add(limits.envelope.max_payload_bytes)
    }

    /// Whether slot `index` takes APPENDs.
    pub(super) fn appends(&self, index: usize) -> bool {
        let stride = self.requests_per_writer + 1;
        index < self.writers * stride && !index.is_multiple_of(stride)
    }

    /// One slot of each kind: open, APPEND, rejection, and consumer control.
    pub(super) fn slot_kinds(&self) -> impl Iterator<Item = usize> {
        let count = self.required_buffers().unwrap_or(0);
        let writers = self.writers * (self.requests_per_writer + 1);
        let control = count.saturating_sub(self.progress_requests);
        [0, 1, writers, control]
            .into_iter()
            .filter(move |&index| index < count)
    }

    /// Exact arena profile for a startup slot. APPEND slots cover the complete
    /// canonical request. Writer-open slots need at most 65 bytes; independent
    /// rejection slots never prepare a body; consumer control slots hold one
    /// assignment body or a batch of progress bodies. Narrow allocation limits
    /// prevent a small control request from retaining a large cached APPEND
    /// allocation.
    pub fn buffer_limits(&self, index: usize) -> Option<ozzy_replication::PipelineLimits> {
        let count = self.required_buffers()?;
        let stride = self.requests_per_writer.checked_add(1)?;
        if self.requests_per_writer == 0 || index >= count {
            return None;
        }
        let writer_slots = self.writers.checked_mul(stride)?;
        let progress_start = self.progress_start()?;
        if index >= progress_start {
            // Any consumer control arena may carry a batch of progress updates.
            return Some(ozzy_replication::PipelineLimits {
                max_operations: self.progress_batch,
                max_body_bytes: self.progress_batch.checked_mul(98)?,
            });
        }
        let max_body_bytes = if index >= writer_slots {
            1
        } else if index.is_multiple_of(stride) {
            65
        } else {
            self.append_body_bytes()?
        };
        Some(ozzy_replication::PipelineLimits {
            max_operations: 1,
            max_body_bytes,
        })
    }
}

/// Most slots one intake has: enough for [`NativeIntakeConfig::clients`] with a
/// slot for progress and one for a refusal each.
const SLOTS: usize = 16 * 1024;

/// How many slots an intake of `config` has, once `arenas` covers them all.
pub(super) fn validate(
    config: &NativeIntakeConfig,
    arenas: &NativeArenas,
) -> Result<usize, NativeIntakeError> {
    let count = config
        .required_buffers()
        .ok_or(NativeIntakeError::Configuration)?;
    if config.local.as_bytes() == &[0; 16]
        || config.group.as_bytes() == &[0; 16]
        || config.partition.as_bytes() == &[0; 16]
        || !(1..=4096).contains(&config.clients)
        || !(1..=32).contains(&config.writers)
        || config.requests_per_writer == 0
        || config.progress_batch == 0
        || count > SLOTS
        || !(1..=1024).contains(&config.turn_slots)
        || config.limits.max_records == 0
        || config.limits.max_parts == 0
        || config.limits.envelope.max_metadata_bytes < 107
        || !arenas.cover(config)
    {
        return Err(NativeIntakeError::Configuration);
    }
    Ok(count)
}
