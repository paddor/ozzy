//! Observability snapshots of a replica actor. None grants authority.

use super::{Duration, ReplicaSnapshot, Scope};
use ozzy_proto::{GroupId, NodeId};
use std::cell::Cell;
use std::rc::Rc;

/// Completed device maintenance work. Observability only; never storage authority.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MaintenanceStatus {
    /// Successfully completed validation commands.
    pub validation_steps: u64,
    /// Captured segment lists fully checked.
    pub validation_cycles: u64,
    /// Segment bytes read by completed validation commands.
    pub validation_read_bytes: u64,
    /// Successfully completed metadata cleanup commands.
    pub metadata_steps: u64,
    /// Successfully completed orphan cleanup commands.
    pub orphan_steps: u64,
    /// File bytes removed by completed cleanup commands.
    pub reclaimed_bytes: u64,
}

impl MaintenanceStatus {
    pub(super) fn observe_reclaimed(&mut self, bytes: u64) {
        self.reclaimed_bytes = self.reclaimed_bytes.saturating_add(bytes);
    }

    pub(super) fn observe_validation(&mut self, step: ozzy_journal_segment::StorageValidationStep) {
        self.validation_steps = self.validation_steps.saturating_add(1);
        self.validation_cycles = self
            .validation_cycles
            .saturating_add(u64::from(step.remaining_segments == 0));
        self.validation_read_bytes = self
            .validation_read_bytes
            .saturating_add(step.checked_bytes);
    }
}

/// One partition's latest status, shared by its actor and scheduler and handed
/// on through recovery replacements. Owned by the shard thread.
pub(super) type SharedStatus = Rc<Cell<ActorStatus>>;

/// Note what the copy with this `status` waits for.
pub(super) fn wait_for(status: &SharedStatus, next: Option<CheckpointWait>) {
    let mut changed = status.get();
    CheckpointWait::change(&mut changed.checkpoint_wait, next);
    status.set(changed);
}

/// One to two times `pause`, for a copy of `group` that waits for room. Copies
/// in other shards may need the same room. Each takes a time of its own, so
/// they do not run out of it together again and again.
pub(super) fn apart(pause: Duration, group: GroupId) -> Duration {
    let own = (u128::from_be_bytes(*group.as_bytes()) % 251) as u32;
    pause.saturating_mul(251 + own) / 251
}

/// What a copy waits for before it can take the checkpoint of its primary, or
/// of the donor it recovers from, or take part in a change of the leader. It
/// keeps what it has and tries again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointWait {
    /// The device has no room for a second log beside the old one, or for the
    /// record of a new view.
    Room,
    /// The shard has no memory for the state in it.
    Memory,
    /// The checkpoint, or the log after it, exceeds this copy's limits, or the
    /// checkpoint has another schema.
    Unfit,
}

impl CheckpointWait {
    /// Let a copy that waited for `current` wait for `next`. The log says so
    /// when it changes, not each time the copy tries again.
    pub(super) fn change(current: &mut Option<Self>, next: Option<Self>) {
        use crate::profiling::{Level, log};
        if *current == next {
            return;
        }
        *current = next;
        match next {
            Some(Self::Room) => log(
                Level::Warn,
                "no room on the device for another log beside the old one, or for a new view; the copy stays behind until there is some",
            ),
            Some(Self::Memory) => log(
                Level::Warn,
                "no memory to take a checkpoint; the copy stays behind until there is some",
            ),
            Some(Self::Unfit) => log(
                Level::Warn,
                "the checkpoint or log offered to this copy exceeds its limits, or has another schema; the copy stays behind",
            ),
            None => log(Level::Info, "the copy no longer waits for a checkpoint"),
        }
    }
}

/// Observability only. A snapshot is never permission to write or emit an ACK.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActorStatus {
    /// Cumulative completed maintenance work since actor creation.
    pub maintenance: MaintenanceStatus,
    /// Latest proposed view, including uninstalled election state.
    pub scope: Scope,
    /// Current normal-core evidence, absent during view change or installation.
    pub normal: Option<ReplicaSnapshot>,
    /// Whether a real journal action is outstanding.
    pub disk_pending: bool,
    /// The primary whose checkpoint the copy needs, since that one retired what
    /// comes next in the copy's log.
    pub behind: Option<NodeId>,
    /// What keeps the copy from taking a checkpoint it needs, if anything does.
    pub checkpoint_wait: Option<CheckpointWait>,
    /// Core readiness plus successful activation of this exact worker generation.
    pub application_ready: bool,
    /// True while the actor loop is running.
    pub running: bool,
}

impl ActorStatus {
    /// Status of an actor that has not started running.
    pub(super) fn initial(scope: Scope) -> Self {
        Self {
            maintenance: MaintenanceStatus::default(),
            scope,
            normal: None,
            disk_pending: false,
            behind: None,
            checkpoint_wait: None,
            application_ready: false,
            running: false,
        }
    }
}
