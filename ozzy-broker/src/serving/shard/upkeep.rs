//! What the shard does for its device beside serving.

use super::reserve::{self, Reserve};
use super::storage_check::StorageCheck;
use super::{Context, Duration, PartitionActors, PartitionStatus, partitions::Partitions};
use crate::StorageCheckPace;
use ozzy_proto::GroupId;
use ozzy_runtime::replica_actor::CheckpointWait;

pub(super) struct Upkeep {
    reserve: Reserve,
    /// Absent unless the configuration asks for it.
    check: Option<StorageCheck>,
}

impl Upkeep {
    pub(super) fn new(reserve: reserve::File, check: Option<StorageCheckPace>) -> Self {
        Self {
            reserve: Reserve::new(reserve),
            check: check.map(StorageCheck::new),
        }
    }

    /// Do what is due. The reserve is for stores that still open until the
    /// shard's `logs_settled`.
    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        now: Duration,
        (actors, partitions): (&mut PartitionActors, &Partitions),
        logs_settled: bool,
    ) {
        if logs_settled {
            let waits = || partitions.iter().any(|it| lacks_room(actors, it.group));
            self.reserve.poll(cx, now, waits);
        }
        if let Some(check) = &mut self.check {
            let groups = || partitions.iter().map(|it| it.group).collect();
            check.poll(cx, now, actors, groups);
        }
    }

    /// When it has to be polled again without a wakeup.
    pub(super) fn next_deadline(&self, logs_settled: bool) -> Option<Duration> {
        let reserve = self.reserve.next_deadline().filter(|_| logs_settled);
        let check = self.check.as_ref().and_then(StorageCheck::next_deadline);
        reserve.into_iter().chain(check).min()
    }
}

/// Whether the copy of `group` waits for room on the device.
fn lacks_room(actors: &PartitionActors, group: GroupId) -> bool {
    let Some(PartitionStatus::Replicated(status)) = actors.status(group) else {
        return false;
    };
    status.checkpoint_wait == Some(CheckpointWait::Room)
}
