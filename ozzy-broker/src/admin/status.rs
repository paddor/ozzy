//! A partition's admin row: actor status, route, and committed facts.

use ozzy_proto::admin::{self, GroupCursor, GroupStatus, PartitionLog};
use ozzy_proto::{GroupId, directory::RouteState};
use ozzy_runtime::replica_actor::{ActorStatus, CheckpointWait, PartitionStatus};
use ozzy_runtime::replica_journal::PartitionFacts;

/// One partition's admin row from its actor status, route, and committed
/// facts.
pub(crate) fn partition_status(
    group: GroupId,
    status: &PartitionStatus,
    route: &RouteState,
    facts: Option<&PartitionFacts>,
) -> admin::PartitionStatus {
    let mut row = admin::PartitionStatus {
        group,
        state: admin::PartitionState::Electing,
        ready: route.leader.is_some(),
        disk_pending: false,
        view: route.view,
        leader: route.leader,
        accepted: 0,
        committed: 0,
        applied: 0,
        pending_operations: 0,
        pending_body_bytes: 0,
        validation_cycles: 0,
        reclaimed_bytes: 0,
        written: 0,
        durable: 0,
        leader_commit: 0,
        followers: Vec::new(),
        log: facts.map(log),
    };
    match status {
        PartitionStatus::Local(snapshot) => {
            row.state = admin::PartitionState::Local;
            row.accepted = snapshot.accepted.op.0;
            row.committed = snapshot.committed.op.0;
            row.applied = snapshot.applied.op.0;
            row.pending_operations = snapshot.pending_operations as u64;
            row.pending_body_bytes = snapshot.pending_body_bytes as u64;
            row.written = snapshot.journal.written.0;
            row.durable = snapshot.journal.durable.0;
            row.leader_commit = snapshot.committed.op.0;
        }
        PartitionStatus::Replicated(status) => {
            row.ready = status.application_ready;
            row.disk_pending = status.disk_pending;
            row.validation_cycles = status.maintenance.validation_cycles;
            row.reclaimed_bytes = status.maintenance.reclaimed_bytes;
            row.state = state(status);
            // Such a copy sends no client to its leader, but knows it.
            row.leader = row.leader.or(status.behind);
            if let Some(normal) = status.normal {
                row.accepted = normal.accepted.op.0;
                row.committed = normal.committed.op.0;
                row.applied = normal.applied.op.0;
                row.pending_operations = normal.pending_operations as u64;
                row.pending_body_bytes = normal.pending_body_bytes as u64;
                row.written = normal.journal.written.0;
                row.durable = normal.journal.durable.0;
                row.leader_commit = normal.known_commit.0;
                row.followers = normal
                    .backups
                    .iter()
                    .flatten()
                    .map(|(id, acknowledged)| (*id, acknowledged.0))
                    .collect();
            }
        }
    }
    row
}

/// What a replicated copy does, whether or not it kept its role meanwhile.
fn state(status: &ActorStatus) -> admin::PartitionState {
    let wait = status.checkpoint_wait.map(|wait| match wait {
        CheckpointWait::Room => admin::CheckpointWait::Room,
        CheckpointWait::Memory => admin::CheckpointWait::Memory,
        CheckpointWait::Unfit => admin::CheckpointWait::Unfit,
    });
    if status.behind.is_some() || wait.is_some() {
        admin::PartitionState::CatchingUp(wait)
    } else if status.normal.is_some() {
        admin::PartitionState::Normal
    } else {
        admin::PartitionState::Electing
    }
}

fn saturate(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// The admin view of a partition's committed state.
fn log(facts: &PartitionFacts) -> PartitionLog {
    PartitionLog {
        first_offset: facts.retained_from.get(),
        next_offset: facts.next_offset.get(),
        producers: u32::try_from(facts.producers).unwrap_or(u32::MAX),
        retention_age_millis: facts.retention.max_age_millis,
        retention_bytes: facts.retention.max_bytes,
        policy_revision: facts.policy_revision,
        segments: facts
            .segments
            .map_or(0, |(count, _)| u32::try_from(count).unwrap_or(u32::MAX)),
        segment_bytes: facts.segments.map_or(0, |(_, bytes)| bytes),
        dedup_entries: facts.dedup.map_or(0, |(entries, _)| saturate(entries)),
        dedup_limit: facts
            .dedup
            .and_then(|(_, limit)| std::num::NonZeroU64::new(saturate(limit))),
        groups: facts
            .groups
            .iter()
            .map(|group| GroupStatus {
                id: group.group,
                name: group.name.clone(),
                revision: group.revision,
                members: group
                    .members
                    .iter()
                    .map(|member| (member.id, member.node))
                    .collect(),
            })
            .collect(),
        cursors: facts
            .sources
            .iter()
            .map(|source| GroupCursor {
                group: source.group,
                member: source.assignment.and_then(|assignment| assignment.member),
                offset: source.progress.map(ozzy_proto::Offset::get),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use admin::PartitionState::{CatchingUp, Electing};
    use ozzy_proto::NodeId;
    use ozzy_replication::Scope;

    #[test]
    fn a_copy_that_catches_up_is_no_election() {
        let idle = ActorStatus {
            maintenance: ozzy_runtime::replica_actor::MaintenanceStatus::default(),
            scope: Scope {
                group_id: GroupId::from_bytes([1; 16]),
                configuration_epoch: 1,
                configuration_digest: ozzy_replication::Digest::from_bytes([2; 32]),
                view: 0,
            },
            normal: None,
            disk_pending: false,
            behind: None,
            checkpoint_wait: None,
            application_ready: false,
            running: true,
        };
        let route = RouteState {
            group: idle.scope.group_id,
            config_epoch: 1,
            partition: ozzy_proto::PartitionIncarnation::from_bytes([3; 16]),
            members: Vec::new().into(),
            view: 4,
            leader: None,
        };
        let row = |status: ActorStatus| {
            let status = PartitionStatus::Replicated(status);
            let row = partition_status(route.group, &status, &route, None);
            (row.state, row.leader)
        };
        let primary = NodeId::from_bytes([5; 16]);
        assert_eq!(row(idle), (Electing, None));
        for (wait, shown) in [
            (None, None),
            (
                Some(CheckpointWait::Room),
                Some(admin::CheckpointWait::Room),
            ),
            (
                Some(CheckpointWait::Memory),
                Some(admin::CheckpointWait::Memory),
            ),
            (
                Some(CheckpointWait::Unfit),
                Some(admin::CheckpointWait::Unfit),
            ),
        ] {
            let copy = ActorStatus {
                behind: Some(primary),
                checkpoint_wait: wait,
                ..idle
            };
            assert_eq!(row(copy), (CatchingUp(shown), Some(primary)));
        }
        // A copy without a vote says only what it waits for.
        let recovers = ActorStatus {
            checkpoint_wait: Some(CheckpointWait::Memory),
            ..idle
        };
        let memory = Some(admin::CheckpointWait::Memory);
        assert_eq!(row(recovers), (CatchingUp(memory), None));
    }
}
