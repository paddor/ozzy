use ozzy_journal::progress::ProgressError;
use ozzy_proto::{GroupId, NodeId};
use ozzy_replication::{
    Admission, Commit, Configuration, Digest, JournalGeneration, NormalReplica, OpNumber,
    PipelineLimits, Prefix, PrepareOk, PreparedOperation, ReplicationError, Scope, Status,
    WriteTicket,
};

use crate::fixture::{barrier, configuration, node, replica};

fn prepare(replica: &mut NormalReplica, operations: &[PreparedOperation]) -> WriteTicket {
    match replica
        .prepare(node(0), configuration().scope(), operations)
        .unwrap()
    {
        Admission::Write { ticket, .. } => ticket,
        Admission::Duplicate => panic!("expected a new write"),
    }
}

fn ack(through: Prefix) -> PrepareOk {
    PrepareOk {
        scope: configuration().scope(),
        durable: through,
    }
}

#[test]
fn configuration_rejects_duplicate_voters_empty_digest_and_unknown_local() {
    for voters in [
        [node(0), node(0), node(2)],
        [node(0), node(1), node(0)],
        [node(0), node(1), node(1)],
    ] {
        assert_eq!(
            Configuration::new(
                configuration().scope().group_id,
                1,
                configuration().scope().configuration_digest,
                voters,
            ),
            Err(ReplicationError::InvalidConfiguration)
        );
    }
    assert_eq!(
        Configuration::new(
            configuration().scope().group_id,
            1,
            Digest::ZERO,
            *configuration().voters()
        ),
        Err(ReplicationError::InvalidConfiguration)
    );
    assert!(matches!(
        NormalReplica::bootstrap(
            configuration(),
            node(3),
            JournalGeneration(1),
            PipelineLimits {
                max_operations: 1,
                max_body_bytes: 16,
            },
        ),
        Err(ReplicationError::UnknownVoter)
    ));
    for view in 0..30 {
        assert_eq!(configuration().primary(view), node((view % 3) as u8));
    }
}

#[test]
fn zero_pipeline_limits_are_rejected() {
    for limits in [
        PipelineLimits {
            max_operations: 0,
            max_body_bytes: 16,
        },
        PipelineLimits {
            max_operations: 1,
            max_body_bytes: 0,
        },
    ] {
        assert!(matches!(
            NormalReplica::bootstrap(configuration(), node(0), JournalGeneration(1), limits),
            Err(ReplicationError::InvalidLimits)
        ));
    }
}

#[test]
fn bootstrap_rejects_zero_storage_identities_and_impossible_capacity() {
    for (group, voters) in [
        (GroupId::from_bytes([0; 16]), *configuration().voters()),
        (
            configuration().scope().group_id,
            [NodeId::from_bytes([0; 16]), node(1), node(2)],
        ),
    ] {
        assert_eq!(
            Configuration::new(
                group,
                1,
                configuration().scope().configuration_digest,
                voters
            ),
            Err(ReplicationError::InvalidConfiguration)
        );
    }
    assert!(matches!(
        NormalReplica::bootstrap(
            configuration(),
            node(0),
            JournalGeneration(1),
            PipelineLimits {
                max_operations: usize::MAX,
                max_body_bytes: usize::MAX,
            },
        ),
        Err(ReplicationError::Capacity)
    ));
}

#[test]
fn buffered_copies_are_not_durable_votes() {
    let mut primary = replica(0, 4, 64);
    let mut backup = replica(1, 4, 64);
    let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let local = prepare(&mut primary, &[op]);
    let remote = prepare(&mut backup, &[op]);
    primary.complete_write(local).unwrap();
    backup.complete_write(remote).unwrap();
    assert_eq!(backup.acknowledgment().unwrap().durable, Prefix::GENESIS);
    primary
        .receive_ack(node(1), backup.acknowledgment().unwrap())
        .unwrap();
    assert_eq!(primary.snapshot().committed, Prefix::GENESIS);

    let remote_sync = backup.begin_sync().unwrap();
    backup.complete_sync(remote_sync).unwrap();
    primary
        .receive_ack(node(1), backup.acknowledgment().unwrap())
        .unwrap();
    assert_eq!(primary.snapshot().committed, Prefix::GENESIS);
    let local_sync = primary.begin_sync().unwrap();
    primary.complete_sync(local_sync).unwrap();
    assert_eq!(primary.snapshot().committed, op.prefix());
    assert_eq!(primary.snapshot().applied, Prefix::GENESIS);
}

#[test]
fn local_disk_alone_cannot_commit_and_either_backup_can_complete_quorum() {
    for voter in [node(1), node(2)] {
        let mut primary = replica(0, 4, 64);
        let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
        let ticket = prepare(&mut primary, &[op]);
        primary.complete_durable_write(ticket).unwrap();
        assert_eq!(primary.snapshot().committed, Prefix::GENESIS);
        primary.receive_ack(voter, ack(op.prefix())).unwrap();
        assert_eq!(primary.snapshot().committed, op.prefix());
    }
}

#[test]
fn duplicate_backup_votes_cannot_replace_primary_disk() {
    let mut primary = replica(0, 4, 64);
    let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let ticket = prepare(&mut primary, &[op]);
    for _ in 0..100 {
        primary.receive_ack(node(1), ack(op.prefix())).unwrap();
        primary.receive_ack(node(2), ack(op.prefix())).unwrap();
    }
    assert_eq!(primary.snapshot().committed, Prefix::GENESIS);
    primary.complete_durable_write(ticket).unwrap();
    assert_eq!(primary.snapshot().committed, op.prefix());
}

#[test]
fn roles_and_authenticated_membership_are_checked() {
    let mut primary = replica(0, 4, 64);
    let mut backup = replica(1, 4, 64);
    assert_eq!(
        primary.receive_ack(node(0), ack(Prefix::GENESIS)),
        Err(ReplicationError::WrongRole)
    );
    assert_eq!(
        primary.receive_ack(node(3), ack(Prefix::GENESIS)),
        Err(ReplicationError::UnknownVoter)
    );
    assert_eq!(
        backup.receive_ack(node(2), ack(Prefix::GENESIS)),
        Err(ReplicationError::WrongRole)
    );
    assert_eq!(primary.acknowledgment(), Err(ReplicationError::WrongRole));
    assert_eq!(backup.announcement(), Err(ReplicationError::WrongRole));
    assert_eq!(
        backup.receive_commit(node(2), primary.announcement().unwrap()),
        Err(ReplicationError::WrongRole)
    );
    let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
    assert_eq!(
        backup.prepare(node(2), configuration().scope(), &[op]),
        Err(ReplicationError::WrongRole)
    );
    assert_eq!(backup.snapshot().accepted, Prefix::GENESIS);
}

#[test]
fn wrong_group_configuration_or_view_cannot_vote_or_admit() {
    let mut primary = replica(0, 4, 64);
    let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let ticket = prepare(&mut primary, &[op]);
    primary.complete_durable_write(ticket).unwrap();
    let before = primary.snapshot();
    let scope = configuration().scope();
    for wrong in [
        Scope {
            group_id: GroupId::from_bytes([9; 16]),
            ..scope
        },
        Scope {
            configuration_epoch: 2,
            ..scope
        },
        Scope {
            configuration_digest: Digest::from_bytes([9; 32]),
            ..scope
        },
        Scope { view: 1, ..scope },
    ] {
        assert_eq!(
            primary.receive_ack(
                node(1),
                PrepareOk {
                    scope: wrong,
                    durable: op.prefix(),
                },
            ),
            Err(ReplicationError::ScopeMismatch)
        );
        assert_eq!(
            primary.prepare(node(0), wrong, &[op]),
            Err(ReplicationError::ScopeMismatch)
        );
        assert_eq!(primary.snapshot(), before);
    }
}

#[test]
fn operation_envelopes_must_match_current_scope() {
    let mut primary = replica(0, 4, 64);
    let scope = configuration().scope();
    for wrong in [
        Scope {
            group_id: GroupId::from_bytes([9; 16]),
            ..scope
        },
        Scope {
            configuration_epoch: 2,
            ..scope
        },
        Scope { view: 1, ..scope },
    ] {
        let op = barrier(wrong, Prefix::GENESIS, 1);
        assert_eq!(
            primary.prepare(node(0), scope, &[op]),
            Err(ReplicationError::ScopeMismatch)
        );
        assert_eq!(primary.snapshot().accepted, Prefix::GENESIS);
    }
}

#[test]
fn cumulative_ack_cannot_outrun_captured_sync() {
    let mut primary = replica(0, 4, 64);
    let first = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let second = barrier(configuration().scope(), first.prefix(), 2);
    let a = prepare(&mut primary, &[first]);
    primary.complete_write(a).unwrap();
    let sync_a = primary.begin_sync().unwrap();
    let b = prepare(&mut primary, &[second]);
    primary.complete_write(b).unwrap();
    primary.receive_ack(node(1), ack(second.prefix())).unwrap();
    primary.complete_sync(sync_a).unwrap();
    assert_eq!(primary.snapshot().committed, first.prefix());
    let sync_b = primary.begin_sync().unwrap();
    primary.complete_sync(sync_b).unwrap();
    primary.receive_ack(node(1), ack(first.prefix())).unwrap();
    primary.complete_sync(sync_a).unwrap();
    assert_eq!(primary.snapshot().committed, second.prefix());
}

#[test]
fn follower_commit_waits_for_its_own_durable_prefix() {
    let mut backup = replica(1, 4, 64);
    let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let ticket = prepare(&mut backup, &[op]);
    backup
        .receive_commit(
            node(0),
            Commit {
                scope: configuration().scope(),
                committed: op.prefix(),
            },
        )
        .unwrap();
    assert_eq!(backup.snapshot().committed, Prefix::GENESIS);
    backup.complete_write(ticket).unwrap();
    assert_eq!(backup.snapshot().committed, Prefix::GENESIS);
    backup.complete_durable_write(ticket).unwrap();
    assert_eq!(backup.snapshot().committed, op.prefix());
    backup.apply_through(op.prefix()).unwrap();
    assert_eq!(backup.snapshot().applied, op.prefix());
}

#[test]
fn missing_prepare_or_commit_history_requests_catch_up_without_mutation() {
    let mut backup = replica(1, 4, 64);
    let first = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let second = barrier(configuration().scope(), first.prefix(), 2);
    let before = backup.snapshot();
    assert_eq!(
        backup.prepare(node(0), configuration().scope(), &[second]),
        Err(ReplicationError::HistoryGap)
    );
    assert_eq!(
        backup.receive_commit(
            node(0),
            Commit {
                scope: configuration().scope(),
                committed: second.prefix(),
            },
        ),
        Err(ReplicationError::HistoryGap)
    );
    assert_eq!(backup.snapshot(), before);
    prepare(&mut backup, &[first, second]);
    assert_eq!(backup.snapshot().accepted, second.prefix());
}

#[test]
fn prepare_group_validation_is_atomic_and_retransmit_can_overlap() {
    let mut primary = replica(0, 4, 64);
    let first = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let second = barrier(configuration().scope(), first.prefix(), 2);
    let third = barrier(configuration().scope(), second.prefix(), 3);
    let before = primary.snapshot();
    assert_eq!(
        primary.prepare(node(0), configuration().scope(), &[first, third]),
        Err(ReplicationError::HistoryGap)
    );
    assert_eq!(primary.snapshot(), before);
    prepare(&mut primary, &[first]);
    let retained = primary.snapshot();
    assert_eq!(
        primary.prepare(node(0), configuration().scope(), &[first]),
        Ok(Admission::Duplicate)
    );
    assert_eq!(primary.snapshot(), retained);
    let Admission::Write { ticket, first_new } = primary
        .prepare(node(0), configuration().scope(), &[first, second, third])
        .unwrap()
    else {
        panic!("expected new suffix");
    };
    assert_eq!(first_new, 1);
    assert_eq!(ticket.first(), OpNumber(2));
    assert_eq!(ticket.through(), OpNumber(3));
    assert_eq!(primary.snapshot().pending_operations, 3);
    assert_eq!(primary.snapshot().pending_body_bytes, 48);
}

#[test]
fn operation_and_byte_bounds_hold_until_application_releases_capacity() {
    for (count, bytes) in [(1, 64), (4, 16)] {
        let mut primary = replica(0, count, bytes);
        let first = barrier(configuration().scope(), Prefix::GENESIS, 1);
        let second = barrier(configuration().scope(), first.prefix(), 2);
        let ticket = prepare(&mut primary, &[first]);
        primary.complete_durable_write(ticket).unwrap();
        primary.receive_ack(node(1), ack(first.prefix())).unwrap();
        let before = primary.snapshot();
        assert_eq!(
            primary.prepare(node(0), configuration().scope(), &[second]),
            Err(ReplicationError::Capacity)
        );
        assert_eq!(primary.snapshot(), before);
        primary.apply_through(first.prefix()).unwrap();
        assert_eq!(primary.snapshot().pending_body_bytes, 0);
        prepare(&mut primary, &[second]);
        assert_eq!(primary.snapshot().pending_operations, 1);
    }
}

#[test]
fn empty_and_oversized_admissions_leave_state_unchanged() {
    let mut primary = replica(0, 1, 16);
    let before = primary.snapshot();
    let first = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let second = barrier(configuration().scope(), first.prefix(), 2);
    assert_eq!(
        primary.prepare(node(0), configuration().scope(), &[]),
        Err(ReplicationError::EmptyPrepare)
    );
    assert_eq!(
        primary.prepare(node(0), configuration().scope(), &[first, second]),
        Err(ReplicationError::Capacity)
    );
    assert_eq!(primary.snapshot(), before);
}

#[test]
fn application_cannot_advance_over_uncommitted_operations() {
    let mut primary = replica(0, 4, 64);
    let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
    prepare(&mut primary, &[op]);
    let before = primary.snapshot();
    assert_eq!(
        primary.apply_through(op.prefix()),
        Err(ReplicationError::ApplyBeyondCommit)
    );
    assert_eq!(primary.snapshot(), before);
}

#[test]
fn conflicting_duplicate_or_ack_faults_instead_of_replacing_history() {
    let first = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let other = barrier(configuration().scope(), Prefix::GENESIS, 2);
    for via_ack in [false, true] {
        let mut primary = replica(0, 4, 64);
        let ticket = prepare(&mut primary, &[first]);
        let result = if via_ack {
            primary.receive_ack(node(1), ack(other.prefix()))
        } else {
            primary
                .prepare(node(0), configuration().scope(), &[other])
                .map(|_| ())
        };
        assert_eq!(result, Err(ReplicationError::ConflictingHistory));
        assert_eq!(primary.snapshot().status, Status::Faulted);
        assert_eq!(primary.snapshot().accepted, first.prefix());
        assert_eq!(primary.snapshot().committed, Prefix::GENESIS);
        assert_eq!(
            primary.complete_durable_write(ticket),
            Err(ReplicationError::Journal(ProgressError::Faulted))
        );
        assert_eq!(primary.announcement(), Err(ReplicationError::NotNormal));
    }
}

#[test]
fn wrong_predecessor_digest_faults_without_admitting_a_partial_group() {
    let mut primary = replica(0, 4, 64);
    let first = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let wrong = barrier(configuration().scope(), Prefix::GENESIS, 2);
    let second = barrier(configuration().scope(), wrong.prefix(), 3);
    assert_eq!(
        primary.prepare(node(0), configuration().scope(), &[first, second]),
        Err(ReplicationError::ConflictingHistory)
    );
    assert_eq!(primary.snapshot().status, Status::Faulted);
    assert_eq!(primary.snapshot().accepted, Prefix::GENESIS);
    assert_eq!(primary.snapshot().pending_operations, 0);
}

#[test]
fn foreign_writer_completions_and_errors_cannot_mutate_this_replica() {
    let mut primary = replica(0, 4, 64);
    let mut backup = replica(1, 4, 64);
    let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
    prepare(&mut primary, &[op]);
    let foreign = prepare(&mut backup, &[op]);
    backup.complete_write(foreign).unwrap();
    let foreign_sync = backup.begin_sync().unwrap();
    let before = primary.snapshot();
    for result in [
        primary.complete_write(foreign),
        primary.complete_durable_write(foreign),
        primary.complete_sync(foreign_sync),
        primary.fail_io(foreign.generation()),
    ] {
        assert_eq!(
            result,
            Err(ReplicationError::Journal(ProgressError::StaleGeneration))
        );
    }
    assert_eq!(primary.snapshot(), before);
}

#[test]
fn out_of_order_write_completion_cannot_skip_a_missing_prefix() {
    let mut primary = replica(0, 4, 64);
    let first = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let second = barrier(configuration().scope(), first.prefix(), 2);
    let a = prepare(&mut primary, &[first]);
    let b = prepare(&mut primary, &[second]);
    let before = primary.snapshot();
    assert_eq!(
        primary.complete_durable_write(b),
        Err(ReplicationError::Journal(ProgressError::WriteGap))
    );
    assert_eq!(primary.snapshot(), before);
    primary.complete_durable_write(a).unwrap();
    primary.complete_durable_write(b).unwrap();
    assert_eq!(primary.snapshot().journal.durable, second.prefix().op);
}

#[test]
fn fencing_blocks_old_view_votes_commit_and_apply_while_disk_work_settles() {
    for index in [0, 1] {
        let mut replica = replica(index, 4, 64);
        let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
        let ticket = prepare(&mut replica, &[op]);
        if index == 0 {
            replica.receive_ack(node(1), ack(op.prefix())).unwrap();
        }
        replica.fence();
        replica.complete_write(ticket).unwrap();
        let sync = replica.begin_sync().unwrap();
        replica.complete_sync(sync).unwrap();
        assert_eq!(replica.snapshot().journal.durable, op.prefix().op);
        assert_eq!(replica.snapshot().committed, Prefix::GENESIS);
        assert_eq!(replica.snapshot().status, Status::Fenced);
        assert_eq!(replica.acknowledgment(), Err(ReplicationError::NotNormal));
        assert_eq!(replica.announcement(), Err(ReplicationError::NotNormal));
        assert_eq!(
            replica.prepare(node(0), configuration().scope(), &[op]),
            Err(ReplicationError::NotNormal)
        );
        assert_eq!(
            replica.apply_through(Prefix::GENESIS),
            Err(ReplicationError::NotNormal)
        );
    }
}

#[test]
fn io_failure_fences_success_even_if_remote_quorum_has_data() {
    let mut primary = replica(0, 4, 64);
    let op = barrier(configuration().scope(), Prefix::GENESIS, 1);
    let ticket = prepare(&mut primary, &[op]);
    primary.receive_ack(node(1), ack(op.prefix())).unwrap();
    primary.receive_ack(node(2), ack(op.prefix())).unwrap();
    primary.fail_io(ticket.generation()).unwrap();
    primary.fence();
    assert_eq!(primary.snapshot().status, Status::Faulted);
    assert_eq!(primary.snapshot().committed, Prefix::GENESIS);
    assert_eq!(
        primary.complete_durable_write(ticket),
        Err(ReplicationError::Journal(ProgressError::Faulted))
    );
}

#[test]
fn repeated_pipeline_reuse_preserves_cumulative_votes_and_prefixes() {
    let mut primary = replica(0, 2, 32);
    let mut backup = replica(1, 2, 32);
    let mut previous = Prefix::GENESIS;
    for round in 0..1000 {
        let a = barrier(configuration().scope(), previous, round as u8);
        let b = barrier(configuration().scope(), a.prefix(), (round + 1) as u8);
        let local = prepare(&mut primary, &[a, b]);
        let remote = prepare(&mut backup, &[a, b]);
        backup.complete_durable_write(remote).unwrap();
        primary
            .receive_ack(node(1), backup.acknowledgment().unwrap())
            .unwrap();
        primary.complete_durable_write(local).unwrap();
        backup
            .receive_commit(node(0), primary.announcement().unwrap())
            .unwrap();
        primary.apply_through(a.prefix()).unwrap();
        primary.apply_through(b.prefix()).unwrap();
        backup.apply_through(b.prefix()).unwrap();
        assert_eq!(primary.snapshot().pending_operations, 0);
        assert_eq!(backup.snapshot().pending_body_bytes, 0);
        primary.receive_ack(node(2), ack(previous)).unwrap();
        assert_eq!(primary.snapshot().committed, b.prefix());
        previous = b.prefix();
    }
    assert_eq!(primary.snapshot().applied.op, OpNumber(2000));
}

#[test]
fn backup_retains_two_live_windows_behind_the_announced_commit() {
    // The primary keeps one window in flight beyond its released prefix. A
    // backup releases only announced commits, so it retains that window on
    // top of the primary's live one, and never more than the primary can
    // have in flight beyond the commit it announced.
    let scope = configuration().scope();
    let mut backup = replica(1, 2, 64);
    let first = barrier(scope, Prefix::GENESIS, 1);
    let second = barrier(scope, first.prefix(), 2);
    let third = barrier(scope, second.prefix(), 3);
    let fourth = barrier(scope, third.prefix(), 4);
    let fifth = barrier(scope, fourth.prefix(), 5);
    let old = prepare(&mut backup, &[first, second]);
    let before = backup.snapshot();
    assert_eq!(
        backup.prepare(node(0), scope, &[third]),
        Err(ReplicationError::Capacity)
    );
    assert_eq!(backup.snapshot(), before);
    let commit = |committed: Prefix| Commit { scope, committed };
    backup
        .receive_commit(node(0), commit(second.prefix()))
        .unwrap();
    let ticket = prepare(&mut backup, &[third, fourth]);
    assert_eq!(backup.snapshot().pending_operations, 4);
    backup
        .receive_commit(node(0), commit(fourth.prefix()))
        .unwrap();
    assert_eq!(
        backup.prepare(node(0), scope, &[fifth]),
        Err(ReplicationError::Capacity)
    );
    backup.complete_durable_write(old).unwrap();
    backup.apply_through(second.prefix()).unwrap();
    assert_eq!(backup.snapshot().pending_operations, 2);
    prepare(&mut backup, &[fifth]);
    assert_eq!(backup.snapshot().pending_operations, 3);
    backup.complete_durable_write(ticket).unwrap();
}

#[test]
fn backup_body_bytes_stop_at_two_live_windows() {
    let scope = configuration().scope();
    let mut backup = replica(1, 4, 32);
    let first = barrier(scope, Prefix::GENESIS, 1);
    let second = barrier(scope, first.prefix(), 2);
    let third = barrier(scope, second.prefix(), 3);
    let fourth = barrier(scope, third.prefix(), 4);
    let fifth = barrier(scope, fourth.prefix(), 5);
    prepare(&mut backup, &[first, second, third, fourth]);
    assert_eq!(backup.snapshot().pending_body_bytes, 64);
    backup
        .receive_commit(
            node(0),
            Commit {
                scope,
                committed: fourth.prefix(),
            },
        )
        .unwrap();
    let before = backup.snapshot();
    assert_eq!(
        backup.prepare(node(0), scope, &[fifth]),
        Err(ReplicationError::Capacity)
    );
    assert_eq!(backup.snapshot(), before);
}

#[test]
fn commit_past_the_accepted_prefix_releases_a_full_backup_window() {
    // The primary committed through the other backup and announces a prefix
    // this backup has not accepted. Everything accepted here is committed by
    // that announcement, so the backup applies it and frees its window
    // instead of waiting for an announcement it can never accept.
    let scope = configuration().scope();
    let mut backup = replica(1, 2, 64);
    let first = barrier(scope, Prefix::GENESIS, 1);
    let second = barrier(scope, first.prefix(), 2);
    let third = barrier(scope, second.prefix(), 3);
    let ticket = prepare(&mut backup, &[first, second]);
    backup.complete_durable_write(ticket).unwrap();
    let ahead = Commit {
        scope,
        committed: Prefix {
            op: OpNumber(4),
            digest: Digest::from_bytes([9; 32]),
        },
    };
    assert_eq!(
        backup.receive_commit(node(0), ahead),
        Err(ReplicationError::HistoryGap)
    );
    assert_eq!(backup.snapshot().committed, second.prefix());
    backup.apply_through(second.prefix()).unwrap();
    assert_eq!(backup.snapshot().pending_operations, 0);
    // The exact announced prefix is still verified once it is accepted.
    prepare(&mut backup, &[third]);
    assert_eq!(
        backup.receive_commit(node(0), ahead),
        Err(ReplicationError::HistoryGap)
    );
    assert_eq!(backup.snapshot().committed, second.prefix());
}
