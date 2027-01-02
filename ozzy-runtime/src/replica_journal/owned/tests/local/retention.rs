use super::*;
use crate::replica_journal::{DelayLimits, owned::retention::Planned};
use ozzy_core::retention::Plan;
use ozzy_journal::operation::PartitionPolicy;
use ozzy_proto::{CheckpointId, ProducerSequence};
use std::num::NonZeroU64;

mod repeated;

#[test]
fn retention_waits_for_partition_creation_before_disabling_an_unlimited_policy() {
    let (mut controller, io) = setup();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(local_config(), io, JournalGeneration(1), 32768),
    )
    .unwrap();
    let turn = drive(
        &mut controller,
        journal.retention_turn(
            driver.begin_validation().unwrap(),
            999.into(),
            OperationId::from_bytes([93; 16]),
            true,
        ),
    )
    .unwrap();
    assert!(
        turn.enabled,
        "partition creation has not selected a policy yet"
    );
    assert!(!turn.more_work);
    assert!(turn.proposal.is_none());
    initialize(&mut controller, &mut journal, &mut driver);
    let turn = drive(
        &mut controller,
        journal.retention_turn(
            driver.begin_validation().unwrap(),
            999.into(),
            OperationId::from_bytes([94; 16]),
            true,
        ),
    )
    .unwrap();
    assert!(
        !turn.enabled,
        "the confirmed unlimited policy disables retention"
    );
    drive(&mut controller, journal.shutdown()).unwrap();
}

/// An unlimited policy plans nothing, yet its turn frees what the selection
/// no longer names, as after a view change.
#[test]
fn an_unlimited_policy_still_cleans_unselected_storage() {
    let (mut controller, io) = setup();
    let config = local_config();
    let stale = config.root.join("segments/999.log");
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(config, io.clone(), JournalGeneration(1), 32768),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    super::super::maintenance::orphan(&mut controller, &io, stale.clone());
    let turn = drive(
        &mut controller,
        journal.retention_turn(
            driver.begin_validation().unwrap(),
            999.into(),
            OperationId::from_bytes([95; 16]),
            true,
        ),
    )
    .unwrap();
    run_retention_jobs(&mut controller, &mut journal);
    assert!(!controller.image().exists(&stale, false));
    assert!(!turn.enabled, "a clean pass ends the turns");
    drive(&mut controller, journal.shutdown()).unwrap();
}

fn append(
    controller: &mut Controller,
    journal: &mut OwnedJournal,
    driver: &mut Driver,
    producer: u8,
    first: u64,
    records: usize,
) {
    let mut buffer = journal.lease_proposal_buffer().unwrap();
    buffer
        .prepare_append(request(producer, first, records))
        .unwrap();
    commit(controller, journal, driver, buffer);
}

/// Run captured cleanup and retirement work and install it, as the shard does
/// between writes.
pub(super) fn run_retention_jobs(controller: &mut Controller, journal: &mut OwnedJournal) {
    if let Some(work) = journal.retention.take_summary_work() {
        let done = drive(controller, Box::pin(work.run()));
        journal.retention.complete_summary(done);
    }
    if let Some(work) = journal.retention.take_cleanup_work() {
        let done = drive(controller, Box::pin(work.run()));
        journal.complete_cleanup(done);
    }
    if let Some(work) = journal.retention.take_retirement_work() {
        let done = drive(controller, Box::pin(work.run()));
        journal.retention.complete_retirement(done);
        drive(controller, journal.finish_retirement())
            .unwrap()
            .unwrap();
    }
}

/// Plan with the `segments` oldest segments, after jobs read those that have no
/// summary. `None` when nothing limits the partition.
pub(super) fn plan_retention(
    controller: &mut Controller,
    journal: &mut OwnedJournal,
    driver: &Driver,
    now_millis: Option<u64>,
    segments: usize,
) -> Option<(PartitionIncarnation, Plan)> {
    loop {
        let ticket = driver.begin_validation().unwrap();
        match journal
            .plan_retention(ticket, now_millis, segments)
            .unwrap()
        {
            Planned::Unlimited => return None,
            Planned::Plan(partition, plan) => return Some((partition, plan)),
            Planned::Reading => run_retention_jobs(controller, journal),
        }
    }
}

pub(super) fn roll(controller: &mut Controller, journal: &mut OwnedJournal) {
    let work = journal.begin_roll(8).unwrap();
    let done = drive(controller, work.publish());
    journal.complete_roll(done).unwrap();
}

/// Confirm a byte retention target for the partition at revision one.
pub(super) fn limit_bytes(
    controller: &mut Controller,
    journal: &mut OwnedJournal,
    driver: &mut Driver,
    max_bytes: u64,
) {
    limit(
        controller,
        journal,
        driver,
        RetentionPolicy {
            max_age_millis: None,
            max_bytes: NonZeroU64::new(max_bytes),
        },
    );
}

/// Confirm a retention policy for the partition at revision one.
pub(super) fn limit(
    controller: &mut Controller,
    journal: &mut OwnedJournal,
    driver: &mut Driver,
    retention: RetentionPolicy,
) {
    let body = OperationBody::PartitionPolicy(PartitionPolicy {
        partition: partition(),
        expected_revision: 1,
        new_revision: 2,
        retention,
        operation_id: OperationId::from_bytes([90; 16]),
    });
    let mut buffer = journal.lease_proposal_buffer().unwrap();
    buffer
        .push(
            body.kind(),
            &encode_operation_body(&body, local_config().limits.operations).unwrap(),
        )
        .unwrap();
    commit(controller, journal, driver, buffer);
}

#[test]
fn retention_reclaims_bounded_orphans_without_advancing_the_record_floor() {
    let (mut controller, io) = setup();
    let config = local_config();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(config.clone(), io.clone(), JournalGeneration(1), 32768),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    append(&mut controller, &mut journal, &mut driver, 12, 0, 1);
    limit_bytes(&mut controller, &mut journal, &mut driver, 65536);
    let selected = controller
        .image()
        .bytes(&config.root.join("segments/1.log"), false)
        .unwrap()
        .to_vec();
    let paths = (999..1018)
        .map(|id| config.root.join(format!("segments/{id}.log")))
        .collect::<Vec<_>>();
    for path in &paths {
        super::super::maintenance::orphan(&mut controller, &io, path.clone());
    }
    let unknown = config.root.join("segments/unknown");
    super::super::maintenance::orphan(&mut controller, &io, unknown.clone());
    let ticket = driver.begin_validation().unwrap();
    for remaining in [11, 3, 0] {
        let turn = drive(
            &mut controller,
            journal.retention_turn(ticket, 999.into(), OperationId::from_bytes([91; 16]), true),
        )
        .unwrap();
        assert!(turn.enabled);
        assert!(turn.proposal.is_none());
        assert!(turn.released.is_none());
        assert_eq!(
            paths
                .iter()
                .filter(|path| controller.image().exists(path, false))
                .count(),
            remaining
        );
        assert_eq!(
            controller
                .image()
                .bytes(&config.root.join("segments/1.log"), false)
                .unwrap(),
            selected
        );
        assert!(controller.image().exists(&unknown, false));
        assert_eq!(
            journal
                .images()
                .unwrap()
                .committed()
                .partition(partition())
                .unwrap()
                .retained_from,
            Offset::ZERO
        );
    }
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn a_clean_storage_pass_repeats_only_after_the_next_manifest_publication() {
    let (mut controller, io) = setup();
    let config = local_config();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(config.clone(), io.clone(), JournalGeneration(1), 32768),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    append(&mut controller, &mut journal, &mut driver, 12, 0, 1);
    limit_bytes(&mut controller, &mut journal, &mut driver, 65536);
    let turn = |controller: &mut Controller, journal: &mut OwnedJournal, driver: &Driver| {
        let turn = drive(
            controller,
            journal.retention_turn(
                driver.begin_validation().unwrap(),
                999.into(),
                OperationId::from_bytes([92; 16]),
                true,
            ),
        )
        .unwrap();
        assert!(turn.enabled);
        assert!(turn.proposal.is_none());
        run_retention_jobs(controller, journal);
    };
    turn(&mut controller, &mut journal, &driver);
    // Selection is unchanged, so the next settled turn lists nothing. Passes
    // beside writes reclaim only IDs below the active segment.
    let orphan = config.root.join("segments/0.log");
    super::super::maintenance::orphan(&mut controller, &io, orphan.clone());
    turn(&mut controller, &mut journal, &driver);
    assert!(controller.image().exists(&orphan, false));
    // A roll publishes a new manifest generation; the next pass reclaims.
    roll(&mut controller, &mut journal);
    turn(&mut controller, &mut journal, &driver);
    assert!(!controller.image().exists(&orphan, false));
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn a_released_pin_reopens_cleanup_without_a_manifest_publication() {
    let (mut controller, io) = setup();
    let config = local_config();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(config.clone(), io, JournalGeneration(1), 32768),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    append(&mut controller, &mut journal, &mut driver, 12, 0, 2);
    roll(&mut controller, &mut journal);
    append(&mut controller, &mut journal, &mut driver, 12, 2, 1);
    roll(&mut controller, &mut journal);
    limit_bytes(&mut controller, &mut journal, &mut driver, 65536);
    let pin = drive(
        &mut controller,
        journal.journal.retry_snapshot(journal.recovery.index),
    )
    .unwrap();
    let turn = |controller: &mut Controller, journal: &mut OwnedJournal, driver: &mut Driver| {
        let turn = drive(
            controller,
            journal.retention_turn(
                driver.begin_validation().unwrap(),
                999.into(),
                OperationId::from_bytes([93; 16]),
                true,
            ),
        )
        .unwrap();
        if let Some(buffer) = turn.proposal {
            commit(controller, journal, driver, buffer);
        }
        run_retention_jobs(controller, journal);
    };
    // Confirm the record floor, then retire segment 1 while it is pinned.
    turn(&mut controller, &mut journal, &mut driver);
    turn(&mut controller, &mut journal, &mut driver);
    let retired = config.root.join("segments/1.log");
    for _ in 0..3 {
        turn(&mut controller, &mut journal, &mut driver);
        assert!(controller.image().exists(&retired, false));
    }
    drop(pin);
    turn(&mut controller, &mut journal, &mut driver);
    assert!(!controller.image().exists(&retired, false));
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn a_cached_release_index_does_not_pin_retired_segments_past_cleanup_beside_writes() {
    let (mut controller, io) = setup();
    let mut config = local_config();
    config.delay = Some(DelayLimits::new(64));
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(config.clone(), io, JournalGeneration(1), 32768),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    append(&mut controller, &mut journal, &mut driver, 12, 0, 2);
    roll(&mut controller, &mut journal);
    append(&mut controller, &mut journal, &mut driver, 12, 2, 1);
    roll(&mut controller, &mut journal);
    let turn = |controller: &mut Controller, journal: &mut OwnedJournal, driver: &mut Driver| {
        let turn = drive(
            controller,
            journal.retention_turn(
                driver.begin_validation().unwrap(),
                999.into(),
                OperationId::from_bytes([95; 16]),
                true,
            ),
        )
        .unwrap();
        if let Some(buffer) = turn.proposal {
            commit(controller, journal, driver, buffer);
        }
        run_retention_jobs(controller, journal);
    };
    // The first pass after opening sweeps while holding the journal; later
    // passes run as jobs beside writes.
    turn(&mut controller, &mut journal, &mut driver);
    // A release after a restart caches an index that pins every segment.
    let limits = journal.recovery.index;
    let index = drive(&mut controller, journal.journal.retry_snapshot(limits)).unwrap();
    journal.delayed.held_mut().unwrap().indexes.release = Some(index);
    limit_bytes(&mut controller, &mut journal, &mut driver, 65536);
    let retired = config.root.join("segments/1.log");
    for _ in 0..4 {
        turn(&mut controller, &mut journal, &mut driver);
    }
    assert!(!controller.image().exists(&retired, false));
    drive(&mut controller, journal.shutdown()).unwrap();
}

/// A partition of few records never fills its active segment to the mark that
/// allocates a lazy spare. Its expired records go all the same.
#[test]
fn an_aged_active_segment_rolls_into_a_spare_allocated_for_it() {
    let (mut controller, io) = setup();
    let mut config = local_config();
    config.limits.io.max_segment_bytes = 1 << 17;
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(config, io, JournalGeneration(1), 1 << 17),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    append(&mut controller, &mut journal, &mut driver, 12, 0, 2);
    let day = RetentionPolicy {
        max_age_millis: NonZeroU64::new(86_400_000),
        max_bytes: None,
    };
    limit(&mut controller, &mut journal, &mut driver, day);
    journal.space.spare = crate::replica_journal::owned::spare::Spare::default();
    let mut allocated = Vec::new();
    for (turn, now) in [(1, 1000), (2, u64::MAX / 2), (3, u64::MAX / 2)] {
        let done = drive(
            &mut controller,
            journal.retention_turn(
                driver.begin_validation().unwrap(),
                now.into(),
                OperationId::from_bytes([turn; 16]),
                true,
            ),
        )
        .unwrap();
        assert!(done.enabled);
        run_retention_jobs(&mut controller, &mut journal);
        allocated.push(space_jobs(&mut controller, &mut journal, 0));
    }
    // Nothing had expired in the first turn. The second one waited for the
    // spare, and the third rolled into it: the new segment needs none.
    assert_eq!(allocated, [false, true, false]);
    let selected = journal.journal.readable().unwrap().manifest();
    assert_eq!(selected.segments.len(), 2);
    let (_, plan) = plan_retention(
        &mut controller,
        &mut journal,
        &driver,
        Some(u64::MAX / 2),
        1,
    )
    .unwrap();
    assert_eq!(plan.record_floor, Offset::new(2));
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn retention_plans_rolled_segments_without_reading_them() {
    let (mut controller, io) = setup();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(local_config(), io, JournalGeneration(1), 32768),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    append(&mut controller, &mut journal, &mut driver, 12, 0, 2);
    roll(&mut controller, &mut journal);
    append(&mut controller, &mut journal, &mut driver, 12, 2, 1);
    roll(&mut controller, &mut journal);
    limit_bytes(&mut controller, &mut journal, &mut driver, 65536);
    let ticket = driver.begin_validation().unwrap();
    let Planned::Plan(_, plan) = journal.plan_retention(ticket, Some(999), 2).unwrap() else {
        panic!("a rolled segment needs a read");
    };
    assert_eq!(plan.retire, [1]);
    assert_eq!(plan.record_floor, Offset::new(2));
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one controlled retirement and restart schedule"
)]
fn retention_confirms_retry_floors_before_checkpoint_retirement_and_identity_resume() {
    let (mut controller, io) = setup();
    let config = local_config();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(config.clone(), io.clone(), JournalGeneration(1), 32768),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    append(&mut controller, &mut journal, &mut driver, 12, 0, 2);
    roll(&mut controller, &mut journal);
    append(&mut controller, &mut journal, &mut driver, 12, 2, 1);
    roll(&mut controller, &mut journal);
    let body = OperationBody::PartitionPolicy(PartitionPolicy {
        partition: partition(),
        expected_revision: 1,
        new_revision: 2,
        retention: RetentionPolicy {
            max_age_millis: None,
            max_bytes: NonZeroU64::new(65536),
        },
        operation_id: OperationId::from_bytes([90; 16]),
    });
    let mut buffer = journal.lease_proposal_buffer().unwrap();
    buffer
        .push(
            body.kind(),
            &encode_operation_body(&body, config.limits.operations).unwrap(),
        )
        .unwrap();
    commit(&mut controller, &mut journal, &mut driver, buffer);
    let (partition, plan) =
        plan_retention(&mut controller, &mut journal, &driver, Some(999), 1).unwrap();
    assert_eq!(plan.retire, [1]);
    assert_eq!(plan.record_floor, Offset::new(2));
    let buffer = journal
        .retention_proposal(
            partition,
            plan.record_floor,
            plan.operation_floor,
            OperationId::from_bytes([91; 16]),
        )
        .unwrap()
        .unwrap();
    let receipt = admit(&mut controller, &mut journal, &mut driver, buffer);
    assert_eq!(
        journal
            .images()
            .unwrap()
            .committed()
            .partition(partition)
            .unwrap()
            .retained_from,
        Offset::ZERO,
        "accepted trim does not expire confirmed history"
    );
    write(&mut controller, &mut journal, &mut driver, receipt);
    sync_apply(&mut controller, &mut journal, &mut driver);
    let retired = drive(
        &mut controller,
        journal.retire_confirmed_history(
            driver.begin_validation().unwrap(),
            CheckpointId::from_bytes([92; 16]),
            ozzy_journal_segment::RetirementBudget {
                max_segments: 1,
                max_read_bytes: 32768,
            },
        ),
    )
    .unwrap();
    assert_eq!(retired.unreferenced_segment_ids, [1]);
    let state = journal
        .images()
        .unwrap()
        .committed()
        .partition(partition)
        .unwrap();
    let writer = state.producer(ProducerId::from_bytes([12; 16])).unwrap();
    assert_eq!(writer.next_producer_sequence, ProducerSequence::new(3));
    assert_eq!(writer.producer_result_floor, ProducerSequence::new(2));
    assert_eq!(writer.result_offset(ProducerSequence::ZERO), None);
    assert_eq!(
        writer.result_offset(ProducerSequence::new(2)),
        Some(Offset::new(2))
    );
    let ticket = driver.begin_validation().unwrap();
    let cleaned = drive(
        &mut controller,
        journal.cleanup_storage(ticket, super::super::StorageCleanup::Segments, 16),
    )
    .unwrap();
    assert!(cleaned.removed_objects > 0);
    drive(&mut controller, journal.shutdown()).unwrap();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::open_local(config, io, JournalGeneration(2)),
    )
    .unwrap();
    let cursor = journal
        .open_reader(
            driver.begin_validation().unwrap(),
            partition,
            Some(Offset::new(2)),
        )
        .unwrap();
    assert_eq!(cursor.next_offset(), Offset::new(2));
    assert!(
        journal
            .open_reader(
                driver.begin_validation().unwrap(),
                partition,
                Some(Offset::ZERO)
            )
            .is_err()
    );
    append(&mut controller, &mut journal, &mut driver, 12, 3, 1);
    let state = journal
        .images()
        .unwrap()
        .committed()
        .partition(partition)
        .unwrap();
    assert_eq!(state.next_offset, Offset::new(4));
    assert_eq!(state.retained_from, Offset::new(2));
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn retirement_restores_independent_retry_floors_for_interleaved_producers() {
    let (mut controller, io) = setup();
    let config = local_config();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(config.clone(), io.clone(), JournalGeneration(5), 32768),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    append(&mut controller, &mut journal, &mut driver, 12, 0, 2);
    append(&mut controller, &mut journal, &mut driver, 30, 0, 1);
    roll(&mut controller, &mut journal);
    append(&mut controller, &mut journal, &mut driver, 12, 2, 1);
    append(&mut controller, &mut journal, &mut driver, 30, 1, 2);
    let buffer = journal
        .retention_proposal(
            partition(),
            Offset::new(3),
            active_operation(&journal),
            OperationId::from_bytes([94; 16]),
        )
        .unwrap()
        .unwrap();
    commit(&mut controller, &mut journal, &mut driver, buffer);
    drive(
        &mut controller,
        journal.retire_confirmed_history(
            driver.begin_validation().unwrap(),
            CheckpointId::from_bytes([95; 16]),
            ozzy_journal_segment::RetirementBudget {
                max_segments: 1,
                max_read_bytes: 32768,
            },
        ),
    )
    .unwrap();
    drive(&mut controller, journal.shutdown()).unwrap();
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::open_local(config, io, JournalGeneration(6)),
    )
    .unwrap();
    let state = journal
        .images()
        .unwrap()
        .committed()
        .partition(partition())
        .unwrap();
    assert_eq!(state.next_offset, Offset::new(6));
    for (producer, floor, sequence, offset) in [(12, 2, 2, 3), (30, 1, 1, 4)] {
        let writer = state
            .producer(ProducerId::from_bytes([producer; 16]))
            .unwrap();
        assert_eq!(writer.next_producer_sequence, ProducerSequence::new(3));
        assert_eq!(writer.producer_result_floor, ProducerSequence::new(floor));
        assert_eq!(
            writer.result_offset(ProducerSequence::new(sequence)),
            Some(Offset::new(offset))
        );
        assert_eq!(writer.result_offset(ProducerSequence::ZERO), None);
    }
    append(&mut controller, &mut journal, &mut driver, 12, 3, 1);
    append(&mut controller, &mut journal, &mut driver, 30, 3, 1);
    assert_eq!(
        journal
            .images()
            .unwrap()
            .committed()
            .partition(partition())
            .unwrap()
            .next_offset,
        Offset::new(8)
    );
    drive(&mut controller, journal.shutdown()).unwrap();
}

/// Seed a journal whose first cleanup sweep ran, then owe a pass beside
/// writes by rolling, with a stale segment below the new active one.
fn capture_cleanup_beside_writes(
    controller: &mut Controller,
    io: &ozzy_io::Local,
) -> (OwnedJournal, Driver, std::path::PathBuf) {
    let config = local_config();
    let (mut journal, mut driver) = drive(
        controller,
        OwnedJournal::format_local(config.clone(), io.clone(), JournalGeneration(1), 32768),
    )
    .unwrap();
    initialize(controller, &mut journal, &mut driver);
    append(controller, &mut journal, &mut driver, 12, 0, 1);
    limit_bytes(controller, &mut journal, &mut driver, 65536);
    let turn = |controller: &mut Controller, journal: &mut OwnedJournal, driver: &Driver| {
        drive(
            controller,
            journal.retention_turn(
                driver.begin_validation().unwrap(),
                999.into(),
                OperationId::from_bytes([94; 16]),
                true,
            ),
        )
        .unwrap()
    };
    // The first pass after opening sweeps while holding the journal.
    turn(controller, &mut journal, &driver);
    assert!(!journal.retention.cleaning());
    roll(controller, &mut journal);
    let stale = config.root.join("segments/0.log");
    super::super::maintenance::orphan(controller, io, stale.clone());
    turn(controller, &mut journal, &driver);
    assert!(journal.retention.cleaning());
    (journal, driver, stale)
}

#[test]
fn cleanup_runs_beside_appends_and_a_roll() {
    let (mut controller, io) = setup();
    let (mut journal, mut driver, stale) = capture_cleanup_beside_writes(&mut controller, &io);
    let work = journal.retention.take_cleanup_work().unwrap();
    // Admission, writes, and a roll continue while the captured pass waits.
    append(&mut controller, &mut journal, &mut driver, 12, 1, 1);
    roll(&mut controller, &mut journal);
    let active = journal.journal.ready().unwrap().manifest().segments.clone();
    let bytes = controller.image().bytes(&stale, false).unwrap().len() as u64;
    let reclaimed = journal.retention.reclaimed.clone();
    let before = reclaimed.bytes();
    let done = drive(&mut controller, Box::pin(work.run()));
    journal.complete_cleanup(done);
    assert!(!journal.retention.cleaning());
    assert!(!journal.is_faulted());
    assert!(!controller.image().exists(&stale, false));
    assert!(reclaimed.bytes() >= before + bytes);
    let root = local_config().root;
    for reference in &active {
        let name = match reference.file_generation {
            0 => format!("{}.log", reference.segment_id),
            generation => format!("{}.{generation}.log", reference.segment_id),
        };
        assert!(
            controller
                .image()
                .exists(&root.join("segments").join(name), false)
        );
    }
    append(&mut controller, &mut journal, &mut driver, 12, 2, 1);
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn a_failed_cleanup_job_fences_the_owner() {
    let (mut controller, io) = setup();
    let (mut journal, _driver, stale) = capture_cleanup_beside_writes(&mut controller, &io);
    let work = journal.retention.take_cleanup_work().unwrap();
    let done = drive_except(&mut controller, Box::pin(work.run()), None, |operation| {
        if matches!(operation, Operation::RemoveFile { .. }) {
            Effect::FailAfter(std::io::ErrorKind::Other)
        } else {
            Effect::Normal
        }
    });
    journal.complete_cleanup(done);
    assert!(journal.is_faulted());
    assert!(!journal.retention.cleaning());
    // The removal may have happened; only its directory sync is uncertain.
    let _ = controller.image().exists(&stale, false);
}
