use super::empty_journal as empty;
use super::indexes::{append_body, build_limits, partition, populate};
use super::*;
use crate::{
    JournalIdentityHandoffError, JournalIdentityIndex, JournalIndexBoundary as Boundary,
    JournalIndexError,
};
use ozzy_core::state::{IdentityClaim, IdentityIndex, IdentityIndexError, IdentityKey};
use ozzy_journal::ReadLimits;
use ozzy_proto::{MessageId, Offset, OperationId};

async fn append(journal: &mut Journal, offset: u8) -> LogPosition {
    let body = append_body(offset);
    let operation = CanonicalOperation {
        kind: OperationKind::Append,
        body: &body,
        ..operation(journal)
    };
    let written = journal.append(&[operation]).await.unwrap();
    journal.sync_through(written).await.unwrap();
    journal.written_position().unwrap()
}

async fn barrier(journal: &mut Journal, id: u8) -> IdentityClaim {
    let body = [id; 16];
    let op = CanonicalOperation {
        body: &body,
        ..operation(journal)
    };
    let claim = IdentityClaim {
        operation_id: OperationId::from_bytes(body),
        op_number: op.op_number,
    };
    let written = journal.append(&[op]).await.unwrap();
    journal.sync_through(written).await.unwrap();
    claim
}

#[test]
fn async_control_retry_read_checks_identity_digest_and_captured_boundary() {
    let (mut controller, mut journal) = empty();
    let first = drive(&mut controller, barrier(&mut journal, 1));
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    let snapshot = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let later = drive(&mut controller, barrier(&mut journal, 2));
    assert!(
        drive(&mut controller, snapshot.read_operation(later.operation_id))
            .unwrap()
            .is_none()
    );
    let operation = drive(&mut controller, snapshot.read_operation(first.operation_id))
        .unwrap()
        .unwrap();
    assert_eq!(operation.kind, OperationKind::Barrier);
    assert_eq!(operation.op_number, first.op_number);
    assert_eq!(operation.body.as_ref(), first.operation_id.as_bytes());
    let location = drive(&mut controller, snapshot.find_operation(first.operation_id))
        .unwrap()
        .unwrap();
    let reference = snapshot
        .segment_references()
        .iter()
        .find(|reference| reference.segment_id == location.source.segment_id)
        .unwrap();
    let file = drive(
        &mut controller,
        journal.access.open(
            journal.root().join("segments").join(reference.file_name()),
            ozzy_io::OpenMode::ReadWrite,
            false,
            false,
        ),
    )
    .unwrap();
    drive(
        &mut controller,
        journal.access.write_all(
            &file,
            location.entry.location.entry_offset + crate::ENTRY_HEADER_BYTES as u64,
            &[0xff],
        ),
    )
    .unwrap();
    assert!(drive(&mut controller, snapshot.read_operation(first.operation_id)).is_err());
}

#[test]
fn async_snapshots_keep_selected_boundaries() {
    let (mut controller, mut journal) = empty();
    drive(&mut controller, populate(&mut journal));
    let accepted = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let (_, committed_position) = drive(
        &mut controller,
        steps::read_offset(&accepted, partition(), Offset::new(2)),
    )
    .unwrap();
    let mut next = journal.next_manifest().unwrap();
    next.accepted = journal.accepted_position().unwrap();
    next.committed = committed_position;
    drive(&mut controller, journal.install_metadata(next, None))
        .unwrap()
        .unwrap();
    let committed = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Committed, build_limits()),
    )
    .unwrap();
    assert_eq!(committed.through(), committed_position);
    assert!(matches!(
        drive(&mut controller, steps::read_offset(&committed, partition(), Offset::new(3))),
        Err(JournalIndexError::MissingOffset(offset)) if offset == Offset::new(3)
    ));
    // The older capture still reads past that commit.
    let read = steps::read_offset(&accepted, partition(), Offset::new(3));
    let (record, _) = drive(&mut controller, read).unwrap();
    assert_eq!(record.offset, Offset::new(3));
    drive(&mut controller, append(&mut journal, 6));
    assert!(matches!(
        drive(&mut controller, steps::read_offset(&accepted, partition(), Offset::new(6))),
        Err(JournalIndexError::MissingOffset(offset)) if offset == Offset::new(6)
    ));
}

#[test]
fn async_snapshots_ignore_later_active_tail_but_validate_captured_prefix() {
    let (mut controller, mut journal) = empty();
    let first = drive(&mut controller, append(&mut journal, 6));
    drive(&mut controller, append(&mut journal, 7));
    let active = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Written, build_limits()),
    )
    .unwrap();
    let prefix_end = journal.writer.written_position().end_offset();
    drive(&mut controller, append(&mut journal, 8));
    assert!(matches!(
        drive(&mut controller, steps::read_offset(&active, partition(), Offset::new(8))),
        Err(JournalIndexError::MissingOffset(offset)) if offset == Offset::new(8)
    ));
    assert!(drive(&mut controller, active.contains_position(first)).unwrap());
    let handle = drive(
        &mut controller,
        journal.access.open(
            journal
                .root()
                .join("segments")
                .join(journal.manifest.segments.last().unwrap().file_name()),
            ozzy_io::OpenMode::ReadWrite,
            false,
            false,
        ),
    )
    .unwrap();
    drive(
        &mut controller,
        journal.access.write_all(&handle, prefix_end, &[0xff; 8]),
    )
    .unwrap();
    assert!(drive(&mut controller, active.contains_position(first)).unwrap());
    assert_eq!(
        drive(
            &mut controller,
            steps::read_offset(&active, partition(), Offset::new(6))
        )
        .unwrap()
        .0
        .parts[0],
        b"payload"[..]
    );
    let wrong = LogPosition {
        digest: Digest::ZERO,
        ..first
    };
    assert!(!drive(&mut controller, active.contains_position(wrong)).unwrap());
    drive(
        &mut controller,
        journal
            .access
            .write_all(&handle, crate::SEGMENT_HEADER_BYTES as u64, &[0xff; 8]),
    )
    .unwrap();
    assert!(drive(&mut controller, active.contains_position(first)).is_err());
    assert!(
        !journal.is_faulted(),
        "read failures do not mutate journal authority"
    );
}

#[test]
fn async_snapshot_selected_offsets_keep_order_positions_and_limits() {
    let (mut controller, mut journal) = empty();
    let positions = (0..3)
        .map(|offset| drive(&mut controller, append(&mut journal, offset)))
        .collect::<Vec<_>>();
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    let snapshot = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let offsets = [2, 0, 2, 1].map(Offset::new);
    for (max_records, max_bytes, expected) in [(3, 14, 2), (3, 100, 3), (2, 100, 2)] {
        let records = drive(
            &mut controller,
            snapshot.read_offsets_with_positions(
                partition(),
                &offsets,
                ReadLimits {
                    max_records,
                    max_bytes,
                },
            ),
        )
        .unwrap();
        assert_eq!(records.len(), expected);
        for ((record, position), offset) in records.iter().zip(&offsets) {
            assert_eq!(record.offset, *offset);
            assert_eq!(*position, positions[offset.get() as usize]);
            assert_eq!(record.parts[0], b"payload"[..]);
        }
    }
    drive(&mut controller, append(&mut journal, 3));
    assert!(matches!(
        drive(
            &mut controller,
            snapshot.read_offsets_with_positions(
                partition(),
                &[Offset::new(3)],
                ReadLimits {
                    max_records: 1,
                    max_bytes: 100,
                },
            ),
        ),
        Err(JournalIndexError::MissingOffset(offset)) if offset == Offset::new(3)
    ));
}

#[test]
fn async_snapshot_ranges_are_bounded_and_reject_missing_offsets() {
    let (mut controller, mut journal) = empty();
    drive(&mut controller, populate(&mut journal));
    let snapshot = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let read = |max_records, max_bytes| ReadLimits {
        max_records,
        max_bytes,
    };
    let records = drive(
        &mut controller,
        steps::read_range(&snapshot, partition(), 1..6, read(3, 100)),
    )
    .unwrap();
    assert_eq!(
        records.iter().map(|r| r.offset.get()).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(
        drive(
            &mut controller,
            steps::read_range(&snapshot, partition(), 1..6, read(6, 14))
        )
        .unwrap()
        .len(),
        2
    );
    assert!(matches!(
        drive(
            &mut controller,
            steps::read_range(&snapshot, partition(), 0..6, read(6, 6))
        ),
        Err(JournalIndexError::RecordExceedsReadLimit {
            actual: 7,
            limit: 6
        })
    ));
    assert!(
        matches!(drive(&mut controller, steps::read_range(&snapshot, partition(), 5..7, read(6, 100))), Err(JournalIndexError::MissingOffset(offset)) if offset == Offset::new(6))
    );
    assert!(matches!(
        drive(
            &mut controller,
            steps::read_range(&snapshot, partition(), 0..6, read(0, 100))
        ),
        Err(JournalIndexError::InvalidReadLimits)
    ));
    let mut too_small = build_limits();
    too_small.file.max_file_bytes = crate::INDEX_HEADER_BYTES;
    assert!(
        drive(
            &mut controller,
            journal.build_index_snapshot(Boundary::Accepted, too_small)
        )
        .is_err()
    );
    assert!(!journal.is_faulted());
}

#[test]
fn async_range_reads_each_enclosing_append_once() {
    use ozzy_journal::operation::{
        AppendRecord, OperationBody, decode_operation_body, encode_operation_body,
    };
    let (mut controller, mut journal) = empty();
    let original = append_body(0);
    let OperationBody::Append(mut append) =
        decode_operation_body(OperationKind::Append, &original, limits().operations).unwrap()
    else {
        unreachable!()
    };
    let payload = [0x42; 256];
    append.batches[0].records = (0..3)
        .map(|number| AppendRecord {
            encoding: ozzy_proto::data::Encoding::Raw,
            message_id: MessageId::from_bytes([number + 1; 16]),
            parts: vec![payload.as_slice()].into(),
        })
        .collect::<Vec<_>>()
        .into();
    let body = encode_operation_body(&OperationBody::Append(append), limits().operations).unwrap();
    let op = CanonicalOperation {
        kind: OperationKind::Append,
        body: &body,
        ..operation(&journal)
    };
    drive(&mut controller, journal.append(&[op])).unwrap();
    let snapshot = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Written, build_limits()),
    )
    .unwrap();
    let mut entry_reads = 0;
    let records = drive_with(
        &mut controller,
        steps::read_range(
            &snapshot,
            partition(),
            0..3,
            ReadLimits {
                max_records: 3,
                max_bytes: 1024,
            },
        ),
        |operation| {
            if let Operation::Read { offset, .. } = operation
                && *offset >= crate::SEGMENT_HEADER_BYTES as u64
            {
                entry_reads += 1;
            }
            Effect::Normal
        },
    )
    .unwrap();
    assert_eq!(entry_reads, 1);
    assert_eq!(records.len(), 3);
    for (number, record) in records.iter().enumerate() {
        assert_eq!(record.offset.get(), number as u64);
        assert_eq!(record.parts[0], payload[..]);
    }
}

#[test]
fn async_identity_resolution_is_bounded_atomic_and_memory_only() {
    let (mut controller, mut journal) = empty();
    let old = drive(&mut controller, barrier(&mut journal, 1));
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    let snapshot = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let mut identities = JournalIdentityIndex::new(snapshot, 2);
    let first = IdentityClaim {
        operation_id: OperationId::from_bytes([2; 16]),
        op_number: 2,
    };
    let second = IdentityClaim {
        operation_id: OperationId::from_bytes([3; 16]),
        op_number: 3,
    };
    assert_eq!(
        identities.lookup(first.key()),
        Err(IdentityIndexError::LookupUnavailable)
    );
    drive(
        &mut controller,
        identities.resolve(&[old.key(), first.key()]),
    )
    .unwrap();
    assert_eq!(identities.lookup(old.key()), Ok(Some(old)));
    assert_eq!(identities.lookup(first.key()), Ok(None));
    let clone = identities.clone();
    identities.reserve_validated(&[first]).unwrap();
    assert_eq!(identities.lookup(first.key()), Ok(Some(first)));
    assert_eq!(clone.lookup(first.key()), Ok(None));
    assert_eq!(
        identities.lookup(second.key()),
        Err(IdentityIndexError::LookupUnavailable)
    );
    assert_eq!(identities.overlay().len(), 1);
    drive(&mut controller, identities.resolve(&[second.key()])).unwrap();
    identities.reserve_validated(&[second]).unwrap();
    assert_eq!(
        identities.lookup(old.key()),
        Err(IdentityIndexError::LookupUnavailable)
    );
    assert!(
        drive(
            &mut controller,
            clone.resolve(&[old.key(), first.key(), second.key()])
        )
        .is_err()
    );
    assert_eq!(
        clone.lookup(old.key()),
        Err(IdentityIndexError::LookupUnavailable)
    );
    assert!(
        controller.jobs().is_empty(),
        "synchronous identity operations submit no file jobs"
    );
}

/// The identity index lives as long as its journal, and nothing asks it for
/// records. Of the active segment only the claims stay with it, in memory.
#[test]
fn async_identities_keep_only_the_claims_of_the_active_segment() {
    let (mut controller, mut journal) = empty();
    drive(&mut controller, append(&mut journal, 0));
    let control = drive(&mut controller, barrier(&mut journal, 1));
    drive(&mut controller, append(&mut journal, 1));
    let capture = |controller: &mut Controller, journal: &mut Journal| {
        let built = journal.build_index_snapshot(Boundary::Accepted, build_limits());
        drive(controller, built).unwrap()
    };
    let snapshot = capture(&mut controller, &mut journal);
    let rows = |snapshot: &crate::JournalIndexSnapshot| {
        let active = snapshot.active.as_deref().unwrap();
        (
            active.operation_count(),
            active.location_count(),
            active.batches().len(),
        )
    };
    assert_eq!(rows(&snapshot), (1, 3, 2));
    let identities = JournalIdentityIndex::new(snapshot.clone(), 2);
    assert!(identities.snapshot().active.is_none());
    assert_eq!(identities.snapshot().segment_references(), []);
    assert_eq!(identities.snapshot().through(), LogPosition::GENESIS);
    assert_eq!(identities.overlay().len(), 1);
    let unknown = IdentityKey::operation(OperationId::from_bytes([99; 16]));
    let keys = [control.key(), unknown];
    drive(&mut controller, identities.resolve(&keys)).unwrap();
    assert_eq!(identities.lookup(control.key()), Ok(Some(control)));
    assert_eq!(identities.lookup(unknown), Ok(None));

    // A build from the start finds what one that continues the last build does.
    drive(&mut controller, append(&mut journal, 2));
    crate::forget_index_prefix(&mut journal);
    let whole = capture(&mut controller, &mut journal);
    assert_eq!(rows(&whole), (1, 4, 3));
    let continued = capture(&mut controller, &mut journal);
    assert_eq!(rows(&continued), rows(&whole));
}

/// A handoff takes over what was sealed since the last one. It reads the
/// indexes of those segments, neither them nor the active one.
#[test]
fn async_identity_handoff_checks_lineage_and_every_claim_it_covers() {
    let (mut controller, mut journal) = empty();
    let before = drive(&mut controller, barrier(&mut journal, 1));
    let initial = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let mut identities = JournalIdentityIndex::new(initial, 4);
    let sealed_claim = drive(&mut controller, barrier(&mut journal, 2));
    identities.reserve_validated(&[sealed_claim]).unwrap();
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    let active = drive(&mut controller, barrier(&mut journal, 3));
    identities.reserve_validated(&[active]).unwrap();
    assert!(!crate::sealed_indexed(&journal));
    drive(
        &mut controller,
        crate::index_sealed(&mut journal, build_limits()),
    )
    .unwrap()
    .unwrap();
    assert!(crate::sealed_indexed(&journal));

    let mut logs = 0;
    let extended = drive_with(
        &mut controller,
        async {
            let known = identities.snapshot();
            let replacement = crate::capture_sealed(&mut journal, known, build_limits())
                .await
                .unwrap();
            identities.handoff(replacement).await
        },
        |operation| {
            if let Operation::Open { path, .. } = operation
                && path.extension().is_some_and(|it| it == "log")
            {
                logs += 1;
            }
            Effect::Normal
        },
    )
    .unwrap();
    assert_eq!(logs, 0, "a handoff reads no segment");
    assert_eq!(
        extended.snapshot().through().op_number,
        sealed_claim.op_number
    );
    let held: Vec<_> = extended.overlay().claims().collect();
    assert_eq!(held, [active]);
    drive(
        &mut controller,
        extended.resolve(&[before.key(), sealed_claim.key(), active.key()]),
    )
    .unwrap();
    for claim in [before, sealed_claim, active] {
        assert_eq!(extended.lookup(claim.key()), Ok(Some(claim)));
    }

    // The next one reads only the index of what was sealed since. Without a
    // new segment it reads nothing and changes nothing.
    let mut extended = extended;
    for (sealed, held) in [(true, 0), (false, 0)] {
        if sealed {
            drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
            drive(
                &mut controller,
                crate::index_sealed(&mut journal, build_limits()),
            )
            .unwrap()
            .unwrap();
        }
        let mut reads = 0;
        let next = drive_with(
            &mut controller,
            async {
                let known = extended.snapshot();
                let replacement = crate::capture_sealed(&mut journal, known, build_limits())
                    .await
                    .unwrap();
                extended.handoff(replacement).await
            },
            |operation| {
                reads += usize::from(matches!(operation, Operation::Read { offset: 0, .. }));
                Effect::Normal
            },
        )
        .unwrap();
        assert_eq!(reads, usize::from(sealed));
        assert_eq!(next.overlay().len(), held);
        extended = next;
        drive(
            &mut controller,
            extended.resolve(&[before.key(), sealed_claim.key(), active.key()]),
        )
        .unwrap();
        for claim in [before, sealed_claim, active] {
            assert_eq!(extended.lookup(claim.key()), Ok(Some(claim)));
        }
    }

    let absent = IdentityClaim {
        operation_id: OperationId::from_bytes(std::array::from_fn(|at| at as u8)),
        op_number: 2,
    };
    identities.reserve_validated(&[absent]).unwrap();
    let replacement = drive(
        &mut controller,
        crate::capture_sealed(&mut journal, identities.snapshot(), build_limits()),
    )
    .unwrap();
    assert!(matches!(
        drive(&mut controller, identities.handoff(replacement)),
        Err(JournalIdentityHandoffError::ClaimMissing)
    ));

    let (mut other_controller, mut other_journal) = empty();
    for id in [9, 2, 3] {
        drive(&mut other_controller, barrier(&mut other_journal, id));
    }
    drive(&mut other_controller, other_journal.roll_active(32768, 4)).unwrap();
    let known = drive(
        &mut other_controller,
        other_journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let conflicting = drive(
        &mut other_controller,
        crate::capture_sealed(&mut other_journal, &known, build_limits()),
    )
    .unwrap();
    assert!(matches!(
        drive(&mut other_controller, extended.handoff(conflicting)),
        Err(JournalIdentityHandoffError::SnapshotMismatch)
    ));
}

#[test]
fn async_identity_retirement_narrows_coverage_without_reading_files() {
    let (mut controller, mut journal) = empty();
    let retired = drive(&mut controller, barrier(&mut journal, 1));
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    let kept = drive(&mut controller, barrier(&mut journal, 2));
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    let snapshot = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let mut identities = JournalIdentityIndex::new(snapshot, 4);
    let overlay = drive(&mut controller, barrier(&mut journal, 3));
    drive(&mut controller, identities.resolve(&[overlay.key()])).unwrap();
    identities.reserve_validated(&[overlay]).unwrap();
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    let mut next = journal.next_manifest().unwrap();
    next.accepted = journal.accepted_position().unwrap();
    next.committed = next.accepted;
    drive(&mut controller, journal.install_metadata(next, None))
        .unwrap()
        .unwrap();
    let id = ozzy_proto::CheckpointId::from_bytes([0x55; 16]);
    let schema = Digest::from_bytes([0x56; 32]);
    let written = steps::write_checkpoint(&journal, id, schema, 8, b"checkpoint");
    let files = drive(&mut controller, written).unwrap();
    let selected = steps::select_checkpoint(&mut journal, &files);
    drive(&mut controller, selected).unwrap();
    let floors = crate::RetentionFloors::new(vec![]).unwrap();
    let one = crate::RetirementBudget {
        max_segments: 1,
        max_read_bytes: 65536,
    };
    drive(&mut controller, steps::retire(&mut journal, &floors, one)).unwrap();

    let first = journal.manifest().segments[0];
    assert_eq!(first.segment_id, 2);
    let wrong = SegmentReference {
        file_generation: 1,
        ..first
    };
    assert!(matches!(
        identities.retire_prefix(wrong),
        Err(JournalIndexError::LineageSegmentMismatch(2))
    ));
    let narrowed = identities.retire_prefix(first).unwrap();
    assert!(controller.jobs().is_empty(), "narrowing reads no files");
    drop(identities);
    assert!(journal.pins_released(&[1], &[]));
    assert!(!journal.pins_released(&[2], &[]));
    drive(
        &mut controller,
        narrowed.resolve(&[retired.key(), kept.key()]),
    )
    .unwrap();
    assert_eq!(narrowed.lookup(retired.key()), Ok(None));
    assert_eq!(narrowed.lookup(kept.key()), Ok(Some(kept)));
    assert_eq!(narrowed.lookup(overlay.key()), Ok(Some(overlay)));

    // Once every captured source retires, coverage re-anchors at the retained
    // history's predecessor and still hands off to a rebuilt snapshot.
    for _ in 0..2 {
        drive(&mut controller, steps::retire(&mut journal, &floors, one)).unwrap();
    }
    let first = journal.manifest().segments[0];
    assert_eq!(first.segment_id, 4);
    let mut anchored = narrowed.retire_prefix(first).unwrap();
    drop(narrowed);
    assert!(journal.pins_released(&[2], &[]));
    assert_eq!(anchored.snapshot().segment_references(), []);
    assert_eq!(anchored.snapshot().through().op_number, overlay.op_number);
    assert!(anchored.overlay().is_empty());
    let latest = drive(&mut controller, barrier(&mut journal, 4));
    drive(&mut controller, anchored.resolve(&[latest.key()])).unwrap();
    anchored.reserve_validated(&[latest]).unwrap();
    let replacement = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let extended = drive(&mut controller, anchored.handoff(replacement)).unwrap();
    drive(
        &mut controller,
        extended.resolve(&[overlay.key(), latest.key()]),
    )
    .unwrap();
    assert_eq!(extended.lookup(overlay.key()), Ok(None));
    assert_eq!(extended.lookup(latest.key()), Ok(Some(latest)));
}

#[test]
fn async_catalog_cold_lookups_can_interleave_and_cancel_without_poisoning() {
    let (mut controller, mut journal) = empty();
    let mut claims = Vec::new();
    for number in 0..6 {
        drive(&mut controller, append(&mut journal, number));
        claims.push(drive(&mut controller, barrier(&mut journal, number + 1)));
        drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    }
    let snapshot = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, build_limits()),
    )
    .unwrap();
    let index = JournalIdentityIndex::new(snapshot, 4);
    drive(&mut controller, index.resolve(&[claims[0].key()])).unwrap();
    let cold = [claims[4].key()];
    let mut first = Box::pin(index.resolve(&cold));
    assert!(poll(first.as_mut()).is_pending());
    assert_eq!(
        index.lookup(claims[0].key()),
        Err(IdentityIndexError::LookupUnavailable)
    );
    drop(first);
    // Cancellation leaves owned physical work behind, not a false negative.
    for (id, stage) in controller.jobs() {
        assert_eq!(stage, Stage::Queued);
        controller.execute(id, Effect::Normal).unwrap();
        controller.deliver(id).unwrap();
    }
    assert_eq!(
        index.lookup(claims[4].key()),
        Err(IdentityIndexError::LookupUnavailable)
    );
    let (a, b) = drive(&mut controller, async {
        tokio::join!(
            index.snapshot().find_operation(claims[4].operation_id),
            index.snapshot().find_operation(claims[5].operation_id),
        )
    });
    assert_eq!(
        a.unwrap().unwrap().entry.location.op_number,
        claims[4].op_number
    );
    assert_eq!(
        b.unwrap().unwrap().entry.location.op_number,
        claims[5].op_number
    );
    for number in [5, 0, 4, 1, 3, 2] {
        let (record, _) = drive(
            &mut controller,
            steps::read_offset(index.snapshot(), partition(), Offset::new(number)),
        )
        .unwrap();
        assert_eq!(record.offset.get(), number);
    }
    let unknown = IdentityKey::operation(OperationId::from_bytes([99; 16]));
    let mut failed = false;
    let result = drive_with(&mut controller, index.resolve(&[unknown]), |operation| {
        if !failed && matches!(operation, Operation::Read { .. }) {
            failed = true;
            Effect::FailBefore(io::ErrorKind::Other)
        } else {
            Effect::Normal
        }
    });
    assert!(failed && result.is_err());
    assert_eq!(
        index.lookup(unknown),
        Err(IdentityIndexError::LookupUnavailable)
    );
    drive(&mut controller, index.resolve(&[unknown])).unwrap();
    assert_eq!(index.lookup(unknown), Ok(None));
    assert!(!journal.is_faulted());
}

#[test]
fn async_written_snapshots_resume_with_the_same_entries_as_a_full_scan() {
    let (mut controller, mut journal) = empty();
    let mut positions = vec![drive(&mut controller, append(&mut journal, 6))];
    drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Written, build_limits()),
    )
    .unwrap();
    for offset in [7, 8] {
        positions.push(drive(&mut controller, append(&mut journal, offset)));
    }
    let resumed = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Written, build_limits()),
    )
    .unwrap();
    journal.run.indexes.forget_active();
    let full = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Written, build_limits()),
    )
    .unwrap();
    assert_eq!(resumed.through(), full.through());
    for (position, offset) in positions.iter().zip(6..) {
        assert!(drive(&mut controller, resumed.contains_position(*position)).unwrap());
        let read = |snapshot| steps::read_offset(snapshot, partition(), Offset::new(offset));
        let record = drive(&mut controller, read(&resumed)).unwrap();
        assert_eq!(record, drive(&mut controller, read(&full)).unwrap());
        assert_eq!(record.1, *position);
    }
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    drive(&mut controller, append(&mut journal, 9));
    let rolled = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Written, build_limits()),
    )
    .unwrap();
    for offset in 6..=9 {
        let read = steps::read_offset(&rolled, partition(), Offset::new(offset));
        let (record, _) = drive(&mut controller, read).unwrap();
        assert_eq!(record.offset, Offset::new(offset));
    }
}

#[test]
fn async_written_snapshots_validate_each_active_group_once() {
    let (mut controller, mut journal) = empty();
    let first = drive(&mut controller, append(&mut journal, 6));
    drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Written, build_limits()),
    )
    .unwrap();
    let handle = drive(
        &mut controller,
        journal.access.open(
            journal
                .root()
                .join("segments")
                .join(journal.manifest.segments.last().unwrap().file_name()),
            ozzy_io::OpenMode::ReadWrite,
            false,
            false,
        ),
    )
    .unwrap();
    // Damage inside the validated prefix is left to reopen, repair and scrub.
    drive(
        &mut controller,
        journal
            .access
            .write_all(&handle, crate::SEGMENT_HEADER_BYTES as u64, &[0xff; 8]),
    )
    .unwrap();
    let later = drive(&mut controller, append(&mut journal, 7));
    let resumed = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Written, build_limits()),
    )
    .unwrap();
    assert!(drive(&mut controller, resumed.contains_position(later)).unwrap());
    assert_eq!(resumed.through().op_number, later.op_number);
    journal.run.indexes.forget_active();
    assert!(
        drive(
            &mut controller,
            journal.build_index_snapshot(Boundary::Written, build_limits())
        )
        .is_err(),
        "an uncached scan validates the damaged prefix"
    );
    assert!(drive(&mut controller, resumed.contains_position(first)).is_err());
}
