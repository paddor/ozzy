use super::*;
use crate::{
    JournalIndexError, JournalPartitionIndex as Index, PartitionReadLimits as ReadConfig,
    PartitionReadRange, PreparedOperationRecords, SharedJournalOperation,
};
use ozzy_journal::{ReadLimits, operation::canonical_body_digest};
use ozzy_proto::Offset;

fn read_config(resident: usize) -> ReadConfig {
    ReadConfig {
        index: crate::IndexBuildLimits {
            max_resident_bytes: resident,
            ..indexes::build_limits()
        },
        max_resident_operations: 128,
        cached_index_bytes: 1024,
        cached_indexes: 2,
        concurrent_reads: 1,
    }
}

fn append(
    controller: &mut Controller,
    journal: Journal,
    index: &mut Index,
    number: u8,
    backing: usize,
) -> Journal {
    append_body(
        controller,
        journal,
        index,
        indexes::append_body(number),
        backing,
    )
}

fn append_body(
    controller: &mut Controller,
    journal: Journal,
    index: &mut Index,
    bytes: Vec<u8>,
    backing: usize,
) -> Journal {
    let backing = backing.max(bytes.len());
    let operation = CanonicalOperation {
        kind: OperationKind::Append,
        body: &bytes,
        ..operation(&journal)
    };
    let records = PreparedOperationRecords::new(
        operation.header(),
        bytes.clone().into(),
        limits().operations,
    )
    .unwrap()
    .with_shared_backing_bytes(backing.max(bytes.len()));
    let mut pipeline = Pipeline::begin(Box::new(journal), 1).unwrap();
    let group = pipeline
        .begin_group_encoding()
        .unwrap()
        .encode_shared_raw(vec![SharedJournalOperation {
            header: operation.header(),
            body_digest: canonical_body_digest(&bytes),
            body: bytes.into(),
        }])
        .unwrap();
    let work = pipeline.prepare(group, backing).unwrap();
    let completed = drive(controller, work.write());
    let locations = pipeline.complete(completed).unwrap();
    let journal = pipeline.finish().unwrap();
    index.appended(&journal, &locations, &[records]).unwrap();
    journal
}

fn range(first: u64, end: u64, through: u64) -> PartitionReadRange {
    PartitionReadRange {
        partition: indexes::partition(),
        start: Offset::new(first),
        end: Offset::new(end),
        through,
    }
}

fn capture(
    index: &Index,
    journal: &Journal,
    first: u64,
    end: u64,
    through: u64,
) -> crate::PartitionRead {
    index
        .prepare_read(
            journal,
            range(first, end, through),
            ReadLimits {
                max_records: 16,
                max_bytes: 8192,
            },
        )
        .unwrap()
}

fn read(controller: &mut Controller, captured: crate::PartitionRead) -> (Vec<u64>, usize) {
    let mut offsets = Vec::new();
    let mut jobs = 0;
    drive_with(
        controller,
        captured.visit(|span| {
            for record in span.records() {
                assert_eq!(record.parts().next().unwrap(), b"payload");
                offsets.push(record.offset().get());
            }
            span.len()
        }),
        |_| {
            jobs += 1;
            Effect::Normal
        },
    )
    .unwrap();
    (offsets, jobs)
}

#[test]
fn async_incremental_reads_capture_exact_prefix_without_file_work() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(8192))).unwrap();
    let journal = append(&mut controller, journal, &mut index, 0, 0);
    let captured = capture(&index, &journal, 0, 1, 1);
    assert!(journal.run.pins.is_pinned(1));
    assert!(matches!(
        index.prepare_read(
            &journal,
            range(0, 1, 1),
            ReadLimits {
                max_records: 1,
                max_bytes: 8192
            }
        ),
        Err(JournalIndexError::ReadIndexCapacity)
    ));
    let journal = append(&mut controller, journal, &mut index, 1, 0);
    assert_eq!(read(&mut controller, captured), (vec![0], 0));
    assert!(!journal.run.pins.is_pinned(1));
    let captured = capture(&index, &journal, 0, 2, 1);
    assert_eq!(read(&mut controller, captured), (vec![0], 0));
    let captured = capture(&index, &journal, 0, 2, 2);
    assert_eq!(read(&mut controller, captured), (vec![0, 1], 0));
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn async_incremental_retry_read_selects_exact_offsets_and_positions() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    let mut journal = append(&mut controller, journal, &mut index, 0, 0);
    journal = append(&mut controller, journal, &mut index, 1, 0);
    journal = append(&mut controller, journal, &mut index, 2, 0);
    let limits = ReadLimits {
        max_records: 3,
        max_bytes: 8192,
    };
    let selected = drive(
        &mut controller,
        index.read_offsets_with_positions(
            &journal,
            indexes::partition(),
            &[Offset::new(0), Offset::new(2)],
            limits,
        ),
    )
    .unwrap()
    .expect("active offsets");
    assert_eq!(
        selected
            .iter()
            .map(|(record, position)| (record.offset.get(), position.op_number))
            .collect::<Vec<_>>(),
        [(0, 1), (2, 3)]
    );
    assert!(
        drive(
            &mut controller,
            index.read_offsets_with_positions(
                &journal,
                indexes::partition(),
                &[Offset::new(0), Offset::new(3)],
                limits,
            ),
        )
        .unwrap()
        .is_none()
    );
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn async_retry_reads_reuse_predecessor_and_cached_sealed_selectors() {
    let (mut controller, journal) = empty_journal();
    let mut config = read_config(0);
    config.cached_index_bytes = 8192;
    let mut index = drive(&mut controller, Index::open(&journal, config)).unwrap();
    let mut journal = append(&mut controller, journal, &mut index, 0, 0);
    for number in 1..=2 {
        drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
        index.rolled(&journal).unwrap();
        journal = append(&mut controller, journal, &mut index, number, 0);
        for offset in 0..number {
            let mut jobs = 0;
            let records = drive_with(
                &mut controller,
                index.read_offsets_with_positions(
                    &journal,
                    indexes::partition(),
                    &[Offset::new(u64::from(offset))],
                    ReadLimits {
                        max_records: 1,
                        max_bytes: 8192,
                    },
                ),
                |_| {
                    jobs += 1;
                    Effect::Normal
                },
            )
            .unwrap()
            .expect("retained sealed selector");
            assert_eq!(records.len(), 1);
            let (record, position) = &records[0];
            assert_eq!(record.offset.get(), u64::from(offset));
            assert_eq!(
                record.parts.as_slice(),
                &[bytes::Bytes::from_static(b"payload")]
            );
            assert_eq!(position.op_number, u64::from(offset) + 1);
            assert!(jobs <= 4, "retry must not rescan or publish indexes");
        }
    }
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn a_rolled_read_index_proves_what_a_retention_scan_finds() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    let partition = indexes::partition();
    assert_eq!(index.sealed_retirement_proof(&journal).unwrap(), None);
    let journal = append(&mut controller, journal, &mut index, 0, 0);
    let mut journal = append(&mut controller, journal, &mut index, 1, 0);
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    index.rolled(&journal).unwrap();
    let proof = index.sealed_retirement_proof(&journal).unwrap().unwrap();
    assert_eq!(controller.jobs().len(), 0);
    let summary = proof.retention_segment(partition);
    assert_eq!(summary.record_end, Offset::new(2));
    assert_eq!(
        summary,
        drive(&mut controller, journal.retention_segment(1, partition)).unwrap()
    );
    let position = journal.written_position().unwrap();
    let budget = crate::RetirementBudget {
        max_segments: 1,
        max_read_bytes: 1,
    };
    // A proven segment needs no read budget; one above the floors stops the prefix.
    let below = crate::RetentionFloors::new(vec![(partition, Offset::new(2))]).unwrap();
    let scan = journal
        .prepare_retirement_scan(below, position, budget, std::slice::from_ref(&proof))
        .unwrap();
    let mut read = false;
    let prefix = crate::test_io::drive_with(&mut controller, scan.scan(), |operation| {
        read |= matches!(operation, ozzy_io::Operation::Open { .. });
        ozzy_io::simulation::Effect::Normal
    })
    .unwrap();
    assert_eq!(prefix.references().len(), 1);
    assert!(!read, "a proven segment was read");
    let above = crate::RetentionFloors::new(vec![(partition, Offset::new(1))]).unwrap();
    let scan = journal
        .prepare_retirement_scan(above, position, budget, &[proof])
        .unwrap();
    assert_eq!(
        drive(&mut controller, scan.scan()).unwrap().references(),
        []
    );
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn async_resident_delivery_releases_file_protection_and_keeps_bounded_selection() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    let journal = append(&mut controller, journal, &mut index, 0, 0);
    let resident = capture(&index, &journal, 0, 1, 1).into_resident().unwrap();
    assert!(!journal.run.pins.is_pinned(1));
    let mut journal = append(&mut controller, journal, &mut index, 1, 0);
    let cold = capture(&index, &journal, 0, 1, 1)
        .into_resident()
        .unwrap_err();
    assert_eq!(read(&mut controller, cold).0, [0]);
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    index.rolled(&journal).unwrap();
    let mut offsets = Vec::new();
    resident
        .visit_spans(|span| {
            offsets.extend(span.records().map(|record| record.offset().get()));
            span.len()
        })
        .unwrap();
    assert_eq!(offsets, [0]);
    assert_eq!(controller.jobs().len(), 0);
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn async_read_cache_charges_whole_backing_and_evicted_reads_still_work() {
    for (resident, backing) in [(0, 0), (1024, 4096)] {
        let (mut controller, journal) = empty_journal();
        let mut index = drive(
            &mut controller,
            Index::open(&journal, read_config(resident)),
        )
        .unwrap();
        let journal = append(&mut controller, journal, &mut index, 0, backing);
        // The existing cache permits one newest oversized operation. Evict it
        // with a successor to exercise the cold path and full-backing charge.
        let journal = append(&mut controller, journal, &mut index, 1, backing);
        let captured = capture(&index, &journal, 0, 1, 1);
        let (offsets, jobs) = read(&mut controller, captured);
        assert_eq!(offsets, [0]);
        assert!(jobs > 0);
        drive(&mut controller, journal.close()).unwrap();
    }
}

#[test]
fn cold_loads_detach_shared_operations_within_the_byte_bound() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    let journal = append(&mut controller, journal, &mut index, 0, 0);
    // The successor evicts operation 0, so its read goes to the file.
    let journal = append(&mut controller, journal, &mut index, 1, 0);
    let load = |controller: &mut Controller, captured: crate::PartitionRead| {
        let mut jobs = 0;
        let loaded = drive_with(controller, captured.load(), |_| {
            jobs += 1;
            Effect::Normal
        })
        .unwrap();
        let mut offsets = Vec::new();
        loaded
            .visit_spans(|span| {
                for record in span.records() {
                    assert_eq!(record.parts().next().unwrap(), b"payload");
                    assert!(record.payload_backing(usize::MAX).is_some());
                    assert!(record.payload_backing(0).is_none());
                    offsets.push(record.offset().get());
                }
                span.len()
            })
            .unwrap();
        (offsets, jobs)
    };
    let (offsets, jobs) = load(&mut controller, capture(&index, &journal, 0, 2, 2));
    assert_eq!(offsets, [0, 1]);
    assert!(jobs > 0);
    assert!(!journal.run.pins.is_pinned(1));
    let captured = index
        .prepare_read(
            &journal,
            range(0, 2, 2),
            ReadLimits {
                max_records: 2,
                max_bytes: 1,
            },
        )
        .unwrap();
    assert_eq!(load(&mut controller, captured).0, [0]);
    drive(&mut controller, journal.close()).unwrap();
}

/// Records lie between the acknowledgements of their readers.
#[test]
fn cold_reads_take_small_neighbouring_operations_together() {
    let (mut controller, mut journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    journal = append(&mut controller, journal, &mut index, 0, 0);
    journal = barrier(&mut controller, journal, &mut index);
    journal = append(&mut controller, journal, &mut index, 1, 0);
    let mut headers = 0;
    let count = |operation: &Operation| {
        headers += usize::from(matches!(operation, Operation::Read { offset: 0, .. }));
        Effect::Normal
    };
    let captured = capture(&index, &journal, 0, 2, 3);
    let loaded = drive_with(&mut controller, captured.load(), count).unwrap();
    let mut offsets = Vec::new();
    let visited = loaded.visit_spans(|span| {
        offsets.extend(span.records().map(|record| record.offset().get()));
        span.len()
    });
    visited.unwrap();
    assert_eq!(offsets, [0, 1]);
    // One file read, which starts with the header, served both.
    assert_eq!(headers, 1);
    let (visited, _) = read(&mut controller, capture(&index, &journal, 0, 2, 3));
    assert_eq!(visited, [0, 1]);
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn cold_loads_stop_at_a_compressed_batch() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    let mut journal = journal;
    for first in [0, 2] {
        let body = indexes::packed_append_body(first);
        journal = append_body(&mut controller, journal, &mut index, body, 0);
    }
    let mut load = |first: u64| {
        let captured = capture(&index, &journal, first, 4, 2);
        let loaded = drive(&mut controller, captured.load()).unwrap();
        let mut offsets = Vec::new();
        loaded
            .visit_spans(|span| {
                for record in span.records() {
                    assert_eq!(record.parts().next().unwrap(), [7; 2048]);
                    offsets.push(record.offset().get());
                }
                span.len()
            })
            .unwrap();
        offsets
    };
    // Both batches fit the byte bound, but a reply carries only the first.
    assert_eq!(load(0), [0, 1]);
    // A partial batch is copied; the next compressed one starts a new reply.
    assert_eq!(load(1), [1]);
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn two_complete_backings_serve_prior_operations_without_file_jobs() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(
        &mut controller,
        Index::open(&journal, read_config(9 * 1024)),
    )
    .unwrap();
    let journal = append(&mut controller, journal, &mut index, 0, 4096);
    let journal = append(&mut controller, journal, &mut index, 1, 4096);
    let held = capture(&index, &journal, 0, 1, 2).into_resident().unwrap();
    assert_eq!(
        read(&mut controller, capture(&index, &journal, 0, 2, 2)),
        (vec![0, 1], 0)
    );

    let journal = append(&mut controller, journal, &mut index, 2, 4096);
    assert_eq!(
        read(&mut controller, capture(&index, &journal, 1, 3, 3)),
        (vec![1, 2], 0)
    );
    let mut offsets = Vec::new();
    held.visit_spans(|span| {
        offsets.extend(span.records().map(|record| record.offset().get()));
        span.len()
    })
    .unwrap();
    assert_eq!(offsets, [0]);
    let (offsets, jobs) = read(&mut controller, capture(&index, &journal, 0, 1, 3));
    assert_eq!(offsets, [0]);
    assert!(
        jobs > 0,
        "oldest backing should be evicted, while its held alias survives"
    );
    drive(&mut controller, journal.close()).unwrap();
}

/// Write one record-free operation: control work, or an append of duplicates.
fn barrier(controller: &mut Controller, journal: Journal, index: &mut Index) -> Journal {
    let body = [1_u8; 16];
    let operation = operation(&journal);
    let records = PreparedOperationRecords::new(
        operation.header(),
        body.to_vec().into(),
        limits().operations,
    )
    .unwrap();
    let mut pipeline = Pipeline::begin(Box::new(journal), 1).unwrap();
    let group = pipeline
        .begin_group_encoding()
        .unwrap()
        .encode_shared_raw(vec![SharedJournalOperation {
            header: operation.header(),
            body_digest: canonical_body_digest(&body),
            body: body.to_vec().into(),
        }])
        .unwrap();
    let work = pipeline.prepare(group, body.len()).unwrap();
    let completed = drive(controller, work.write());
    let locations = pipeline.complete(completed).unwrap();
    let journal = pipeline.finish().unwrap();
    index.appended(&journal, &locations, &[records]).unwrap();
    journal
}

/// The operation read, checked to be `number`, and the file jobs it took.
fn read_operation(
    controller: &mut Controller,
    index: &mut Index,
    journal: &Journal,
    number: u64,
) -> usize {
    let mut jobs = 0;
    let operation = drive_with(
        controller,
        index.read_operation_number(journal, number),
        |_| {
            jobs += 1;
            Effect::Normal
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(operation.op_number, number);
    jobs
}

/// Operations 1 and 2 in the first segment, 3 and 4 in the second, 5 and 6 in
/// the active one. Even numbers hold no record.
fn three_segments() -> (Controller, Journal, Index, ReadConfig) {
    let (mut controller, mut journal) = empty_journal();
    let config = read_config(0);
    let mut index = drive(&mut controller, Index::open(&journal, config)).unwrap();
    for number in 0..3 {
        if number != 0 {
            drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
            index.rolled(&journal).unwrap();
        }
        journal = append(&mut controller, journal, &mut index, number, 0);
        journal = barrier(&mut controller, journal, &mut index);
    }
    (controller, journal, index, config)
}

#[test]
fn operations_read_from_selectors_with_or_without_records() {
    let (mut controller, journal, mut index, _) = three_segments();
    for number in 1..=6 {
        read_operation(&mut controller, &mut index, &journal, number);
    }
    let beyond = drive(&mut controller, index.read_operation_number(&journal, 7)).unwrap();
    assert!(beyond.is_none());
    let before = drive(&mut controller, index.read_operation_number(&journal, 0)).unwrap();
    assert!(before.is_none());
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn a_new_owner_loads_only_the_segment_an_operation_is_in() {
    let (mut controller, mut journal, _, config) = three_segments();
    for segment in [1, 2] {
        drive(
            &mut controller,
            journal.build_sealed_index(segment, config.index),
        )
        .unwrap();
    }
    let mut index = drive(&mut controller, Index::open(&journal, config)).unwrap();
    let payload = read_operation(&mut controller, &mut index, &journal, 6);
    let first = read_operation(&mut controller, &mut index, &journal, 4);
    assert!(first > payload, "the first read loads the predecessor");
    for number in [3, 4] {
        let jobs = read_operation(&mut controller, &mut index, &journal, number);
        assert!(jobs <= payload, "its selectors stay: {number}");
    }
    read_operation(&mut controller, &mut index, &journal, 2);
    read_operation(&mut controller, &mut index, &journal, 1);
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn async_reader_predecessors_survive_rolls_and_cold_cache_misses() {
    let (mut controller, mut journal) = empty_journal();
    let mut config = read_config(0);
    config.cached_index_bytes = 0;
    let mut index = drive(&mut controller, Index::open(&journal, config)).unwrap();
    journal = append(&mut controller, journal, &mut index, 0, 0);
    let captured = capture(&index, &journal, 0, 1, 1);
    for number in 1..=3 {
        drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
        index.rolled(&journal).unwrap();
        journal = append(&mut controller, journal, &mut index, number, 0);
    }
    assert_eq!(read(&mut controller, captured).0, [0]);
    for number in 0..4 {
        let captured = capture(&index, &journal, number, number + 1, 4);
        assert_eq!(read(&mut controller, captured).0, [number]);
    }
    // Opening builds active state once, not again for each read.
    let reopened = drive(&mut controller, Index::open(&journal, config)).unwrap();
    let captured = capture(&reopened, &journal, 3, 4, 4);
    assert_eq!(read(&mut controller, captured).0, [3]);
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn async_cold_repair_reuses_selected_index_after_cache_eviction() {
    let (mut controller, mut journal) = empty_journal();
    let mut config = read_config(0);
    config.cached_index_bytes = 8192;
    let mut index = drive(&mut controller, Index::open(&journal, config)).unwrap();
    journal = append(&mut controller, journal, &mut index, 0, 0);
    for number in 1..=6 {
        drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
        index.rolled(&journal).unwrap();
        journal = append(&mut controller, journal, &mut index, number, 0);
    }
    let (previous, payload_jobs) = read(&mut controller, capture(&index, &journal, 5, 6, 7));
    assert_eq!(previous, [5]);
    let (oldest, cold_jobs) = read(&mut controller, capture(&index, &journal, 0, 1, 7));
    assert_eq!(oldest, [0]);
    assert!(
        cold_jobs > payload_jobs,
        "first cold repair must build its index"
    );
    for _ in 0..4 {
        let (oldest, jobs) = read(&mut controller, capture(&index, &journal, 0, 1, 7));
        assert_eq!(oldest, [0]);
        assert!(
            jobs > 0 && jobs <= payload_jobs,
            "repair must read only selected payload"
        );
    }
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn async_sequential_cold_reads_load_an_oversized_index_once_per_window() {
    let (mut controller, mut journal) = empty_journal();
    let mut config = read_config(0);
    // The sealed index of 7 runs exceeds the budget; a window holds 3.
    config.cached_index_bytes = 800;
    config.cached_indexes = 1;
    let mut index = drive(&mut controller, Index::open(&journal, config)).unwrap();
    journal = append(&mut controller, journal, &mut index, 0, 0);
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    index.rolled(&journal).unwrap();
    for number in 1..8 {
        journal = append(&mut controller, journal, &mut index, number, 0);
    }
    // Two rolls leave those records neither active nor in `previous`.
    for number in 8..10 {
        drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
        index.rolled(&journal).unwrap();
        journal = append(&mut controller, journal, &mut index, number, 0);
    }
    let mut loads = 0;
    for offset in 1..8 {
        let captured = capture(&index, &journal, offset, offset + 1, 11);
        let mut offsets = Vec::new();
        crate::test_io::drive_with(
            &mut controller,
            captured.visit(|span| {
                offsets.extend(span.records().map(|record| record.offset().get()));
                span.len()
            }),
            |operation| {
                if let ozzy_io::Operation::Open { path, .. } = operation
                    && path
                        .parent()
                        .is_some_and(|parent| parent.ends_with("indexes"))
                {
                    loads += 1;
                }
                Effect::Normal
            },
        )
        .unwrap();
        assert_eq!(offsets, [offset]);
    }
    // Each read used to load the newest sealed index, then this one.
    assert!(loads <= 3, "{loads} index loads for 7 sequential reads");
    drive(&mut controller, journal.close()).unwrap();
}

/// Drive `future` and count the index loads it starts.
fn index_loads<T>(controller: &mut Controller, future: impl Future<Output = T>) -> (T, usize) {
    let mut loads = 0;
    let output = drive_with(controller, future, |operation| {
        if let Operation::Open { path, .. } = operation
            && path
                .parent()
                .is_some_and(|parent| parent.ends_with("indexes"))
        {
            loads += 1;
        }
        Effect::Normal
    });
    (output, loads)
}

#[test]
fn cold_lookups_by_number_load_an_oversized_index_once_per_window() {
    let (mut controller, mut journal) = empty_journal();
    let mut config = read_config(0);
    // The sealed index of 7 operations exceeds the budget; a window holds 3.
    config.cached_index_bytes = 800;
    config.cached_indexes = 1;
    let mut index = drive(&mut controller, Index::open(&journal, config)).unwrap();
    journal = append(&mut controller, journal, &mut index, 0, 0);
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    index.rolled(&journal).unwrap();
    // Operations 2 to 7 hold records, 8 none.
    for number in 1..7 {
        journal = append(&mut controller, journal, &mut index, number, 0);
    }
    journal = barrier(&mut controller, journal, &mut index);
    // Two rolls leave them neither active nor in `previous`.
    for number in 8..10 {
        drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
        index.rolled(&journal).unwrap();
        journal = append(&mut controller, journal, &mut index, number, 0);
    }
    let mut lookup = |controller: &mut Controller, number| {
        let (read, loads) = index_loads(controller, index.read_operation_number(&journal, number));
        assert_eq!(read.unwrap().unwrap().op_number, number);
        loads
    };
    // A flow check asks for the same old operation again and again.
    let loads: usize = (0..5).map(|_| lookup(&mut controller, 2)).sum();
    assert_eq!(loads, 1, "each lookup used to load the index");
    let loads: usize = (2..=8).map(|number| lookup(&mut controller, number)).sum();
    assert!(loads <= 2, "{loads} index loads for 7 sequential lookups");
    // A run that loads uses the whole index; a kept window ends a run.
    let run = |controller: &mut Controller, first| {
        let limits = crate::OperationRunLimits {
            first,
            through: 11,
            max_operations: 16,
            max_bytes: 1 << 20,
        };
        let captured = index.prepare_operation_run(&journal, limits).unwrap();
        let (operations, loads) = index_loads(controller, captured.unwrap().read());
        let numbers: Vec<u64> = operations.unwrap().iter().map(|o| o.op_number).collect();
        (numbers, loads)
    };
    assert_eq!(run(&mut controller, 2), ((2..=8).collect(), 1));
    assert_eq!(run(&mut controller, 3), (vec![3, 4], 0));
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn async_read_cancellation_releases_admission_without_invalidating_owner() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    let journal = append(&mut controller, journal, &mut index, 0, 0);
    let journal = append(&mut controller, journal, &mut index, 1, 0);
    let captured = capture(&index, &journal, 0, 1, 1);
    drop(captured);
    assert!(!journal.run.pins.is_pinned(1));
    let captured = capture(&index, &journal, 0, 1, 1);
    #[expect(
        clippy::redundant_closure_for_method_calls,
        reason = "closure is higher-ranked over record lifetime"
    )]
    let mut future = Box::pin(captured.visit(|span| span.len()));
    assert!(poll(future.as_mut()).is_pending());
    let jobs = controller.jobs();
    assert_eq!(jobs.len(), 1);
    drop(future);
    for (id, _) in jobs {
        controller.execute(id, Effect::Normal).unwrap();
        controller.deliver(id).unwrap();
    }
    let captured = capture(&index, &journal, 0, 1, 1);
    assert_eq!(read(&mut controller, captured).0, [0]);
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn async_read_obeys_byte_limits_and_rejects_uninstalled_index_growth() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(8192))).unwrap();
    let mut journal = append(&mut controller, journal, &mut index, 0, 0);
    journal = append(&mut controller, journal, &mut index, 1, 0);
    for bytes in [1, 7, 13] {
        let captured = index
            .prepare_read(
                &journal,
                range(0, 2, 2),
                ReadLimits {
                    max_records: 2,
                    max_bytes: bytes,
                },
            )
            .unwrap();
        assert_eq!(read(&mut controller, captured).0, [0]);
    }
    let body = indexes::append_body(2);
    let operation = CanonicalOperation {
        kind: OperationKind::Append,
        body: &body,
        ..operation(&journal)
    };
    drive(
        &mut controller,
        journal.append(&[operation], BodyEncoding::Raw),
    )
    .unwrap();
    assert!(matches!(
        index.prepare_read(
            &journal,
            range(0, 3, 3),
            ReadLimits {
                max_records: 3,
                max_bytes: 8192
            }
        ),
        Err(JournalIndexError::StaleCatalog)
    ));
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn retirement_prunes_live_reader_sources_and_preserves_already_captured_reads() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(8192))).unwrap();
    let mut journal = append(&mut controller, journal, &mut index, 0, 1024);
    let held = capture(&index, &journal, 0, 1, 1);
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    index.rolled(&journal).unwrap();
    journal = append(&mut controller, journal, &mut index, 1, 1024);
    drive(
        &mut controller,
        journal.sync_through(journal.writer().written_position()),
    )
    .unwrap();
    let mut next = journal.next_manifest().unwrap();
    next.accepted = journal.written_position().unwrap();
    next.committed = next.accepted;
    drive(&mut controller, journal.install_metadata(next))
        .unwrap()
        .unwrap();
    let id = ozzy_proto::CheckpointId::from_bytes([0x71; 16]);
    let schema = Digest::from_bytes([0x72; 32]);
    let written = steps::write_checkpoint(&journal, id, schema, 8, b"retained state");
    let files = drive(&mut controller, written).unwrap();
    let selected = steps::select_checkpoint(&mut journal, &files);
    drive(&mut controller, selected).unwrap();
    let retired = drive(
        &mut controller,
        steps::retire(
            &mut journal,
            &crate::RetentionFloors::new(vec![(indexes::partition(), Offset::new(1))]).unwrap(),
            crate::RetirementBudget {
                max_segments: 1,
                max_read_bytes: 32768,
            },
        ),
    )
    .unwrap();
    assert_eq!(retired.unreferenced_segment_ids, [1]);
    index
        .retired(&journal, &retired.unreferenced_segment_ids)
        .unwrap();
    let cleanup = drive(&mut controller, journal.reclaim_unreferenced_segments(1)).unwrap();
    assert_eq!(cleanup.pinned_segment_ids, [1]);
    assert_eq!(read(&mut controller, held).0, [0]);
    let current = capture(&index, &journal, 1, 2, 2);
    assert_eq!(read(&mut controller, current), (vec![1], 0));
    let cleanup = drive(&mut controller, journal.reclaim_unreferenced_segments(1)).unwrap();
    assert_eq!(cleanup.removed_segment_ids, [1]);
    drive(&mut controller, journal.close()).unwrap();
}

#[test]
fn retirement_drops_cached_read_handles_so_cleanup_frees_the_segment() {
    let (mut controller, journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    let mut journal = append(&mut controller, journal, &mut index, 0, 1024);
    drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    index.rolled(&journal).unwrap();
    journal = append(&mut controller, journal, &mut index, 1, 1024);
    drive(
        &mut controller,
        journal.sync_through(journal.writer().written_position()),
    )
    .unwrap();
    // A file read of the sealed segment leaves a cached read handle.
    let (offsets, jobs) = read(&mut controller, capture(&index, &journal, 0, 1, 2));
    assert_eq!(offsets, [0]);
    assert_ne!(jobs, 0, "the sealed read uses the segment file");
    let mut next = journal.next_manifest().unwrap();
    next.accepted = journal.written_position().unwrap();
    next.committed = next.accepted;
    drive(&mut controller, journal.install_metadata(next))
        .unwrap()
        .unwrap();
    let id = ozzy_proto::CheckpointId::from_bytes([0x73; 16]);
    let schema = Digest::from_bytes([0x74; 32]);
    let written = steps::write_checkpoint(&journal, id, schema, 8, b"retained state");
    let files = drive(&mut controller, written).unwrap();
    let selected = steps::select_checkpoint(&mut journal, &files);
    drive(&mut controller, selected).unwrap();
    let retired = drive(
        &mut controller,
        steps::retire(
            &mut journal,
            &crate::RetentionFloors::new(vec![(indexes::partition(), Offset::new(1))]).unwrap(),
            crate::RetirementBudget {
                max_segments: 1,
                max_read_bytes: 32768,
            },
        ),
    )
    .unwrap();
    assert_eq!(retired.unreferenced_segment_ids, [1]);
    index
        .retired(&journal, &retired.unreferenced_segment_ids)
        .unwrap();
    let path = std::path::Path::new("/group/segments/1.log");
    let segment = controller.image().bytes(path, false).unwrap().len()
        + controller.image().bytes(path, true).unwrap().len();
    // With a written spare already kept, cleanup unlinks the segment.
    drive(
        &mut controller,
        super::orphans::put_file(&journal, "/group/segments/spare.log".into(), b"spare"),
    );
    let before = controller.image().stored_bytes();
    let cleanup = drive(&mut controller, journal.reclaim_unreferenced_segments(1)).unwrap();
    assert_eq!(cleanup.removed_segment_ids, [1]);
    controller.jobs();
    assert!(!controller.image().exists(path, false));
    assert!(
        before - controller.image().stored_bytes() >= segment,
        "no cached handle keeps the removed segment's bytes"
    );
    drive(&mut controller, journal.close()).unwrap();
}

/// The operation numbers of the run from `first`, and the bytes it read.
fn run(
    controller: &mut Controller,
    index: &Index,
    journal: &Journal,
    first: u64,
) -> Option<(Vec<u64>, usize)> {
    let limits = crate::OperationRunLimits {
        first,
        through: 6,
        max_operations: 8,
        max_bytes: 32768,
    };
    let captured = index.prepare_operation_run(journal, limits).unwrap()?;
    let mut read = 0;
    let operations = drive_with(controller, captured.read(), |operation| {
        if let Operation::Read { length, .. } = operation {
            read += length;
        }
        Effect::Normal
    })
    .unwrap();
    Some((operations.iter().map(|o| o.op_number).collect(), read))
}

#[test]
fn operation_runs_read_one_segment_by_its_selectors() {
    let (mut controller, mut journal, index, config) = three_segments();
    // Active and newest sealed selectors are in memory; a run ends with its
    // segment and reads only its extent and the segment header.
    let (active, read) = run(&mut controller, &index, &journal, 5).unwrap();
    assert_eq!(active, [5, 6]);
    assert!(read < 16384, "{read}");
    assert_eq!(run(&mut controller, &index, &journal, 4).unwrap().0, [4]);
    // An older segment's selectors load through the cold cache, once.
    drive(&mut controller, journal.build_sealed_index(1, config.index)).unwrap();
    assert_eq!(run(&mut controller, &index, &journal, 1).unwrap().0, [1, 2]);
    let (_, cached) = run(&mut controller, &index, &journal, 2).unwrap();
    assert!(cached < 16384, "{cached}");
    assert!(run(&mut controller, &index, &journal, 7).is_none());
    assert!(run(&mut controller, &index, &journal, 0).is_none());
    drive(&mut controller, journal.close()).unwrap();
}
