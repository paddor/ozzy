use super::*;
use crate::{Digest, IndexSource, OperationLocation};
use ozzy_proto::GroupId;

fn partition() -> PartitionIncarnation {
    PartitionIncarnation::from_bytes([1; 16])
}

fn run(first: u64, count: u32, operation: u64, batch: u32) -> ActiveReadRun {
    ActiveReadRun {
        append_timestamp_millis: 0,
        first_offset: Offset::new(first),
        records: count,
        batch_index: batch,
        first_record_index: batch,
        operation: OperationLocation {
            segment_id: 1,
            entry_offset: operation * 4096,
            entry_bytes: 4096,
            op_number: operation,
            operation_digest: Digest::from_bytes([operation as u8; 32]),
        },
    }
}

fn index() -> ActiveReadIndex {
    ActiveReadIndex {
        source: IndexSource {
            group_id: GroupId::new(),
            segment_id: 1,
            valid_bytes: 16384,
            segment_digest: Digest::ZERO,
            first_op_number: 1,
            last_op_number: 3,
            last_operation_digest: Digest::from_bytes([3; 32]),
        },
        recordless: Vec::new(),
        partitions: ahash::AHashMap::from([(
            partition(),
            vec![
                run(10, 5, 1, 0),
                run(15, 7, 1, 1),
                run(22, 3, 2, 0),
                run(25, 2, 3, 0),
            ],
        )]),
        operations: 3,
        locations: 3,
    }
}

const fn limits(records: usize, runs: usize) -> CaptureLimits {
    CaptureLimits {
        records,
        runs,
        bytes: usize::MAX,
    }
}

#[test]
fn captured_ranges_match_individual_selection_under_every_boundary() {
    let index = index();
    for partition in [partition(), PartitionIncarnation::new()] {
        for start in 9..=29 {
            for end in 9..=29 {
                for cap in 0..=20 {
                    for through in 0..=3 {
                        let mut expected = Ok(Vec::new());
                        for entry in index
                            .entries(partition, Offset::new(start), Offset::new(end))
                            .take(cap)
                        {
                            match entry {
                                Ok(entry) if entry.location.operation.op_number > through => break,
                                Ok(entry) => expected.as_mut().unwrap().push(entry),
                                Err(error) => {
                                    expected = Err(error);
                                    break;
                                }
                            }
                        }
                        let captured = index
                            .capture(
                                partition,
                                Offset::new(start)..Offset::new(end),
                                limits(cap, usize::MAX),
                                through,
                            )
                            .map(|capture| capture.entries().collect::<Vec<_>>());
                        assert_eq!(
                            captured, expected,
                            "start={start} end={end} cap={cap} through={through}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn common_captures_keep_ranges_inline_and_do_not_retain_the_index() {
    let mut index = index();
    for (end, runs, spilled) in [
        (10, 0, false),
        (14, 1, false),
        (22, 2, false),
        (27, 4, true),
    ] {
        let capture = index
            .capture(
                partition(),
                Offset::new(10)..Offset::new(end),
                limits(1024, usize::MAX),
                3,
            )
            .unwrap();
        assert_eq!(capture.runs.len(), runs);
        assert_eq!(capture.runs.spilled(), spilled);
    }
    let capture = index
        .capture(
            partition(),
            Offset::new(12)..Offset::new(27),
            limits(1024, usize::MAX),
            2,
        )
        .unwrap();
    let expected = capture.runs.clone();
    index
        .partitions
        .get_mut(&partition())
        .unwrap()
        .push(run(27, 5, 4, 0));
    drop(index);
    assert_eq!(capture.runs, expected);
    let entries = capture.entries().collect::<Vec<_>>();
    assert_eq!(entries.len(), 13);
    assert_eq!(entries.first().unwrap().offset, Offset::new(12));
    assert_eq!(entries.last().unwrap().offset, Offset::new(24));
}

#[test]
fn a_capture_stops_after_its_most_runs() {
    let index = index();
    for (runs, records) in [(0, 0), (1, 3), (2, 10), (3, 13), (4, 15), (9, 15)] {
        let capture = index
            .capture(
                partition(),
                Offset::new(12)..Offset::new(27),
                limits(1024, runs),
                3,
            )
            .unwrap();
        assert_eq!(capture.runs.len(), runs.min(4));
        assert_eq!(capture.entries().count(), records);
    }
}

#[test]
fn capture_handles_extreme_offsets_without_wrapping() {
    let mut index = index();
    index
        .partitions
        .insert(partition(), vec![run(u64::MAX - 2, 2, 1, 0)]);
    let entries = index
        .capture(
            partition(),
            Offset::new(u64::MAX - 2)..Offset::new(u64::MAX),
            limits(usize::MAX, usize::MAX),
            1,
        )
        .unwrap()
        .entries()
        .collect::<Vec<_>>();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[1].offset.get(), u64::MAX - 1);
    let empty = index
        .capture(
            partition(),
            Offset::new(u64::MAX)..Offset::new(u64::MAX),
            limits(usize::MAX, usize::MAX),
            1,
        )
        .unwrap();
    assert_eq!(empty.entries().count(), 0);
    let mut invalid = run(10, 2, 1, 0);
    invalid.first_record_index = u32::MAX;
    index.partitions.insert(partition(), vec![invalid]);
    assert!(
        index
            .capture(
                partition(),
                Offset::new(10)..Offset::new(12),
                limits(2, usize::MAX),
                1
            )
            .is_err()
    );
}

#[test]
fn captures_end_with_the_operation_that_fills_the_reply() {
    let index = index();
    let captured = |bytes| {
        let limits = CaptureLimits {
            records: 100,
            runs: 100,
            bytes,
        };
        let range = Offset::new(10)..Offset::new(27);
        let captured = index.capture(partition(), range, limits, 3).unwrap();
        captured.entries().count()
    };
    let payload = 4096 - FRAMING as usize;
    // Both batches of the first operation count once, and are taken together.
    assert_eq!(captured(1), 12);
    assert_eq!(captured(payload), 12);
    assert_eq!(captured(payload + 1), 15);
    assert_eq!(captured(2 * payload + 1), 17);
}
