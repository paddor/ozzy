//! Loads of records that no longer are in memory.

use super::*;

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
                    assert_eq!(record.parts().next().unwrap(), [7; 8192]);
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

/// Load from `first` on: the offsets and how many file jobs it took.
fn load(
    controller: &mut Controller,
    captured: crate::PartitionRead,
) -> Result<(Vec<u64>, usize), JournalIndexError> {
    let (mut jobs, mut offsets) = (0, Vec::new());
    let loaded = drive_with(controller, captured.load(), |_| {
        jobs += 1;
        Effect::Normal
    })?;
    loaded.visit_spans(|span| {
        offsets.extend(span.records().map(|record| record.offset().get()));
        span.len()
    })?;
    Ok((offsets, jobs))
}

#[test]
fn cold_loads_go_on_in_what_the_last_one_read_too_far() {
    let (mut controller, mut journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    for first in [0, 2, 4, 6] {
        let body = indexes::packed_append_body(first);
        journal = append_body(&mut controller, journal, &mut index, body, 0);
    }
    let mut at = |first, through| {
        load(
            &mut controller,
            capture(&index, &journal, first, 6, through),
        )
        .unwrap()
    };
    let (offsets, jobs) = at(0, 3);
    assert_eq!(offsets, [0, 1]);
    assert!(jobs > 0);
    assert_eq!(at(2, 3), (vec![2, 3], 0));
    assert_eq!(at(4, 3), (vec![4, 5], 0));
    // All of it was taken, so nothing is left for a reader that starts over.
    let (offsets, jobs) = at(0, 3);
    assert_eq!(offsets, [0, 1]);
    assert!(jobs > 0);
    drive(&mut controller, journal.close()).unwrap();
}

/// The header of a segment never changes, so a reader that goes on in the same
/// segment reads only records.
#[test]
fn cold_loads_that_go_on_in_a_segment_do_not_read_its_header_again() {
    let (mut controller, mut journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    for first in 0..4 {
        journal = append(&mut controller, journal, &mut index, first, 0);
    }
    let mut at = |first| {
        let (mut headers, mut offsets) = (0, Vec::new());
        // One record fills the reply, so each load ends with what it read.
        let limits = ReadLimits {
            max_records: 4,
            max_bytes: 1,
        };
        let captured = index.prepare_read(&journal, range(first, 3, 4), limits);
        let loaded = drive_with(&mut controller, captured.unwrap().load(), |operation| {
            if let Operation::Read { offset, .. } = operation {
                headers += usize::from(*offset == 0);
            }
            Effect::Normal
        });
        let visited = loaded.unwrap().visit_spans(|span| {
            offsets.extend(span.records().map(|record| record.offset().get()));
            span.len()
        });
        visited.unwrap();
        (offsets, headers)
    };
    assert_eq!(at(0), (vec![0], 1));
    assert_eq!(at(1), (vec![1], 0));
    assert_eq!(at(2), (vec![2], 0));
    drive(&mut controller, journal.close()).unwrap();
}

/// Damage in what was read too far is neither delivered nor final: the next
/// load reads the file again, and only damage found there is an error.
#[test]
fn bytes_left_from_the_last_load_are_read_again_when_they_do_not_match() {
    let (mut controller, mut journal) = empty_journal();
    let mut index = drive(&mut controller, Index::open(&journal, read_config(0))).unwrap();
    for first in [0, 2, 4] {
        let body = indexes::packed_append_body(first);
        journal = append_body(&mut controller, journal, &mut index, body, 0);
    }
    let second = capture(&index, &journal, 2, 4, 2)
        .first_operation()
        .unwrap();
    let path = journal.root().join("segments/1.log");
    let body = usize::try_from(second.entry_offset).unwrap() + crate::ENTRY_HEADER_BYTES;
    for whole in [true, false] {
        controller.damage(&path, body).unwrap();
        let first = load(&mut controller, capture(&index, &journal, 0, 6, 3));
        assert_eq!(first.unwrap().0, [0, 1]);
        if whole {
            controller.damage(&path, body).unwrap();
        }
        let next = load(&mut controller, capture(&index, &journal, 2, 6, 3));
        match next {
            Ok((offsets, jobs)) => assert!(whole && offsets == [2, 3] && jobs > 0),
            Err(error) => assert!(!whole, "{error}"),
        }
    }
    drive(&mut controller, journal.close()).unwrap();
}
