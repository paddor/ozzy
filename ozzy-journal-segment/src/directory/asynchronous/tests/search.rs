//! Searches for a message ID over sealed and active segments, against a plain
//! list of the same records.

use super::indexes::{batch_body, build_limits, partition};
use super::*;
use crate::{JournalIndexBoundary as Boundary, JournalIndexSnapshot, SeekOrder, SeekQuery};
use ozzy_proto::{MessageId, Offset};

/// A record of the journal: the operation that holds it, and its ID. Its place
/// in the list is its offset.
type Records = Vec<(u64, MessageId)>;

const SEGMENTS: usize = 3;
const OPERATIONS: usize = 6;

/// `SEGMENTS` segments of `OPERATIONS` appends each, the last one active. Batch
/// sizes vary and `id` picks each record's ID by offset.
fn journal(id: impl Fn(u64) -> MessageId) -> (Controller, JournalIndexSnapshot, Records) {
    let (mut controller, mut journal) = empty_journal();
    let mut records = Records::new();
    drive(&mut controller, async {
        for segment in 0..SEGMENTS {
            if segment != 0 {
                journal.roll_active(32768, 4).await.unwrap();
            }
            for number in 0..OPERATIONS {
                let template = operation(&journal);
                let first = records.len() as u64;
                let ids: Vec<_> = (first..).map(&id).take(number % 4 + 1).collect();
                records.extend(ids.iter().map(|id| (template.op_number, *id)));
                let body = batch_body(first, &ids);
                let append = CanonicalOperation {
                    kind: OperationKind::Append,
                    body: &body,
                    ..template
                };
                let written = journal.append(&[append]).await.unwrap();
                journal.sync_through(written).await.unwrap();
            }
        }
    });
    let limits = build_limits();
    let snapshot = drive(
        &mut controller,
        journal.build_index_snapshot(Boundary::Accepted, limits),
    )
    .unwrap();
    (controller, snapshot, records)
}

/// An ID anywhere in the ID space, from a set small enough to repeat.
fn scattered(offset: u64) -> MessageId {
    let picked = (offset * 7 + offset / 5) % 17;
    MessageId::from_bytes(
        u128::from(picked + 1)
            .wrapping_mul(u128::MAX / 19)
            .to_be_bytes(),
    )
}

/// IDs that ascend with the offset, as generated ones do.
fn generated(offset: u64) -> MessageId {
    MessageId::from_bytes((u128::from(offset + 1) << 64).to_be_bytes())
}

fn everything(records: &Records) -> SeekQuery {
    SeekQuery {
        partition: partition(),
        retained_from: Offset::ZERO,
        confirmed_end: Offset::new(records.len() as u64),
        through: u64::MAX,
    }
}

/// What `find_id` answers, and how many spans of operations it read. The read of
/// a span begins with the segment's header.
fn find(
    controller: &mut Controller,
    snapshot: &JournalIndexSnapshot,
    query: SeekQuery,
    id: MessageId,
    order: SeekOrder,
) -> (Option<u64>, usize) {
    let mut reads = 0;
    let found = drive_with(
        controller,
        snapshot.find_id(query, id, order),
        |operation| {
            // Reads run protected by the store's lock.
            let operation = match operation {
                Operation::Protected { operation, .. } => operation,
                operation => operation,
            };
            reads += usize::from(matches!(operation, Operation::Read { offset: 0, .. }));
            Effect::Normal
        },
    );
    (found.unwrap().map(Offset::get), reads)
}

#[test]
fn an_id_search_finds_what_a_look_at_every_record_finds() {
    let (mut controller, snapshot, records) = journal(scattered);
    let end = records.len() as u64;
    let last = records.last().unwrap().0;
    let absent = MessageId::from_bytes([0x77; 16]);
    let mut searched: Vec<_> = records.iter().map(|(_, id)| *id).collect();
    searched.sort_unstable();
    searched.dedup();
    assert!(searched.len() < records.len(), "some IDs repeat");
    searched.push(absent);
    let bounds = [
        (0, end, u64::MAX),
        (0, end, last / 2),
        (5, end, u64::MAX),
        (0, end - 3, u64::MAX),
        (end / 3, end / 2, u64::MAX),
        (end / 2, end / 2, u64::MAX),
    ];
    for (floor, end, through) in bounds {
        let query = SeekQuery {
            retained_from: Offset::new(floor),
            confirmed_end: Offset::new(end),
            through,
            ..everything(&records)
        };
        for &id in &searched {
            let mut matches = (0..).zip(&records).filter(|(offset, (operation, held))| {
                *held == id && *operation <= through && (floor..end).contains(offset)
            });
            let oldest = matches.next().map(|(offset, _)| offset);
            let newest = matches.last().map(|(offset, _)| offset).or(oldest);
            for (order, expected) in [(SeekOrder::Oldest, oldest), (SeekOrder::Newest, newest)] {
                let (found, _) = find(&mut controller, &snapshot, query, id, order);
                assert_eq!(found, expected, "{id:?} {order:?} in {query:?}");
            }
        }
    }
    let other = SeekQuery {
        partition: ozzy_proto::PartitionIncarnation::from_bytes([0x21; 16]),
        ..everything(&records)
    };
    let found = find(
        &mut controller,
        &snapshot,
        other,
        searched[0],
        SeekOrder::Oldest,
    );
    assert_eq!(found, (None, 0));
}

#[test]
fn a_search_for_a_generated_id_reads_one_operation() {
    let (mut controller, snapshot, records) = journal(generated);
    let query = everything(&records);
    for order in [SeekOrder::Oldest, SeekOrder::Newest] {
        for (offset, (_, id)) in (0..).zip(&records) {
            let found = find(&mut controller, &snapshot, query, *id, order);
            assert_eq!(found, (Some(offset), 1));
        }
        // An ID that no batch can hold costs no read.
        let absent = generated(records.len() as u64);
        let found = find(&mut controller, &snapshot, query, absent, order);
        assert_eq!(found, (None, 0));
    }
}

/// An ID anywhere in the ID space, as a random UUID is.
fn random(offset: u64) -> MessageId {
    let number = xxhash_rust::xxh3::xxh3_128(&offset.to_be_bytes());
    MessageId::from_bytes(number.to_be_bytes())
}

#[test]
fn a_search_for_a_random_id_reads_little_else() {
    let (mut controller, snapshot, records) = journal(random);
    let query = everything(&records);
    let (mut searches, mut extra) = (0, 0);
    for order in [SeekOrder::Oldest, SeekOrder::Newest] {
        for (offset, (_, id)) in (0..).zip(&records) {
            let (found, reads) = find(&mut controller, &snapshot, query, *id, order);
            assert_eq!(found, Some(offset));
            searches += 1;
            extra += reads - 1;
        }
        for absent in 1000..1100 {
            let (found, reads) = find(&mut controller, &snapshot, query, random(absent), order);
            assert_eq!(found, None);
            searches += 1;
            extra += reads;
        }
    }
    // Ranges alone would admit most batches: at least one read per segment.
    assert!(
        extra * 10 < searches,
        "{extra} reads for nothing in {searches}"
    );
}

#[test]
fn a_search_through_every_record_reads_neighbours_together() {
    // IDs so close together that no batch gets a filter, and all ranges
    // include the one in the middle.
    let number = |number: u128| MessageId::from_bytes(number.to_be_bytes());
    let close = |offset: u64| number(if offset.is_multiple_of(2) { 1 } else { 3 });
    let (mut controller, snapshot, records) = journal(close);
    let absent = number(2);
    for order in [SeekOrder::Oldest, SeekOrder::Newest] {
        let query = everything(&records);
        let found = find(&mut controller, &snapshot, query, absent, order);
        assert_eq!(found, (None, SEGMENTS));
    }
}
