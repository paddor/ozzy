//! Sources that releases read where they were written.

use super::*;
use crate::replica_journal::owned::held::ReleaseBounds;
use ozzy_journal_segment::WrittenOperation;

/// A delay partition whose segment has room for many held records.
fn roomy() -> (Controller, OwnedJournal, Driver) {
    let (mut controller, io) = setup();
    let mut config = local_config();
    config.delay = Some(DelayLimits::new(100));
    config.limits.io.max_segment_bytes = 1 << 18;
    let (mut journal, mut driver) = drive(
        &mut controller,
        OwnedJournal::format_local(config, io, JournalGeneration(1), 1 << 18),
    )
    .unwrap();
    initialize(&mut controller, &mut journal, &mut driver);
    (controller, journal, driver)
}

#[test]
fn release_reads_sources_where_they_were_written() {
    let (mut controller, mut journal, mut driver) = delayed(16);
    scheduled(
        &mut controller,
        &mut journal,
        &mut driver,
        0,
        &[NOW, NOW + 1_000],
    );
    let rows = journal.delayed.held_mut().unwrap();
    rows.keep_no_bodies();
    let source = rows.prefix().next().unwrap().1.operation;
    assert!(rows.location(source).is_some());
    assert!(journal.writeback.operation_bytes(source).is_none());
    for now in [NOW, NOW + 1_000] {
        let proposal = release(&mut controller, &mut journal, &driver, now).unwrap();
        let result = validate(&mut controller, &mut journal, &driver, proposal, now);
        accept(&mut controller, &mut journal, &mut driver, result);
    }
    // No release built an index snapshot to read its source.
    assert!(journal.delayed.held().unwrap().indexes.release.is_none());
    assert!(journal.delayed.held().unwrap().location(source).is_none());
    assert_eq!(held(&journal), (0, 2, Offset::new(2)));
    assert_eq!(readable(&mut controller, &mut journal, &driver), [1, 2]);
}

#[test]
fn one_read_takes_sources_that_lie_close_together() {
    let (mut controller, mut journal, mut driver) = delayed(16);
    for sequence in 0..4 {
        scheduled(
            &mut controller,
            &mut journal,
            &mut driver,
            sequence,
            &[NOW + sequence],
        );
    }
    let rows = journal.delayed.held_mut().unwrap();
    rows.keep_no_bodies();
    let written = rows
        .prefix()
        .map(|(_, pending)| rows.location(pending.operation).unwrap())
        .collect::<Vec<_>>();
    let read = |journal: &OwnedJournal, at: WrittenOperation| {
        let journal = journal.journal.readable().unwrap();
        journal.prepare_operation_read(at).unwrap().unwrap()
    };

    // Only later operations close behind in the same file join.
    let mut joined = read(&journal, written[1]);
    assert!(!joined.join(written[0]));
    assert!(!joined.join(written[1]));
    let moved = |change: fn(&mut WrittenOperation)| {
        let mut moved = written[2];
        change(&mut moved);
        moved
    };
    assert!(!joined.join(moved(|it| it.location.segment_id += 1)));
    assert!(!joined.join(moved(|it| it.file_generation += 1)));
    assert!(!joined.join(moved(|it| it.generation = JournalGeneration(9))));
    assert!(joined.join(written[2]));
    assert!(joined.join(written[3]));
    let opened = drive(&mut controller, joined.open()).unwrap();
    let mut reads = opened.reads();
    let operations = drive(&mut controller, reads.next().unwrap()).unwrap();
    assert!(reads.next().is_none());
    let numbers = operations.iter().map(|it| it.op_number);
    assert!(numbers.eq(written[1..].iter().map(|it| it.location.op_number)));

    // So a release of all four is one read, which starts with the header.
    let ticket = driver.begin_validation().unwrap();
    let mut reads = 0;
    let turn = drive_except(
        &mut controller,
        journal.release_turn(ticket, NOW + 3),
        None,
        |operation| {
            let header = matches!(operation.unprotected(), Operation::Read { offset: 0, .. });
            reads += usize::from(header);
            Effect::Normal
        },
    );
    let result = validate(
        &mut controller,
        &mut journal,
        &driver,
        turn.unwrap().proposal.unwrap(),
        NOW + 3,
    );
    accept(&mut controller, &mut journal, &mut driver, result);
    assert_eq!(held(&journal), (0, 4, Offset::new(4)));
    assert_eq!(reads, 1);
}

#[test]
fn reads_of_one_segment_load_its_header_once() {
    let (mut controller, mut journal, mut driver) = roomy();
    // Three due records with more than 32 KiB of later ones between them.
    for sequence in 0..41 {
        let due = [NOW + if sequence % 20 == 0 { 0 } else { 1_000 }];
        scheduled(&mut controller, &mut journal, &mut driver, sequence, &due);
    }
    journal.delayed.held_mut().unwrap().keep_no_bodies();
    let (mut headers, mut reads) = (0, 0);
    let ticket = driver.begin_validation().unwrap();
    let turn = drive_except(
        &mut controller,
        journal.release_turn(ticket, NOW),
        None,
        |operation| {
            if let Operation::Read { offset, .. } = operation.unprotected() {
                headers += usize::from(*offset == 0);
                reads += 1;
            }
            Effect::Normal
        },
    );
    let proposal = turn.unwrap().proposal.unwrap();
    let result = validate(&mut controller, &mut journal, &driver, proposal, NOW);
    accept(&mut controller, &mut journal, &mut driver, result);
    assert_eq!(held(&journal), (38, 41, Offset::new(3)));
    assert_eq!((headers, reads), (1, 4));
}

#[test]
fn sources_that_lie_apart_are_read_at_the_same_time() {
    use crate::replica_journal::owned::release::ReleaseStep;

    let (mut controller, mut journal, mut driver) = delayed(64);
    // One due record in each of four segments needs four reads.
    for sequence in 0..4 {
        let due = [NOW + sequence];
        scheduled(&mut controller, &mut journal, &mut driver, sequence, &due);
        roll(&mut controller, &mut journal);
    }
    journal.delayed.held_mut().unwrap().keep_no_bodies();
    let ticket = driver.begin_validation().unwrap();
    let now = NOW + 3;
    let step = drive(&mut controller, journal.prepare_release(ticket, Some(now)));
    let ReleaseStep::Read(read) = step.unwrap() else {
        panic!("due records need a read");
    };
    let mut run = Box::pin(read.execute());
    assert!(poll(run.as_mut()).is_pending());
    assert_eq!(controller.jobs().len(), 4);

    let completed = drive(&mut controller, run);
    let turn = journal.complete_release(completed).unwrap();
    let proposal = turn.proposal.unwrap();
    let result = validate(&mut controller, &mut journal, &driver, proposal, now);
    accept(&mut controller, &mut journal, &mut driver, result);
    assert_eq!(held(&journal), (0, 4, Offset::new(4)));
    let ids = readable(&mut controller, &mut journal, &driver);
    assert_eq!(ids, [1, 2, 3, 4]);
}

#[test]
fn one_release_takes_records_from_many_sources() {
    let (mut controller, mut journal, mut driver) = roomy();
    for sequence in 0..100 {
        let due = [NOW + sequence];
        scheduled(&mut controller, &mut journal, &mut driver, sequence, &due);
    }
    let now = NOW + 99;
    let proposal = release(&mut controller, &mut journal, &driver, now).unwrap();
    let result = validate(&mut controller, &mut journal, &driver, proposal, now);
    let ids = released(&result).3;
    assert!((ids.iter().map(|id| id.as_bytes()[0])).eq(1..=100));
    accept(&mut controller, &mut journal, &mut driver, result);
    assert_eq!(held(&journal), (0, 100, Offset::new(100)));
}

#[test]
fn a_release_bounds_its_sources_and_the_bytes_read_of_them() {
    let (mut controller, mut journal, mut driver) = delayed(16);
    // Two due records each, so every source comes up twice.
    for first in [0, 2, 4, 6] {
        let due = [NOW + first, NOW + first];
        scheduled(&mut controller, &mut journal, &mut driver, first, &due);
    }
    let taken = |journal: &OwnedJournal, sources, source_bytes| {
        let bounds = ReleaseBounds {
            records: 16,
            bytes: 1 << 20,
            sources,
            source_bytes,
        };
        let due = (journal.delayed)
            .due(journal.images().unwrap(), NOW + 6, bounds)
            .unwrap();
        due.unwrap().entries.len()
    };
    // Kept bodies need no read.
    assert_eq!(taken(&journal, 4, 0), 8);
    assert_eq!(taken(&journal, 3, 0), 6);

    let rows = journal.delayed.held_mut().unwrap();
    rows.keep_no_bodies();
    let sizes = rows
        .prefix()
        .map(|(_, pending)| rows.location(pending.operation).unwrap())
        .map(|written| written.location.entry_bytes)
        .collect::<Vec<_>>();
    let two = sizes[0] + sizes[2];
    assert_eq!(taken(&journal, 4, two), 4);
    assert_eq!(taken(&journal, 1, two), 2);
    assert_eq!(taken(&journal, 4, two - 1), 2);
    // The first source is read whatever its size.
    assert_eq!(taken(&journal, 4, 0), 2);
}
