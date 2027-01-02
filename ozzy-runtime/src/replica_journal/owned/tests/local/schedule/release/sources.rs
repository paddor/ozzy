//! Sources that releases read where they were written.

use super::*;
use ozzy_journal_segment::WrittenOperation;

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
    assert!(!joined.join(moved(|it| it.location.entry_offset += 64 * 1024)));
    assert!(!joined.join(moved(|it| it.location.entry_bytes += 256 * 1024)));
    assert!(!joined.join(moved(|it| it.location.segment_id += 1)));
    assert!(!joined.join(moved(|it| it.file_generation += 1)));
    assert!(!joined.join(moved(|it| it.generation = JournalGeneration(9))));
    assert!(joined.join(written[2]));
    assert!(joined.join(written[3]));
    let operations = drive(&mut controller, joined.read()).unwrap();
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
