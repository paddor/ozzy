//! The storage check runs beside writes and rolls. Damage it finds is kept as a
//! fact about this copy, which goes on.

use super::replay::persist;
use super::writeback::{Replica, admit, prepare, replica, settle};
use super::*;
use crate::replica_journal::StorageCheck;
use crate::replica_journal::owned::check::{PreparedCheck, ReadCheck};
use ozzy_io::simulation::JobId;

/// A replica with one sealed segment and an active one.
fn sealed(controller: &mut Controller, io: Local) -> Replica {
    let mut replica = replica(controller, io, 0, 8192);
    persist(controller, &mut replica);
    roll(controller, &mut replica, None);
    replica
}

fn roll(controller: &mut Controller, replica: &mut Replica, held: Option<JobId>) {
    let roll = replica.journal.begin_roll(8).unwrap();
    let done = drive_except(controller, roll.publish(), held, |_| Effect::Normal);
    replica.journal.complete_roll(done).unwrap();
}

/// Capture the next step.
pub(super) fn begin(
    replica: &mut Replica,
    new: bool,
) -> Result<Option<PreparedCheck>, JournalError> {
    let (check, journal) = replica.journal.storage_check()?;
    check.begin(journal, new)
}

pub(super) fn complete(
    replica: &mut Replica,
    read: ReadCheck,
) -> Result<StorageCheck, JournalError> {
    let (check, journal) = replica.journal.storage_check()?;
    check.complete(read, journal)
}

fn damaged_segments(replica: &mut Replica) -> usize {
    let (check, journal) = replica.journal.storage_check().unwrap();
    check.damaged_segments(journal)
}

/// Run one step of at most `bytes`.
fn step(
    controller: &mut Controller,
    replica: &mut Replica,
    new: bool,
    bytes: u64,
) -> Result<StorageCheck, JournalError> {
    let Some(work) = begin(replica, new)? else {
        return Ok(StorageCheck::End);
    };
    let read = drive(controller, work.read(bytes));
    complete(replica, read)
}

/// Change a byte of the first operation in segment 1.
fn damage(controller: &mut Controller, replica: &Replica, io: &Local) {
    let path = replica.config.root.join("segments/1.log");
    let headers =
        ozzy_journal_segment::SEGMENT_HEADER_BYTES + ozzy_journal_segment::ENTRY_HEADER_BYTES;
    maintenance::overwrite(controller, io, path, headers as u64, vec![99]);
}

#[test]
fn a_check_goes_on_while_appends_and_a_roll_finish() {
    let (mut controller, io) = setup();
    let mut replica = sealed(&mut controller, io);
    let work = begin(&mut replica, true).unwrap().unwrap();
    let mut reading = Box::pin(work.read(u64::MAX));
    assert!(poll(reading.as_mut()).is_pending());
    let held = controller.jobs()[0].0;
    let (_, _, receipt) = admit(&mut controller, &mut replica, 1);
    let write = prepare(&mut replica);
    let done = drive_except(&mut controller, write.write(), Some(held), |_| {
        Effect::Normal
    });
    replica.journal.complete_write(done).unwrap();
    settle(&mut replica, receipt);
    roll(&mut controller, &mut replica, Some(held));
    assert!(
        matches!(begin(&mut replica, true), Err(JournalError::WouldBlock)),
        "one step at a time"
    );
    controller.execute(held, Effect::Normal).unwrap();
    controller.deliver(held).unwrap();
    let read = drive(&mut controller, reading);
    let first = complete(&mut replica, read).unwrap();
    let intact = |step, segment| matches!(step, StorageCheck::Segment { id, damage: None, .. } if id == segment);
    assert!(intact(first, 1));
    let end = step(&mut controller, &mut replica, false, u64::MAX).unwrap();
    assert!(matches!(end, StorageCheck::End), "nothing else was sealed");
    for (new, segment) in [(true, 1), (false, 2)] {
        let next = step(&mut controller, &mut replica, new, u64::MAX).unwrap();
        assert!(intact(next, segment), "the next turn has both");
    }
    let end = step(&mut controller, &mut replica, false, u64::MAX).unwrap();
    assert!(matches!(end, StorageCheck::End));
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

#[test]
fn damage_is_reported_and_the_copy_goes_on() {
    let (mut controller, io) = setup();
    let mut replica = sealed(&mut controller, io.clone());
    damage(&mut controller, &replica, &io);
    let found = step(&mut controller, &mut replica, true, u64::MAX).unwrap();
    assert!(matches!(
        found,
        StorageCheck::Segment {
            id: 1,
            damage: Some(_),
            ..
        }
    ));
    assert!(!replica.journal.is_faulted());
    assert_eq!(damaged_segments(&mut replica), 1);
    let (_, _, receipt) = admit(&mut controller, &mut replica, 1);
    let write = prepare(&mut replica);
    let done = drive(&mut controller, write.write());
    replica.journal.complete_write(done).unwrap();
    settle(&mut replica, receipt);
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

#[test]
fn a_step_that_was_canceled_or_could_not_read_is_done_again() {
    let (mut controller, io) = setup();
    let mut replica = sealed(&mut controller, io);
    drop(begin(&mut replica, true).unwrap());
    let work = begin(&mut replica, true).unwrap().unwrap();
    let read = drive_except(&mut controller, work.read(u64::MAX), None, |operation| {
        if matches!(operation, Operation::ReadStored { .. }) {
            Effect::FailBefore(std::io::ErrorKind::OutOfMemory)
        } else {
            Effect::Normal
        }
    });
    assert!(complete(&mut replica, read).is_err());
    assert!(!replica.journal.is_faulted());
    assert_eq!(damaged_segments(&mut replica), 0);
    let mut parts = 0;
    while let StorageCheck::Part { bytes } =
        step(&mut controller, &mut replica, parts == 0, 1).unwrap()
    {
        assert_ne!(bytes, 0);
        parts += 1;
    }
    assert_ne!(parts, 0, "a step ends with the group that fills it");
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}
