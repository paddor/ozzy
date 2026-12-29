//! The check of sealed segments reads all of them from the device, in steps, and
//! finds what is not as it was written.

use super::*;
use crate::SegmentCheck;

/// Append and sync one group with one operation.
async fn group(journal: &mut Journal) {
    let position = journal.append(&[operation(journal)]).await.unwrap();
    journal.sync_through(position).await.unwrap();
}

/// A journal with two sealed segments of two groups each, and an active one.
fn sealed_twice() -> (Controller, Journal) {
    let (mut controller, mut journal) = empty_journal();
    for _ in 0..2 {
        drive(&mut controller, group(&mut journal));
        drive(&mut controller, group(&mut journal));
        drive(&mut controller, journal.roll_active(32768, 4)).unwrap();
    }
    drive(&mut controller, group(&mut journal));
    (controller, journal)
}

/// Check one segment to its end, one group per step. Returns its bytes.
fn finish(controller: &mut Controller, check: &mut SegmentCheck) -> Result<u64, DirectoryError> {
    let mut total = 0;
    loop {
        let step = drive(controller, check.step(1))?;
        total += step.bytes;
        if step.complete {
            return Ok(total);
        }
        assert_eq!(step.bytes, 4096, "a step ends with the group that fills it");
    }
}

/// Overwrite one body byte in the first group of `segment`.
fn damage(controller: &mut Controller, journal: &Journal, segment: u64) {
    let path = journal.root().join(format!("segments/{segment}.log"));
    let mode = ozzy_io::OpenMode::ReadWrite;
    let file = drive(controller, journal.access.open(path, mode, false, false)).unwrap();
    let body = (crate::SEGMENT_HEADER_BYTES + crate::ENTRY_HEADER_BYTES) as u64;
    drive(controller, journal.access.write_all(&file, body, &[99])).unwrap();
}

#[test]
fn a_check_reads_every_sealed_segment_in_steps_while_writes_go_on() {
    let (mut controller, mut journal) = sealed_twice();
    let mut after = None;
    let mut checked = Vec::new();
    while let Some(mut check) = SegmentCheck::next(&journal, after).unwrap() {
        drive(&mut controller, check.step(1)).unwrap();
        drive(&mut controller, group(&mut journal));
        assert_eq!(finish(&mut controller, &mut check).unwrap(), 4096);
        after = Some(check.segment().segment_id);
        checked.push(check.segment().segment_id);
    }
    assert_eq!(checked, [1, 2], "the active segment still changes");
}

#[test]
fn a_check_reads_the_device_beside_the_jobs_that_writes_wait_for() {
    let (mut controller, journal) = sealed_twice();
    let mut check = SegmentCheck::next(&journal, None).unwrap().unwrap();
    let mut read = 0;
    let step = drive_with(&mut controller, check.step(u64::MAX), |operation| {
        assert!(
            !matches!(operation, Operation::Read { .. }),
            "may be cached"
        );
        if let Operation::ReadStored { length, .. } = operation {
            read += *length;
        }
        Effect::Normal
    });
    assert!(step.unwrap().complete);
    assert_eq!(read, 3 * 4096, "the header and two groups");
}

#[test]
fn a_check_finds_a_changed_byte_and_the_next_segment_is_still_fine() {
    let (mut controller, journal) = sealed_twice();
    damage(&mut controller, &journal, 1);
    let mut check = SegmentCheck::next(&journal, None).unwrap().unwrap();
    let error = finish(&mut controller, &mut check).unwrap_err();
    assert!(error.is_damage(), "{error}");
    let ended = drive(&mut controller, check.step(1));
    assert!(ended.is_err(), "a failed check cannot go on");
    let mut check = SegmentCheck::next(&journal, Some(1)).unwrap().unwrap();
    assert_eq!(finish(&mut controller, &mut check).unwrap(), 8192);
}

#[test]
fn a_check_tells_lost_bytes_from_a_check_that_could_not_run() {
    let (mut controller, journal) = sealed_twice();
    let failures = [
        (io::Error::from_raw_os_error(5).kind(), false),
        (io::ErrorKind::NotFound, true),
        (io::ErrorKind::UnexpectedEof, true),
        (io::ErrorKind::OutOfMemory, false),
    ];
    for (kind, damage) in failures {
        let mut check = SegmentCheck::next(&journal, None).unwrap().unwrap();
        let step = drive_with(&mut controller, check.step(1), |operation| {
            if matches!(operation, Operation::ReadStored { .. }) {
                Effect::FailBefore(kind)
            } else {
                Effect::Normal
            }
        });
        assert_eq!(step.unwrap_err().is_damage(), damage, "{kind}");
    }
    // The simulation loses the number of an error, which is what tells a
    // sector that the device cannot read.
    assert!(DirectoryError::from(io::Error::from_raw_os_error(5)).is_damage());
    assert!(!DirectoryError::from(io::Error::from_raw_os_error(24)).is_damage());
}
