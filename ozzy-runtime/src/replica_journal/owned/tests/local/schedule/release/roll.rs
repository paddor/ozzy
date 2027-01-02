//! A copy whose active segment holds the bound of held rows rolls it at a
//! retention turn when no write rolled it.

use super::*;

fn retention_turn(
    controller: &mut Controller,
    journal: &mut OwnedJournal,
    driver: &Driver,
    seed: u8,
) -> crate::replica_journal::RetentionTurn {
    drive(
        controller,
        journal.retention_turn(
            driver.begin_validation().unwrap(),
            NOW.into(),
            ozzy_proto::OperationId::from_bytes([seed; 16]),
            true,
        ),
    )
    .unwrap()
}

#[test]
fn a_retention_turn_rolls_held_rows_that_no_write_rolled() {
    let limits = DelayLimits {
        window: 4,
        active: 7,
        ..DelayLimits::new(64)
    };
    let (mut controller, mut journal, mut driver) = delayed_with(limits);
    let before = segments(&journal);
    // A write checks the bound before its group, and one group holds all
    // eight rows, so no write rolls. An installed suffix ends the same way.
    scheduled(
        &mut controller,
        &mut journal,
        &mut driver,
        0,
        &[NOW + 30_000; 8],
    );
    assert_eq!(segments(&journal), before);
    assert_eq!(journal.delayed.rows(), 8);

    let turn = retention_turn(&mut controller, &mut journal, &driver, 95);
    assert!(turn.more_work);
    assert!(turn.proposal.is_none());
    assert_eq!(segments(&journal), before + 1);

    // The active segment holds none of them now, so the next turn rolls
    // nothing.
    retention_turn(&mut controller, &mut journal, &driver, 96);
    assert_eq!(segments(&journal), before + 1);
}

/// A sealed segment that holds only scheduled records, under a policy.
fn unsummarized() -> (Controller, OwnedJournal, Driver) {
    let (mut controller, mut journal, mut driver) = delayed(16);
    scheduled(
        &mut controller,
        &mut journal,
        &mut driver,
        0,
        &[NOW + 30_000],
    );
    roll(&mut controller, &mut journal);
    limit_bytes(&mut controller, &mut journal, &mut driver, 65536);
    (controller, journal, driver)
}

#[test]
fn a_segment_of_scheduled_records_is_summarized_beside_writes() {
    let (mut controller, mut journal, mut driver) = unsummarized();
    let turn = retention_turn(&mut controller, &mut journal, &driver, 95);
    assert!(turn.more_work);
    assert!(journal.retention.busy());
    assert!(journal.retention.sealed.is_empty());

    // The job has the segment open while the partition takes records.
    let work = journal.retention.take_summary_work().unwrap();
    let mut run = Box::pin(work.run());
    assert!(poll(run.as_mut()).is_pending());
    let due = [NOW + 30_000];
    let result = produce(
        &mut controller,
        &mut journal,
        &driver,
        request(30, 0, 1),
        Some(&due),
        NOW,
    );
    accept(&mut controller, &mut journal, &mut driver, result);

    let done = drive(&mut controller, run);
    journal.retention.complete_summary(done);
    assert!(!journal.retention.busy());
    assert_eq!(journal.retention.sealed[&1].newest_append_millis, Some(NOW));
    // Later turns plan with it, and read nothing.
    retention_turn(&mut controller, &mut journal, &driver, 96);
    assert!(journal.retention.take_summary_work().is_none());
}

#[test]
fn a_summary_of_an_abandoned_job_is_dropped_and_a_failed_read_fails_the_next_turn() {
    let (mut controller, mut journal, driver) = unsummarized();
    retention_turn(&mut controller, &mut journal, &driver, 95);
    let work = journal.retention.take_summary_work().unwrap();
    let done = drive(&mut controller, Box::pin(work.run()));
    journal.retention.abandon();
    journal.retention.complete_summary(done);
    assert!(journal.retention.sealed.is_empty());

    retention_turn(&mut controller, &mut journal, &driver, 96);
    let work = journal.retention.take_summary_work().unwrap();
    let mut failed = false;
    let done = drive_except(&mut controller, Box::pin(work.run()), None, |operation| {
        if matches!(operation.unprotected(), Operation::Read { .. }) && !failed {
            failed = true;
            return Effect::FailBefore(std::io::ErrorKind::Other);
        }
        Effect::Normal
    });
    assert!(failed);
    journal.retention.complete_summary(done);
    assert!(!journal.retention.busy());
    let ticket = driver.begin_validation().unwrap();
    let seed = OperationId::from_bytes([97; 16]);
    let turn = drive(
        &mut controller,
        journal.retention_turn(ticket, NOW.into(), seed, true),
    );
    assert!(matches!(turn, Err(JournalError::Directory(_))), "{turn:?}");
}
