use super::*;

fn buffered() -> (Controller, Journal) {
    let (mut controller, io) = setup(Image::default());
    let mut bounds = limits();
    bounds.io.write_mode = SegmentWriteMode::Buffered;
    let journal = drive(
        &mut controller,
        Journal::format(
            "/group".into(),
            io,
            spec(CommitMode::External),
            JournalGeneration(1),
            bounds,
        ),
    )
    .unwrap();
    (controller, journal)
}

pub(super) async fn roll_real(journal: Journal) -> Journal {
    let (pending, work) = journal
        .begin_owned_roll(32768, 4, LogPosition::GENESIS)
        .unwrap();
    pending.complete(work.publish().await).unwrap().unwrap()
}

#[test]
fn async_detached_roll_keeps_written_predecessor_readable_until_exact_installation() {
    let (mut controller, mut journal) = buffered();
    let io = journal.access.io.clone();
    let op = operation(&journal);
    drive(&mut controller, journal.append(&[op], BodyEncoding::Raw)).unwrap();
    let written = journal.written_position().unwrap();
    let selected = journal.current();
    let mut history = journal.freeze_written_history(32768).unwrap();
    let (mut pending, work) = journal
        .begin_owned_roll(32768, 4, LogPosition::GENESIS)
        .unwrap();
    let following = CanonicalOperation {
        body: &[2; 16],
        ..operation(pending.journal())
    };
    let group = pending
        .begin_group_encoding()
        .unwrap()
        .encode(
            &mut crate::JournalGroupEncoder::default(),
            &[following],
            BodyEncoding::Raw,
        )
        .unwrap();
    let completed = drive(&mut controller, work.publish());
    assert!(completed.succeeded());
    assert_eq!(pending.journal().current(), selected);
    assert_eq!(pending.journal().writer.header().segment_id(), 1);
    assert_eq!(
        pending.journal().accepted_position().unwrap(),
        LogPosition::GENESIS
    );
    assert_eq!(
        drive(&mut controller, history.position(1)).unwrap(),
        Some(written)
    );
    let journal = pending.complete(completed).unwrap().unwrap();
    assert_eq!(journal.writer.header().segment_id(), 2);
    assert_eq!(journal.accepted_position().unwrap(), written);
    assert_eq!(journal.committed_position().unwrap(), LogPosition::GENESIS);
    let mut pipeline = Pipeline::begin(Box::new(journal), 1).unwrap();
    let prepared = pipeline.prepare(group, 0).unwrap();
    pipeline
        .complete(drive(&mut controller, prepared.write()))
        .unwrap();
    // Buffered mode is preserved on the new descriptor.
    assert_eq!(pipeline.journal().written_position().unwrap().op_number, 2);
    assert_eq!(pipeline.journal().accepted_position().unwrap(), written);
    drive(&mut controller, pipeline.sync_installed()).unwrap();
    drop(history);
    drop(pipeline.finish().unwrap());
    let journal = drive(&mut controller, open(io, 2)).unwrap();
    assert_eq!(journal.accepted_position().unwrap().op_number, 2);
    assert_eq!(journal.manifest.segments.len(), 2);
}

#[test]
fn async_roll_preserves_data_sync_and_an_occupied_successor_cannot_publish() {
    for occupied in [false, true] {
        let (mut controller, mut journal) = empty_journal();
        drive(&mut controller, append_confirmed(&mut journal));
        let selected = journal.current();
        if occupied {
            drive(
                &mut controller,
                journal.access.done(Operation::CreateDirectory {
                    path: journal.root().join("segments/2.log"),
                }),
            )
            .unwrap();
        }
        let (pending, work) = journal
            .begin_owned_roll(32768, 1, LogPosition::GENESIS)
            .unwrap();
        let mut data_sync = false;
        let completed = drive_with(&mut controller, work.publish(), |op| {
            if let Operation::Open {
                path,
                data_sync: flag,
                ..
            } = op
                && path.ends_with("segments/2.log")
            {
                data_sync |= *flag;
            }
            Effect::Normal
        });
        assert_eq!(pending.journal().current(), selected);
        if occupied {
            assert!(!completed.succeeded());
            assert!(pending.complete(completed).is_err());
        } else {
            assert!(completed.succeeded());
            let journal = pending.complete(completed).unwrap().unwrap();
            assert_eq!(journal.writer.header().segment_id(), 2);
            assert!(data_sync, "successor descriptor must preserve DataSync");
            assert!(journal.writer.state().data_sync());
        }
    }
}

#[test]
fn async_detached_roll_rejects_foreign_results() {
    let (mut controller, mut journal) = empty_journal();
    drive(&mut controller, append_confirmed(&mut journal));
    let io = journal.access.io.clone();
    let mut other = drive(
        &mut controller,
        Journal::format(
            "/other".into(),
            io,
            spec(CommitMode::External),
            JournalGeneration(1),
            limits(),
        ),
    )
    .unwrap();
    drive(&mut controller, append_confirmed(&mut other));
    let (left, left_work) = journal
        .begin_owned_roll(32768, 4, LogPosition::GENESIS)
        .unwrap();
    let (right, right_work) = other
        .begin_owned_roll(32768, 4, LogPosition::GENESIS)
        .unwrap();
    let left_done = drive(&mut controller, left_work.publish());
    let right_done = drive(&mut controller, right_work.publish());
    assert!(left.complete(right_done).is_err());
    assert!(right.complete(left_done).is_err());
}

#[test]
fn async_detached_roll_failure_preserves_old_readable_image_and_requires_reopen() {
    let (mut controller, mut journal) = empty_journal();
    drive(&mut controller, append_confirmed(&mut journal));
    let io = journal.access.io.clone();
    let current = journal.current();
    let (pending, work) = journal
        .begin_owned_roll(32768, 4, LogPosition::GENESIS)
        .unwrap();
    let mut failed = false;
    let completed = drive_with(&mut controller, work.publish(), |op| {
        if let Operation::Rename { destination, .. } = op
            && destination == Path::new("/group/CURRENT")
        {
            failed = true;
            Effect::FailAfter(io::ErrorKind::Other)
        } else {
            Effect::Normal
        }
    });
    assert!(failed);
    assert!(!completed.succeeded());
    assert_eq!(pending.journal().current(), current);
    assert_eq!(pending.journal().writer.header().segment_id(), 1);
    assert!(pending.complete(completed).is_err());
    let journal = drive(&mut controller, open(io, 2)).unwrap();
    assert_eq!(journal.writer.header().segment_id(), 2);
}

#[test]
fn async_roll_crash_cuts_preserve_confirmed_predecessor() {
    let image = baseline();
    for immediate in [false, true] {
        let mut finished = false;
        for cut in 0..600 {
            let (mut controller, io) = setup(image.clone());
            let journal = drive(&mut controller, open(io, 2)).unwrap();
            let done = super::recovery::run_cut(
                &mut controller,
                async {
                    let (pending, work) =
                        journal.begin_owned_roll(32768, 4, LogPosition::GENESIS)?;
                    pending.complete(work.publish().await)
                },
                cut,
                immediate,
            );
            let (mut controller, io) = setup(controller.crash(true).unwrap().0);
            let journal = drive(&mut controller, open(io, 3)).unwrap();
            assert_eq!(journal.accepted_position().unwrap().op_number, 1);
            assert_eq!(journal.committed_position().unwrap(), LogPosition::GENESIS);
            assert!(matches!(journal.writer.header().segment_id(), 1 | 2));
            if done {
                assert_eq!(journal.writer.header().segment_id(), 2);
                finished = true;
                break;
            }
        }
        assert!(finished);
    }
}

/// A roll commits the applied prefix, inside the sealed segment or at its
/// end, so a restart keeps it. An older applied prefix keeps the published
/// commit. A forked or undurable one fails before any work.
#[test]
fn async_roll_publishes_the_applied_commit() {
    let (mut controller, mut journal) = empty_journal();
    drive(&mut controller, append_confirmed(&mut journal));
    let first = journal.accepted_position().unwrap();
    drive(&mut controller, append_confirmed(&mut journal));
    let second = journal.accepted_position().unwrap();
    let forked = LogPosition {
        digest: first.digest,
        ..second
    };
    assert!(matches!(
        journal.rolled_commit(forked),
        Err(DirectoryError::PositionMismatch(2))
    ));
    let ahead = LogPosition {
        op_number: 3,
        ..second
    };
    assert!(matches!(
        journal.rolled_commit(ahead),
        Err(DirectoryError::PositionNotDurable(3))
    ));
    let (pending, work) = journal.begin_owned_roll(32768, 4, first).unwrap();
    let mut journal = pending
        .complete(drive(&mut controller, work.publish()))
        .unwrap()
        .unwrap();
    assert_eq!(journal.committed_position().unwrap(), first);
    assert_eq!(journal.manifest.accepted, first);
    assert_eq!(journal.rolled_commit(LogPosition::GENESIS).unwrap(), first);
    assert!(matches!(
        journal.rolled_commit(LogPosition {
            digest: second.digest,
            ..first
        }),
        Err(DirectoryError::HardStateRegression)
    ));
    drive(&mut controller, append_confirmed(&mut journal));
    let third = journal.accepted_position().unwrap();
    let (pending, work) = journal.begin_owned_roll(32768, 4, third).unwrap();
    let journal = pending
        .complete(drive(&mut controller, work.publish()))
        .unwrap()
        .unwrap();
    assert_eq!(journal.committed_position().unwrap(), third);
    drop(journal);
    let (mut controller, io) = setup(controller.crash(true).unwrap().0);
    let journal = drive(&mut controller, open(io, 2)).unwrap();
    assert_eq!(journal.committed_position().unwrap(), third);
    assert_eq!(journal.accepted_position().unwrap(), third);
}
