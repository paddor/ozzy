use super::replay::persist;
use super::writeback::{Replica, confirm, replica};
use super::*;

/// A file that no journal names.
pub(super) fn orphan(controller: &mut Controller, io: &Local, path: PathBuf) {
    store(
        controller,
        io,
        path,
        ozzy_io::OpenMode::CreateNew,
        (0, vec![0; 16]),
    );
}

/// Write `bytes` at `offset` into the file at `path`, behind a journal's back.
pub(super) fn overwrite(
    controller: &mut Controller,
    io: &Local,
    path: PathBuf,
    offset: u64,
    bytes: Vec<u8>,
) {
    let mode = ozzy_io::OpenMode::ReadWrite;
    store(controller, io, path, mode, (offset, bytes));
}

fn store(
    controller: &mut Controller,
    io: &Local,
    path: PathBuf,
    mode: ozzy_io::OpenMode,
    (offset, bytes): (u64, Vec<u8>),
) {
    drive(controller, async {
        let opened = io
            .execute(
                ozzy_io::Class::Progress,
                Operation::Open {
                    path,
                    mode,
                    direct: false,
                    data_sync: false,
                },
            )
            .await
            .unwrap();
        let ozzy_io::Outcome::Opened(handle) = &*opened else {
            panic!("file")
        };
        io.execute(
            ozzy_io::Class::Data,
            Operation::Write {
                handle: handle.clone(),
                offset,
                data: ozzy_io::WriteBuffer::from_vec(bytes),
            },
        )
        .await
        .unwrap();
        io.execute(
            ozzy_io::Class::Progress,
            Operation::Close {
                handle: handle.clone(),
            },
        )
        .await
        .unwrap();
    });
}

#[test]
fn owned_cleanup_obeys_removal_bound_and_canceled_mutation_requires_reopen() {
    let (mut controller, io) = setup();
    let mut replica = replica(&mut controller, io.clone(), 0, 8192);
    persist(&mut controller, &mut replica);
    for file in ["0.log", "999.log", "unknown"] {
        orphan(
            &mut controller,
            &io,
            replica.config.root.join("segments").join(file),
        );
    }
    let selected = controller
        .image()
        .bytes(&replica.config.root.join("segments/1.log"), false)
        .unwrap()
        .to_vec();
    let ticket = replica.driver.begin_validation().unwrap();
    // The older file becomes the spare; the newer one is unlinked.
    for reclaimed in [0, 16] {
        let result = drive(
            &mut controller,
            replica
                .journal
                .cleanup_storage(ticket, StorageCleanup::Segments, 1),
        )
        .unwrap();
        assert_eq!(result.ticket, ticket);
        assert_eq!(result.removed_objects, 1);
        assert_eq!(result.reclaimed_bytes, reclaimed);
    }
    assert!(
        controller
            .image()
            .exists(&replica.config.root.join("segments/spare.log"), false)
    );
    assert_eq!(
        controller
            .image()
            .bytes(&replica.config.root.join("segments/1.log"), false)
            .unwrap(),
        selected
    );
    assert!(
        controller
            .image()
            .exists(&replica.config.root.join("segments/unknown"), false)
    );
    for kind in [
        StorageCleanup::Indexes,
        StorageCleanup::Checkpoints,
        StorageCleanup::Metadata,
    ] {
        drive(
            &mut controller,
            replica.journal.cleanup_storage(ticket, kind, 1),
        )
        .unwrap();
    }
    let mut work = Box::pin(
        replica
            .journal
            .cleanup_storage(ticket, StorageCleanup::Metadata, 1),
    );
    assert!(poll(work.as_mut()).is_pending());
    drop(work);
    assert!(replica.journal.is_faulted());
    for (id, _) in controller.jobs() {
        controller.execute(id, Effect::Normal).unwrap();
        controller.deliver(id).unwrap();
    }
    drop(replica.journal);
    let (journal, _) = drive(
        &mut controller,
        OwnedJournal::open(replica.config, io, JournalGeneration(20)),
    )
    .unwrap();
    drive(&mut controller, journal.shutdown()).unwrap();
}

/// A lazy store below its fill mark wants no spare, so cleanup keeps no
/// retired segment as one: an idle log holds one segment after a view change.
#[test]
fn a_lazy_store_below_its_mark_keeps_no_retired_segment_as_the_spare() {
    let (mut controller, io) = setup();
    let mut replica = replica(&mut controller, io.clone(), 0, 16);
    replica.journal.space.spare = crate::replica_journal::owned::spare::Spare::default();
    let segments = replica.config.root.join("segments");
    orphan(&mut controller, &io, segments.join("0.log"));
    let ticket = replica.driver.begin_validation().unwrap();
    let result = drive(
        &mut controller,
        replica
            .journal
            .cleanup_storage(ticket, StorageCleanup::Segments, 4),
    )
    .unwrap();
    assert_eq!(result.removed_objects, 1);
    assert_eq!(result.reclaimed_bytes, 16);
    assert!(!controller.image().exists(&segments.join("0.log"), false));
    // The fixture preallocated a spare; no written file replaced it.
    let spare = segments.join("spare.log");
    assert_eq!(controller.image().bytes(&spare, false).unwrap(), b"");
    drive(&mut controller, replica.journal.shutdown()).unwrap();
}

/// Identities of the active segment stay in memory: only a sealed index can
/// answer for them. A refresh leaves building it to a job, unless that failed.
#[test]
fn owned_identity_refresh_frees_sealed_identities_without_forgetting_old_controls() {
    use ozzy_journal::operation::{CanonicalOperation, OperationKind};
    let (mut controller, io) = setup();
    let mut config = config("/primary", 7);
    config.recovery.retained_identities = 1;
    let (journal, startup) = drive(
        &mut controller,
        OwnedJournal::format_new(config.clone(), io.clone(), JournalGeneration(1), 32768),
    )
    .unwrap();
    let driver = startup
        .into_driver(Duration::ZERO, timing(), pipeline())
        .unwrap();
    let mut primary = Replica {
        journal,
        driver,
        config,
    };
    let mut backup = replica(&mut controller, io, 2, 8192);
    for number in 1..=4 {
        persist(&mut controller, &mut primary);
        persist(&mut controller, &mut backup);
        let pending = primary.driver.begin_validation().unwrap();
        assert!(drive(&mut controller, primary.journal.refresh_identities(pending)).is_err());
        assert!(!primary.journal.is_faulted());
        confirm(&mut primary, &backup);
        let refresh = |controller: &mut Controller, primary: &mut Replica| {
            let ticket = primary.driver.begin_validation().unwrap();
            let refreshed = drive(controller, primary.journal.refresh_identities(ticket));
            assert_eq!(refreshed.unwrap(), ticket);
        };
        refresh(&mut controller, &mut primary);
        assert_eq!(primary.journal.held_identities().unwrap().count, 1);
        assert_eq!(
            primary.journal.held_identities().unwrap().room(),
            usize::MAX
        );
        assert!(!primary.journal.identity_refresh_due());

        let roll = primary.journal.begin_roll(8).unwrap();
        let done = drive(&mut controller, roll.publish());
        primary.journal.complete_roll(done).unwrap();
        assert_eq!(primary.journal.held_identities().unwrap().room(), 0);
        assert!(!primary.journal.identity_refresh_due(), "no index yet");
        let fails = number % 2 == 0;
        let mut jobs = 0;
        while let Some(work) = primary.journal.take_index_work() {
            let done = drive_except(&mut controller, Box::pin(work.run()), None, |_| {
                if fails {
                    Effect::FailBefore(std::io::ErrorKind::Other)
                } else {
                    Effect::Normal
                }
            });
            primary.journal.complete_index_work(done);
            jobs += 1;
        }
        assert_ne!(jobs, 0);
        assert!(primary.journal.identity_refresh_due());
        refresh(&mut controller, &mut primary);
        assert_eq!(primary.journal.held_identities().unwrap().count, 0);
        assert_eq!(
            primary.journal.held_identities().unwrap().room(),
            usize::MAX
        );
        assert!(!primary.journal.identity_refresh_due());
        assert_eq!(
            primary.journal.images().unwrap().committed().revision(),
            number
        );
    }
    let ticket = primary.driver.begin_validation().unwrap();
    let mut buffer = primary.journal.lease_append_buffer().unwrap();
    buffer
        .push(CanonicalOperation {
            group_id: ticket.scope().group_id,
            configuration_epoch: 1,
            original_view: 0,
            op_number: 5,
            previous_digest: ticket.accepted().digest,
            kind: OperationKind::Barrier,
            body: &[1; 16],
        })
        .unwrap();
    assert!(
        drive(
            &mut controller,
            primary.journal.validate_append(ticket, buffer)
        )
        .is_err()
    );
    assert!(!primary.journal.is_faulted());
    drive(&mut controller, primary.journal.shutdown()).unwrap();
    drive(&mut controller, backup.journal.shutdown()).unwrap();
}
