use super::*;

/// The store of a voter after its log was put aside: 1 holds its history, 2
/// is a leftover of it, and 3 is the empty log of the first attempt.
fn attempted() -> Image {
    let (mut controller, io) = setup(damaged());
    let directory = drive(&mut controller, repair_directory(io)).unwrap();
    let directory = drive(&mut controller, directory.quarantine_for_recovery(CONFIG)).unwrap();
    let recover = directory.recover_nonvoting(CONFIG, JournalGeneration(4), 3);
    drop(drive(&mut controller, recover).unwrap().unwrap());
    controller.crash(true).unwrap().0
}

/// What a crash in the middle of a transfer leaves after the first attempt:
/// more segments than the next attempt steps past, a manifest, a `CURRENT`
/// beside the selected one, and a received checkpoint.
fn interrupted() -> Image {
    let (mut controller, io) = setup(attempted());
    let access = raw_access(&io);
    for id in 4..24 {
        let path = format!("/group/segments/{id}.log");
        write_file(&mut controller, &access, &path, &[7; 64]);
    }
    for path in [
        "/group/MANIFEST.40",
        "/group/.CURRENT.40.tmp",
        "/group/staging/.checkpoint-53535353535353535353535353535353-3-0.tmp",
    ] {
        write_file(&mut controller, &access, path, &[7; 64]);
    }
    controller.crash(true).unwrap().0
}

/// Another attempt as a restarted copy begins it.
async fn attempt(io: Local, generation: u128) -> Result<Journal, DirectoryError> {
    recovering_directory(io)
        .await?
        .recover_nonvoting(CONFIG, JournalGeneration(generation), 3)
        .await?
        .map_err(|full| full.error.into())
}

fn segments(image: &Image) -> Vec<u64> {
    let exists = |id: &u64| image.exists(Path::new(&format!("/group/segments/{id}.log")), false);
    (0..64).filter(exists).collect()
}

fn manifests(image: &Image) -> usize {
    let exists = |id: &u64| image.exists(Path::new(&format!("/group/MANIFEST.{id}")), false);
    (0..64).filter(exists).count()
}

fn history(image: &Image) -> [Vec<u8>; 2] {
    [1, 2].map(|id| {
        let path = format!("/group/segments/{id}.log");
        image.bytes(Path::new(&path), false).unwrap().to_vec()
    })
}

#[test]
fn attempts_without_a_transfer_take_no_more_space() {
    let (mut controller, io) = setup(attempted());
    let space = controller.image().used_space();
    let files = manifests(controller.image());
    // The device is full: a second log would not fit.
    controller.limit_space(Some(space));
    for generation in 5..10 {
        if generation == 7 {
            // Some devices give a new file its whole length.
            let access = raw_access(&io);
            let path = PathBuf::from("/group/segments/3.log");
            let file = access.open(path, ozzy_io::OpenMode::ReadWrite, false, false);
            let file = drive(&mut controller, file).unwrap();
            set_length(&mut controller, &access, &file, 32768);
        }
        let journal = drive(&mut controller, attempt(io.clone(), generation)).unwrap();
        assert_eq!(journal.accepted_position().unwrap(), LogPosition::GENESIS);
        let written = journal.writer.written_position();
        assert_eq!(written.generation(), JournalGeneration(generation));
        drop(journal);
        assert_eq!(segments(controller.image()), [1, 2, 3]);
        assert_eq!(manifests(controller.image()), files);
        assert_eq!(controller.image().used_space(), space);
    }
}

#[test]
fn an_attempt_removes_what_an_interrupted_one_staged_and_nothing_older() {
    let image = interrupted();
    let old = history(&image);
    let marker = crate::directory::recovery::recovery_marker(CONFIG).unwrap();
    for immediate in [false, true] {
        for cut in 0..2048 {
            let (mut controller, io) = setup(image.clone());
            let done = run_cut(&mut controller, attempt(io, 5), cut, immediate);
            let (mut controller, io) = setup(controller.crash(true).unwrap().0);
            let journal = drive(&mut controller, attempt(io, 6)).unwrap();
            assert_eq!(journal.manifest.segments[0].segment_id, 3);
            drop(journal);
            let image = controller.image();
            assert_eq!(history(image), old);
            assert_eq!(segments(image), [1, 2, 3]);
            for path in [
                "/group/MANIFEST.40",
                "/group/.CURRENT.40.tmp",
                "/group/staging/.checkpoint-53535353535353535353535353535353-3-0.tmp",
            ] {
                assert!(!image.exists(Path::new(path), false), "{path}");
            }
            let configuration = image.bytes(Path::new("/group/CONFIGURATION"), false);
            assert_eq!(configuration.unwrap(), marker);
            if done {
                break;
            }
            assert!(cut < 2047, "the attempt did not finish within the bound");
        }
    }
}

/// A voter whose manifest does not know yet what its first segment holds.
fn quarantined_voter(groups: usize, confirmed: bool) -> (Controller, Local) {
    let (mut controller, mut journal) = empty_journal();
    for _ in 0..groups {
        let next = operation(&journal);
        let written = drive(&mut controller, journal.append(&[next], BodyEncoding::Raw)).unwrap();
        drive(&mut controller, journal.sync_through(written)).unwrap();
    }
    if confirmed {
        drive(&mut controller, journal.publish_durable_progress()).unwrap();
    }
    assert_eq!(journal.manifest.accepted, LogPosition::GENESIS);
    drop(journal);
    let (mut controller, io) = setup(controller.crash(true).unwrap().0);
    let directory = drive(&mut controller, repair_directory(io.clone())).unwrap();
    drop(drive(&mut controller, directory.quarantine_for_recovery(CONFIG)).unwrap());
    (controller, io)
}

#[test]
fn a_log_that_ever_held_something_is_not_used_again() {
    let path = "/group/segments/1.log";
    let header = crate::SEGMENT_HEADER_BYTES;
    let group = header..header + crate::WRITE_GROUP_ALIGNMENT;
    for (groups, confirmed, lost) in [
        (1, false, None),
        // The first group is gone, and the second is still there.
        (2, false, Some(group.clone())),
        // Everything is gone, but the store says that there was something.
        (1, true, Some(group.clone())),
        (1, false, Some(0..header)),
    ] {
        let (mut controller, io) = quarantined_voter(groups, confirmed);
        let mut bytes = controller
            .image()
            .bytes(Path::new(path), false)
            .unwrap()
            .to_vec();
        if let Some(lost) = lost {
            bytes[lost].fill(0);
            write_file(&mut controller, &raw_access(&io), path, &bytes);
        }
        let journal = drive(&mut controller, attempt(io.clone(), 5)).unwrap();
        assert_eq!(journal.manifest.segments[0].segment_id, 2);
        drop(journal);
        drop(drive(&mut controller, attempt(io, 6)).unwrap());
        assert_eq!(segments(controller.image()), [1, 2]);
        let after = controller.image().bytes(Path::new(path), false).unwrap();
        assert_eq!(after, bytes);
    }
}

#[test]
fn an_attempt_without_room_for_its_log_leaves_no_file() {
    let (mut controller, io) = quarantined_voter(1, true);
    let space = controller.image().used_space();
    controller.limit_space(Some(space + 8192));
    for generation in 5..8 {
        let failed = drive(&mut controller, attempt(io.clone(), generation)).unwrap_err();
        assert!(
            matches!(&failed, DirectoryError::Io(error) if error.kind() == io::ErrorKind::StorageFull),
            "{failed}"
        );
        assert_eq!(segments(controller.image()), [1]);
    }
    controller.limit_space(None);
    drop(drive(&mut controller, attempt(io, 8)).unwrap());
    assert_eq!(segments(controller.image()), [1, 2]);
}

/// A whole recovery over the empty log of the last attempt.
async fn recovery(io: Local, generation: u128) -> Result<Journal, DirectoryError> {
    let journal = attempt(io, generation).await?;
    let ops = suffix::recovered_operations();
    Ok(Box::pin(suffix::recover_with(journal, &ops, generation + 100)).await)
}

/// The marker stays until the store has the whole history. Then the copy opens
/// with that, whatever a power loss interrupted before.
#[test]
fn a_power_loss_leaves_a_copy_without_a_vote_or_with_the_history() {
    let image = interrupted();
    let old = history(&image);
    let accepted = suffix::recovered_operations().len() as u64;
    let marker = crate::directory::recovery::recovery_marker(CONFIG).unwrap();
    for immediate in [false, true] {
        // Every cut would take too long, so the two rounds take different ones.
        for cut in (usize::from(immediate)..).step_by(9) {
            let (mut controller, io) = setup(image.clone());
            let done = run_cut(&mut controller, recovery(io, 5), cut, immediate);
            let (mut controller, io) = setup(controller.crash(true).unwrap().0);
            let path = Path::new("/group/CONFIGURATION");
            if controller.image().bytes(path, false).unwrap() == marker {
                let failed = drive(&mut controller, open(io.clone(), 6)).unwrap_err();
                assert!(matches!(failed, DirectoryError::ConfigurationMismatch));
                drop(drive(&mut controller, recovery(io.clone(), 6)).unwrap());
            }
            let journal = drive(&mut controller, open(io, 300)).unwrap();
            assert_eq!(journal.accepted_position().unwrap().op_number, accepted);
            drop(journal);
            assert_eq!(history(controller.image()), old);
            if done {
                break;
            }
        }
    }
}
