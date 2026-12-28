//! A recovery on a device without room, at every operation that takes space.
//! Each time the copy is as it was before the step and has no vote, and a
//! later attempt succeeds.

use super::super::repair;
use super::super::suffix::no_room::{Ending, contents};
use super::*;
use crate::{NoRoom, RecoveryShortage};
use std::collections::BTreeSet;

/// Quarantined, with nothing of an attempt yet.
fn quarantined(image: Image) -> Image {
    let (mut controller, io) = setup(image);
    let directory = drive(&mut controller, repair_directory(io)).unwrap();
    drop(drive(&mut controller, directory.quarantine_for_recovery(CONFIG)).unwrap());
    controller.crash(true).unwrap().0
}

fn nonvoting(controller: &Controller) {
    let configuration = Path::new("/group/CONFIGURATION");
    let marker = crate::directory::recovery::recovery_marker(CONFIG).unwrap();
    let held = controller.image().bytes(configuration, false);
    assert_eq!(held.unwrap(), marker);
}

/// Run `step` on what `open` opened, on a device that lacks room from its first, second, and so on
/// operation, until it finds all it needs. Returns the operations that found
/// none.
fn at_every_operation<S, T, L>(
    image: &Image,
    mut open: impl AsyncFnMut(Local) -> Result<S, DirectoryError>,
    mut step: impl AsyncFnMut(S) -> Result<T, NoRoom<L>>,
    mut after: impl FnMut(&mut Controller, Local, Result<T, NoRoom<L>>),
) -> BTreeSet<String> {
    let mut operations = BTreeSet::new();
    for error in [io::ErrorKind::StorageFull, io::ErrorKind::QuotaExceeded] {
        for room in 0.. {
            assert!(room < 200, "the step must finish");
            let (mut controller, io) = setup(image.clone());
            let mut device = Ending::after(room, error).until_configured();
            let store = drive(&mut controller, open(io.clone())).unwrap();
            let attempt = Box::pin(step(store));
            let done = drive_with(&mut controller, attempt, |operation| {
                device.effect(operation)
            });
            assert_eq!(done.is_err(), device.at.is_some());
            let finished = done.is_ok();
            after(&mut controller, io, done);
            if finished {
                break;
            }
            operations.extend(device.at);
        }
    }
    operations
}

#[test]
fn a_new_empty_log_without_room_leaves_the_store_as_it_was() {
    let image = quarantined(damaged());
    let (mut controller, io) = setup(image.clone());
    let before = contents(&mut controller, &io);
    let operations = at_every_operation(
        &image,
        recovering_directory,
        async |directory| {
            let recover = directory.recover_nonvoting(CONFIG, JournalGeneration(5), 3);
            recover.await.unwrap()
        },
        |controller, io, done| {
            nonvoting(controller);
            let Err(full) = done else {
                return;
            };
            assert_eq!(contents(controller, &io), before);
            let recover = full.left.recover_nonvoting(CONFIG, JournalGeneration(6), 3);
            let journal = drive(controller, recover).unwrap().unwrap();
            assert_eq!(journal.accepted_position().unwrap(), LogPosition::GENESIS);
        },
    );
    let all = ["allocate", "link", "open", "sync", "write"];
    assert!(operations.iter().eq(all), "{operations:?}");
}

#[test]
fn a_recovered_log_without_room_for_the_vote_stays_without_one() {
    let image = replacement();
    let (mut controller, io) = setup(image.clone());
    let before = contents(&mut controller, &io);
    let operations = at_every_operation(
        &image,
        async |io| reopen_replacement(io, 3).await,
        async |mut journal| {
            let authority = publication(&journal);
            let limits = recovery_limits();
            let published = journal.publish_recovered_configuration(CONFIG, authority, limits);
            match published.await.unwrap() {
                Ok(_) => Ok(journal),
                Err(full) => Err(full.leaving(journal)),
            }
        },
        |controller, io, done| {
            let mut journal = match done {
                Ok(journal) => {
                    assert_eq!(journal.configuration(), Some(CONFIG));
                    return;
                }
                Err(full) => full.left,
            };
            nonvoting(controller);
            assert!(!journal.is_faulted());
            assert_eq!(contents(controller, &io), before);
            let authority = publication(&journal);
            let limits = recovery_limits();
            let published = journal.publish_recovered_configuration(CONFIG, authority, limits);
            assert!(drive(controller, published).unwrap().is_ok());
            drop(journal);
            assert!(drive(controller, open(io, 4)).is_ok());
        },
    );
    let all = ["link", "open", "sync", "write"];
    assert!(operations.iter().eq(all), "{operations:?}");
}

#[test]
fn a_repair_without_room_leaves_the_store_as_it_was() {
    let fixture = repair::fixture(BodyEncoding::Raw);
    let image = quarantined(fixture.image.clone());
    let (mut controller, io) = setup(image.clone());
    let before = contents(&mut controller, &io);
    let mut selected = 0;
    let operations = at_every_operation(
        &image,
        recovering_directory,
        async |directory| repair::whole(directory, 9, &fixture).await,
        |controller, io, done| {
            let Err(full) = done else {
                return;
            };
            nonvoting(controller);
            let generations = full.left.manifest().segments.iter();
            if generations.map(|it| it.file_generation).sum::<u64>() == 0 {
                assert_eq!(contents(controller, &io), before);
                let again = Box::pin(repair::whole(*full.left, 10, &fixture));
                let journal = drive(controller, again).unwrap();
                assert_eq!(journal.accepted_position().unwrap(), fixture.accepted);
            } else {
                // The repaired log is whole, and only the vote is missing.
                selected += 1;
                let mut directory = full.left;
                let damage = drive(controller, directory.sealed_damage(32768)).unwrap();
                assert_eq!(damage, Some(Vec::new()));
            }
        },
    );
    assert!(selected > 0);
    let all = [
        "allocate",
        "create directory",
        "link",
        "open",
        "sync",
        "write",
    ];
    assert!(operations.iter().eq(all), "{operations:?}");
}

/// What the limits of these tests keep free: a checkpoint and a segment.
const RESERVE: u64 = 256 * 1024 + 32768;

/// A recovering copy leaves the others on its device their last space.
#[test]
fn attempts_leave_the_reserve_to_others() {
    let fixture = repair::fixture(BodyEncoding::Raw);
    let image = quarantined(fixture.image.clone());
    let empty = async |directory: Recovery| {
        let recover = directory.recover_nonvoting(CONFIG, JournalGeneration(5), 3);
        recover.await.unwrap().map(drop).map_err(drop)
    };
    let repair = async |directory: Recovery| {
        let repaired = Box::pin(repair::whole(directory, 9, &fixture)).await;
        repaired.map(drop).map_err(drop)
    };
    for (free, fits) in [(RESERVE + 32767, false), (RESERVE + 90_000, true)] {
        let full = |controller: &mut Controller| {
            let used = controller.image().used_space();
            controller.limit_space(Some(used + free as usize));
        };
        let (mut controller, io) = setup(image.clone());
        full(&mut controller);
        let directory = drive(&mut controller, recovering_directory(io)).unwrap();
        assert_eq!(drive(&mut controller, empty(directory)).is_ok(), fits);
        let (mut controller, io) = setup(image.clone());
        full(&mut controller);
        let directory = drive(&mut controller, recovering_directory(io)).unwrap();
        assert_eq!(drive(&mut controller, repair(directory)).is_ok(), fits);
    }
}

#[test]
fn a_shortage_is_known_before_the_vote_is_gone() {
    let fixture = repair::fixture(BodyEncoding::Raw);
    let whole = {
        let (mut controller, io) = setup(fixture.image.clone());
        let directory = drive(&mut controller, repair_directory(io)).unwrap();
        let sealed = directory.manifest().segments.iter().map(|it| it.sealed);
        sealed
            .map(|it| it.map_or(32768, |it| it.valid_bytes))
            .sum::<u64>()
    };
    // Two of the three sealed segments are damaged.
    let repair = RESERVE + 2 * 32768;
    let log = RESERVE + whole;
    let needed = log.min(repair);
    // With damage in the active one, no repair is enough.
    let (mut controller, io) = setup(fixture.image.clone());
    let access = raw_access(&io);
    let path = PathBuf::from("/group/segments/4.log");
    let file = access.open(path, ozzy_io::OpenMode::ReadWrite, false, false);
    let file = drive(&mut controller, file).unwrap();
    let written = access.write_all(&file, 4096 + 192, &[99]);
    drive(&mut controller, written).unwrap();
    drive(&mut controller, access.sync(&file)).unwrap();
    drop((file, access));
    let lost = controller.crash(true).unwrap().0;

    // The new log needs the index of a segment too.
    let (mut controller, io) = setup(lost.clone());
    let directory = drive(&mut controller, repair_directory(io.clone())).unwrap();
    let manifest = directory.manifest();
    let (group, segments) = (manifest.identity.group_id, &manifest.segments);
    let source = crate::directory::sealed_source(group, &segments[0], &segments[1]).unwrap();
    let path = PathBuf::from("/group/indexes").join(crate::segment_index_name(source));
    let access = raw_access(&io);
    let file = access.open(path, ozzy_io::OpenMode::CreateNew, false, false);
    let file = drive(&mut controller, file).unwrap();
    drive(&mut controller, access.write_all(&file, 0, &[7; 5000])).unwrap();
    drive(&mut controller, access.sync(&file)).unwrap();
    let named = access.sync_directory("/group/indexes".into());
    drive(&mut controller, named).unwrap();
    drop((file, access, directory));
    let with_index = controller.crash(true).unwrap().0;

    let images = [
        (&fixture.image, needed),
        (&lost, log),
        (&with_index, log + 5000),
    ];
    for (image, needed) in images {
        for free in [0, needed - 1, needed] {
            let (mut controller, io) = setup(image.clone());
            let before = contents(&mut controller, &io);
            let used = controller.image().used_space();
            controller.limit_space(Some(used + free as usize));
            let mut directory = drive(&mut controller, repair_directory(io.clone())).unwrap();
            let shortage = drive(&mut controller, directory.shortage()).unwrap();
            let expected = (free < needed).then_some(RecoveryShortage { needed, free });
            assert_eq!(shortage, expected);
            drive(&mut controller, directory.close()).unwrap();
            assert_eq!(contents(&mut controller, &io), before);
        }
    }
}
