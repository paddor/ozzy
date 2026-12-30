//! Files of interrupted attempts, and removing them before the next one.

use super::super::orphans::put_file;
use super::*;

/// A journal whose committed first operation is sealed in segment 1 and whose
/// accepted second one is in active segment 2.
fn two_segments(controller: &mut Controller, io: Local) -> (Journal, LogPosition) {
    let mut journal = drive(controller, open(io, 2)).unwrap();
    let committed = journal.accepted_position().unwrap();
    let mut next = journal.next_manifest().unwrap();
    next.accepted = committed;
    next.committed = committed;
    drive(controller, journal.install_metadata(next, None))
        .unwrap()
        .unwrap();
    drive(controller, journal.roll_active(32768, 4)).unwrap();
    drive(controller, append_confirmed(&mut journal));
    (journal, committed)
}

/// Leave more segment files after `active` than one attempt steps past.
pub(super) fn leave_segments(controller: &mut Controller, journal: &Journal, active: u64) {
    for id in active + 1..=active + 1 + stream_limits().max_orphan_probes as u64 {
        let path = journal.root().join(format!("segments/{id}.log"));
        drive(controller, put_file(journal, path, b"interrupted"));
    }
}

pub(super) fn names(controller: &mut Controller, io: &Local, directory: &str) -> Vec<String> {
    drive(
        controller,
        raw_access(io).list(directory.into(), 128, 16384),
    )
    .unwrap()
    .into_iter()
    .map(|entry| entry.name.into_string().unwrap())
    .collect()
}

#[test]
fn more_leftovers_than_probes_stop_a_replacement_until_they_are_removed() {
    let (mut controller, io) = setup(baseline());
    let (journal, committed) = two_segments(&mut controller, io.clone());
    leave_segments(&mut controller, &journal, 2);
    let request = stream_request(request(&journal, committed), committed);
    assert!(matches!(
        drive(&mut controller, journal.begin_suffix_replacement(request)),
        Err(Error::ReplacementSegmentConflict)
    ));

    let mut journal = drive(&mut controller, open(io.clone(), 3)).unwrap();
    let root = journal.root().to_path_buf();
    let checkpoint = root.join("checkpoints").join("77".repeat(16));
    let path = checkpoint.clone();
    let created = journal.access.done(Operation::CreateDirectory { path });
    drive(&mut controller, created).unwrap();
    for leftover in [
        checkpoint.join("CHUNK.00000000"),
        root.join(format!("indexes/9-{}.idx", "ab".repeat(32))),
        root.join(format!("MANIFEST.{}", journal.current().generation + 1)),
        root.join(format!(".CURRENT.{}.tmp", journal.current().generation + 1)),
    ] {
        drive(&mut controller, put_file(&journal, leftover, b"leftover"));
    }
    drive(&mut controller, journal.remove_unselected())
        .unwrap()
        .unwrap();
    assert_eq!(
        names(&mut controller, &io, "/group/segments"),
        ["1.log", "2.log"]
    );
    assert_eq!(names(&mut controller, &io, "/group/checkpoints"), [""; 0]);
    assert_eq!(names(&mut controller, &io, "/group/indexes"), [""; 0]);
    let current = format!("MANIFEST.{}", journal.current().generation);
    assert_eq!(
        names(&mut controller, &io, "/group")
            .into_iter()
            .filter(|name| name.contains("MANIFEST") || name.contains(".tmp"))
            .collect::<Vec<_>>(),
        [current]
    );
    let request = crate::SuffixRequest {
        replacement: SuffixReplacement {
            expected_current: journal.current(),
            ..request.replacement
        },
        ..request
    };
    let installer = drive(&mut controller, journal.begin_suffix_replacement(request))
        .unwrap()
        .unwrap();
    let journal = drive(&mut controller, installer.finish()).unwrap().unwrap();
    assert_eq!(journal.accepted_position().unwrap(), committed);
}

#[test]
fn removing_leftovers_keeps_pinned_files_and_a_running_index_build() {
    let (mut controller, io) = setup(baseline());
    let (journal, committed) = two_segments(&mut controller, io.clone());
    // The replacement drops segment 2, which a reader still holds.
    let mut history = journal.freeze_history(32768).unwrap();
    let accepted = journal.accepted_position().unwrap();
    let request = stream_request(request(&journal, committed), committed);
    let installer = drive(&mut controller, journal.begin_suffix_replacement(request))
        .unwrap()
        .unwrap();
    let mut journal = drive(&mut controller, installer.finish()).unwrap().unwrap();
    assert!(names(&mut controller, &io, "/group/segments").contains(&"2.log".to_owned()));
    leave_segments(&mut controller, &journal, 3);

    let job = journal
        .prepare_index_job(
            super::super::indexes::build_limits(),
            &mut crate::IndexStages::default(),
        )
        .unwrap()
        .unwrap();
    let mut build = Box::pin(job.run());
    while names(&mut controller, &io, "/group/staging").is_empty() {
        assert!(poll(build.as_mut()).is_pending());
        let (job, _) = controller.jobs()[0];
        controller.execute(job, Effect::Normal).unwrap();
        controller.deliver(job).unwrap();
    }
    let staging = names(&mut controller, &io, "/group/staging");

    let capture = journal.capture_unselected().unwrap();
    assert!(matches!(
        drive(&mut controller, journal.remove_unselected()),
        Err(DirectoryError::CleanupBusy)
    ));
    drop(capture);
    drive(&mut controller, journal.remove_unselected())
        .unwrap()
        .unwrap();
    assert_eq!(
        names(&mut controller, &io, "/group/segments"),
        ["1.log", "2.log", "3.log"]
    );
    assert_eq!(names(&mut controller, &io, "/group/staging"), staging);
    assert_eq!(
        drive(&mut controller, history.position(accepted.op_number)).unwrap(),
        Some(accepted)
    );
    assert!(drive(&mut controller, build).valid());
    assert_eq!(names(&mut controller, &io, "/group/indexes").len(), 1);

    drop(history);
    drive(&mut controller, journal.remove_unselected())
        .unwrap()
        .unwrap();
    assert_eq!(
        names(&mut controller, &io, "/group/segments"),
        ["1.log", "3.log", "spare.log"]
    );
    assert_eq!(names(&mut controller, &io, "/group/indexes").len(), 1);
}

/// An attempt that packs a long log leaves more files than one listing may
/// return.
#[test]
fn cleanup_takes_directories_longer_than_one_listing() {
    const LEFT: u64 = 40;
    let (mut controller, io) = setup(baseline());
    let (mut journal, _) = two_segments(&mut controller, io.clone());
    journal.limits.directory_entries = 16;
    let root = journal.root().to_path_buf();
    let generation = journal.current().generation;
    // No name of an index. It sorts before those of segment 3.
    let mut left = vec![root.join("indexes/3-NOTES")];
    for number in 1..=LEFT {
        let id = number + 2;
        left.extend([
            root.join(format!("segments/1.{number}.log")),
            root.join(format!("segments/{id}.log")),
            root.join(format!("indexes/{id}-{}.idx", "ab".repeat(32))),
            root.join(format!("indexes/{id}-{}.idx", "cd".repeat(32))),
            root.join(format!("MANIFEST.{}", generation + number)),
        ]);
    }
    for path in left {
        drive(&mut controller, put_file(&journal, path, b"leftover"));
    }

    // Beside later writes only the older generations of segment 1 go.
    let mut capture = journal.capture_unselected().unwrap();
    drive(&mut controller, capture.validate()).unwrap();
    let removed = drive(&mut controller, capture.reclaim_segments(usize::MAX)).unwrap();
    assert_eq!(removed.removed_files as u64, LEFT);
    let indexes = drive(&mut controller, capture.reclaim_indexes(usize::MAX)).unwrap();
    assert!(indexes.complete);
    assert_eq!(indexes.removed_files, 0);
    drop(capture);

    drive(&mut controller, journal.remove_unselected())
        .unwrap()
        .unwrap();
    assert_eq!(
        names(&mut controller, &io, "/group/segments"),
        ["1.log", "2.log", "spare.log"]
    );
    assert_eq!(names(&mut controller, &io, "/group/indexes"), ["3-NOTES"]);
    assert_eq!(
        names(&mut controller, &io, "/group")
            .into_iter()
            .filter(|name| name.starts_with("MANIFEST"))
            .collect::<Vec<_>>(),
        [format!("MANIFEST.{generation}")]
    );
}
