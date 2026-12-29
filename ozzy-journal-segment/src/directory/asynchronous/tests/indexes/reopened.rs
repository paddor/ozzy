//! A journal that opens again keeps the indexes that are on disk.

use super::*;
use crate::index_reopened;

/// How often `index_reopened` opens the sealed segment.
fn segment_scans(controller: &mut Controller, journal: &mut Journal) -> usize {
    let segment = journal.root().join("segments/1.log");
    let mut scans = 0;
    let indexed = drive_with(
        controller,
        index_reopened(journal, build_limits()),
        |operation| {
            scans +=
                usize::from(matches!(operation, Operation::Open { path, .. } if *path == segment));
            Effect::Normal
        },
    );
    indexed.unwrap();
    scans
}

fn index_bytes(controller: &Controller, journal: &Journal) -> Vec<u8> {
    let (_, source) = journal.index_source(1).unwrap();
    let path = (journal.root().join("indexes")).join(segment_index_name(source));
    controller.image().bytes(&path, false).unwrap().to_vec()
}

#[test]
fn an_index_stays_without_another_look_at_the_segment_that_opening_checked() {
    let (mut controller, io) = setup(sealed_image());
    let mut journal = drive(&mut controller, open(io.clone(), 3)).unwrap();
    assert_eq!(segment_scans(&mut controller, &mut journal), 1, "none yet");
    let built = index_bytes(&controller, &journal);
    assert_eq!(segment_scans(&mut controller, &mut journal), 0);
    drop(journal);

    let mut journal = drive(&mut controller, open(io.clone(), 4)).unwrap();
    assert_eq!(segment_scans(&mut controller, &mut journal), 0);
    let (_, source) = journal.index_source(1).unwrap();
    drive(&mut controller, corrupt_index(&journal, source));
    drop(journal);

    // A crash can tear an index, since nothing syncs it.
    let mut journal = drive(&mut controller, open(io, 5)).unwrap();
    assert_ne!(index_bytes(&controller, &journal), built);
    assert!(segment_scans(&mut controller, &mut journal) > 0);
    assert_eq!(index_bytes(&controller, &journal), built);
}
