//! A staged log needs no more segments than the log it copies, and one that
//! needs more than a store may select is given up.

use super::leftovers::names;
use super::*;
use crate::{DecodeLimits, ENTRY_HEADER_BYTES, GROUP_SEAL_BYTES};

/// Operations in a group of a loaded primary, and in the chunks it sends.
const GROUP: usize = 256;
const CHUNK: usize = 64;

/// A segment for three of the primary's groups, whose padding is small. That
/// of a group for one chunk is not.
const GROUP_BYTES: usize =
    (GROUP * (ENTRY_HEADER_BYTES + 16) + GROUP_SEAL_BYTES).next_multiple_of(4096);
const SEGMENT_GROUPS: usize = 3;
const CAPACITY: u64 = (4096 + SEGMENT_GROUPS * GROUP_BYTES) as u64;
const MAX_SEGMENTS: usize = 32;
const APPEND_BYTES: usize = 64 * 1024;

/// Bounds as a broker computes them for this shape.
fn broker_limits() -> Limits {
    let mut limits = limits();
    limits.metadata.max_segments = MAX_SEGMENTS;
    limits.io.max_segment_bytes = CAPACITY;
    limits.decode = DecodeLimits {
        max_groups: usize::try_from(CAPACITY).unwrap() / 4096,
        max_entries: GROUP,
        max_entry_bytes: APPEND_BYTES + ENTRY_HEADER_BYTES,
        max_decoded_body_bytes: APPEND_BYTES,
        max_group_decoded_body_bytes: APPEND_BYTES,
        max_segment_decoded_body_bytes: usize::try_from(CAPACITY).unwrap(),
    };
    limits
}

fn broker_stream_limits() -> SuffixStreamLimits {
    SuffixStreamLimits {
        max_group_operations: GROUP,
        max_group_body_bytes: APPEND_BYTES,
        max_segments: MAX_SEGMENTS,
        max_staged_bytes: CAPACITY * MAX_SEGMENTS as u64,
        max_source_segment_bytes: CAPACITY,
        max_orphan_probes: 16,
    }
}

/// The log of a primary with `segments` full segments.
fn full_log(segments: usize) -> Vec<CanonicalOperation<'static>> {
    let bodies = (0..segments * SEGMENT_GROUPS * GROUP)
        .map(|index| (index as u128 + 1).to_le_bytes())
        .collect();
    operations(LogPosition::GENESIS, Vec::leak(bodies), 1)
}

/// An empty journal with a broker's bounds that starts to install `log`.
fn installer(log: &[CanonicalOperation<'_>]) -> (Controller, Local, crate::SuffixInstaller) {
    let device = setup_with_space(Image::default(), 32 * 1024 * 1024);
    let (mut controller, mut journal) = empty_journal_in(device);
    journal.limits = broker_limits();
    let io = journal.access.io.clone();
    let accepted = position(*log.last().unwrap());
    let request = crate::SuffixRequest {
        replacement: SuffixReplacement {
            segment_capacity: CAPACITY,
            ..request(&journal, accepted)
        },
        accepted,
        limits: broker_stream_limits(),
    };
    let begun = drive(&mut controller, journal.begin_suffix_replacement(request));
    (controller, io, begun.unwrap().unwrap())
}

#[test]
fn a_staged_log_takes_no_more_segments_than_its_source() {
    // The primary keeps the last segments of a store free.
    let segments = MAX_SEGMENTS - 4;
    let log = full_log(segments);
    // One operation at a time after a full log, as a primary without load
    // sends them.
    let (loaded, sparse) = log.split_at(log.len() - 40);
    let chunks = loaded.chunks(CHUNK).chain(sparse.chunks(1));

    let (mut controller, io, mut installer) = installer(&log);
    for chunk in chunks {
        drive(&mut controller, installer.append_chunk(chunk))
            .unwrap()
            .unwrap();
    }
    let journal = drive(&mut controller, installer.finish()).unwrap().unwrap();
    assert_eq!(journal.manifest.segments.len(), segments);
    drop(journal);

    let expected = crate::ExpectedStore {
        identity: identity(),
        configuration: Some(CONFIG),
    };
    let generation = JournalGeneration(12);
    let reopened = Journal::open("/group".into(), io, expected, generation, broker_limits());
    let journal = drive(&mut controller, reopened).unwrap();
    assert_eq!(
        journal.accepted_position().unwrap(),
        position(log[log.len() - 1])
    );
    let replayed = drive(&mut controller, replay(&journal));
    let expected = log.iter().map(|op| (op.op_number, op.body.to_vec()));
    assert!(replayed.into_iter().eq(expected));
}

#[test]
fn a_log_over_the_segment_limit_is_given_up() {
    let log = full_log(MAX_SEGMENTS + 1);
    let (mut controller, io, mut installer) = installer(&log);
    let full = log
        .chunks(CHUNK)
        .find_map(|chunk| {
            drive(&mut controller, installer.append_chunk(chunk))
                .unwrap()
                .err()
        })
        .unwrap();
    assert!(full.is_over_limit());
    let cause = full.error.get_ref().unwrap().downcast_ref();
    assert!(matches!(cause, Some(Error::TooManySegments { .. })));

    let mut journal = drive(&mut controller, installer.abort()).unwrap();
    assert_eq!(names(&mut controller, &io, "/group/segments").len(), 1);
    drive(&mut controller, append_confirmed(&mut journal));
}
