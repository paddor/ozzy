//! Retention frees space, but it needs some first: a checkpoint of what goes,
//! and a manifest without it. A device without that is no fault.

use super::retired_base::{create, oldest_segment};
use super::*;

/// Large records that fill a segment.
const FILL: u64 = 3;

const SHORT: &str = "retention cannot free old segments";
const AGAIN: &str = "retention frees old segments again";

const FILLS: &str = "the device fills up after";

/// How many log lines with `part` came since the device filled up. The log
/// keeps only the last ones.
fn since_full(part: &str) -> usize {
    let logs = crate::profiling::recent_logs();
    let own = std::thread::current();
    let own: Vec<_> = (logs.iter())
        .filter(|log| Some(&*log.thread) == own.name())
        .collect();
    let last = own.iter().rposition(|log| log.message.contains(FILLS));
    let since = &own[last.expect("the device filled up")..];
    since
        .iter()
        .filter(|log| log.message.contains(part))
        .count()
}

/// Three brokers with old records in full segments.
fn aged() -> Cluster {
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::new();
    cluster.submit(0, "create", create);
    for sequence in 0..2 * FILL {
        cluster.append_large(0, sequence);
    }
    CLOCK.with(|clock| clock.set(11_000));
    cluster
}

/// The device fills up to `free` bytes at one moment after another of the
/// retirement of old segments. Returns how often retention waited.
fn fill_at_every_moment(free: usize, stride: usize) -> usize {
    let mut waited = 0;
    for steps in (0..).step_by(stride) {
        let mut cluster = aged();
        let first: Vec<_> = (0..3)
            .map(|broker| oldest_segment(&cluster, broker))
            .collect();
        let retired = |cluster: &Cluster| {
            (0..3).all(|broker| oldest_segment(cluster, broker) > first[broker])
        };
        cluster.steps(steps);
        if retired(&cluster) {
            cluster.finish();
            assert!(steps > 50, "{steps}");
            break;
        }
        crate::profiling::log(crate::profiling::Level::Info, &format!("{FILLS} {steps}"));
        cluster.leave_free(free);
        cluster.pass(1_500, |_| false);
        // Each broker says so once, and once more if it got further meanwhile.
        let waits = since_full(SHORT);
        assert!(waits <= 6, "after {steps} steps: {waits}");
        waited += waits;
        assert_eq!(cluster.leader(), Some(0), "after {steps} steps");

        cluster.controller.limit_space(None);
        let freed = cluster.pass(2_500, |cluster| {
            retired(cluster) && since_full(AGAIN) == waits
        });
        assert!(freed, "after {steps} steps: {:#?}", cluster.statuses());
        cluster.append_large(0, 2 * FILL);
        cluster.wait_caught_up(2, "a follower");
        cluster.finish();
    }
    waited
}

/// Every broker has a spare. Its space is enough for a checkpoint, and the
/// segment that goes is the next spare.
#[test]
fn retention_frees_a_full_device_by_itself() {
    let mut cluster = aged();
    cluster.steps(500);
    cluster.leave_free(0);
    let freed = cluster.pass(3_000, |cluster| {
        (0..3).all(|broker| oldest_segment(cluster, broker) > Some(1))
    });
    assert!(freed, "{:#?}", cluster.statuses());
    // The device stays as small, and a new segment takes the place of an old one.
    for sequence in 2 * FILL..3 * FILL {
        cluster.append_large(0, sequence);
        let caught_up = cluster.pass(3_000, |cluster| {
            (1..3).all(|broker| has_caught_up(&cluster.nodes, broker))
        });
        assert!(caught_up, "{sequence}: {:#?}", cluster.statuses());
    }
    cluster.finish();
}

#[test]
fn retention_waits_for_room_for_its_manifest() {
    assert!(fill_at_every_moment(0, 40) > 0);
}

#[test]
fn retention_waits_for_room_for_its_checkpoint() {
    assert!(fill_at_every_moment(1_500, 40) > 0);
    fill_at_every_moment(6_000, 40);
}

mod stress {
    use super::*;

    #[test]
    fn retention_waits_for_room_at_any_moment() {
        for free in [0, 700, 1_500, 3_000, 6_000, 12_000] {
            fill_at_every_moment(free, 7);
        }
    }
}
