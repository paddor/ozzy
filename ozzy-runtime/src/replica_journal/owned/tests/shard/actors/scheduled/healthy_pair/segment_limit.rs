//! A copy was away while the others wrote on and retired old records. It still
//! has those records, and with what it missed that is more than a leader fills.

use super::catching_up::{COPY, session};
use super::retired_base::{create, segments};
use super::*;
use std::ops::RangeInclusive;

/// Segments that a leader fills.
const LIMIT: usize = 24;

/// Large records that fill a segment.
const FILL: u64 = 3;

/// The copy lost its links with much of a full journal. The others retired
/// most of that since, but nothing that the copy lacks. Returns the next
/// record.
fn away() -> (Cluster, u64) {
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::with(ActorSettings {
        segments: LIMIT,
        retention_interval: Some(Duration::from_secs(1)),
        ..Cluster::settings()
    });
    cluster.submit(0, "create", create);
    let write = |cluster: &mut Cluster, records: std::ops::Range<u64>| {
        for sequence in records {
            cluster.append_large(0, sequence);
        }
    };
    write(&mut cluster, 0..17 * FILL);
    CLOCK.with(|clock| clock.set(4_500));
    write(&mut cluster, 17 * FILL..19 * FILL);
    cluster.wait_caught_up(COPY, "the copy");
    cluster.cut(COPY);
    CLOCK.with(|clock| clock.set(5_000));
    assert!(cluster.run_until_oldest(0, |oldest| oldest >= Some(17)));
    write(&mut cluster, 19 * FILL..35 * FILL);
    let (old, new) = (held(&cluster, COPY), held(&cluster, 0));
    assert!(new.start() <= old.end(), "{old:?} {new:?}");
    assert!(
        (new.end() - old.start()) as usize >= LIMIT + 9,
        "{old:?} {new:?}"
    );
    (cluster, 35 * FILL)
}

/// The numbers of the first and last segment that `broker` has.
fn held(cluster: &Cluster, broker: usize) -> RangeInclusive<u64> {
    let mut held = segments(cluster, broker);
    let first = held.next().unwrap();
    first..=held.last().unwrap_or(first)
}

/// The copy gets what it missed in `view`, retires what the others did, and
/// confirms record `next`.
fn goes_on(mut cluster: Cluster, view: u64, next: u64) {
    cluster.catch_up(view, "the copy");
    let retired = (0..2_000).any(|_| {
        cluster.steps(5);
        segments(&cluster, COPY).count() < LIMIT
    });
    assert!(retired, "{:?}", held(&cluster, COPY));
    cluster.rely_on_copy(next);
    cluster.finish();
}

/// The repair takes less time than there is between two retention turns. The
/// copy retires on the way all the same, as a store that fills up could not
/// settle to do it.
#[test]
fn a_copy_retires_while_it_is_repaired() {
    let (mut cluster, next) = away();
    cluster.come_back(0);
    let next_turn = cluster.now + Duration::from_millis(900);
    let mut most = 0;
    while !has_caught_up(&cluster.nodes, COPY) {
        cluster.steps(1);
        most = most.max(segments(&cluster, COPY).count());
        assert!(cluster.now < next_turn, "{:?}", cluster.statuses());
    }
    assert!((LIMIT + 1..=LIMIT + 4).contains(&most), "{most} segments");
    goes_on(cluster, 0, next);
}

/// Without its old leader the copy installs the log of the next one whole,
/// before it can retire anything.
#[test]
fn a_copy_installs_more_than_a_leader_fills() {
    let (mut cluster, next) = away();
    cluster.stop(0, Stop::Disconnected);
    cluster.join(1, COPY, session(0));
    goes_on(cluster, 1, next);
}
