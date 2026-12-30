//! Leader changes in which every copy keeps its log. Each goes on with what
//! it served that log with, so they read the same however much the segments
//! hold.

use super::super::super::super::proposal::request as append;
use super::asking_voter::FILL;
use super::retired_base::create;
use super::*;
use ozzy_replication::wire::{self, Control};
use ozzy_replication::{Scope, StartViewChange};

/// Large records that the first segment has room for.
const MOST: u64 = FILL / 2;

/// Three brokers whose copies have `records` large records, all in the
/// current segment.
fn filled(records: u64) -> Cluster {
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::new();
    cluster.submit(0, "create", create);
    for sequence in 0..records {
        cluster.append_large(0, sequence);
    }
    for follower in [1, 2] {
        cluster.wait_caught_up(follower, "before the change");
    }
    cluster
}

impl Cluster {
    /// Have broker `to` leave for `view`, as a peer asks it to.
    fn move_to(&mut self, view: u64, to: usize) {
        let scope = self.status(to).scope;
        let next = Control::StartViewChange(StartViewChange {
            scope: Scope { view, ..scope },
        });
        self.tell((to + 1) % 3, to, |sender, session, metadata| {
            wire::encode_control(sender, session, next, metadata).unwrap()
        });
    }

    fn wait_for_view(&mut self, view: u64) {
        let leader = (view % 3) as usize;
        assert!(self.run_until(|nodes| {
            super::leader(nodes) == Some(leader) && nodes[leader].status().scope.view == view
        }));
        for copy in 0..3 {
            self.wait_caught_up(copy, "after the change");
        }
    }
}

/// Bytes that all brokers read while the leader changes `changes` times.
fn read_during(changes: u64, records: u64) -> usize {
    let mut cluster = filled(records);
    let before = cluster.read;
    for view in 1..=changes {
        cluster.move_to(view, (view % 3) as usize);
        cluster.wait_for_view(view);
    }
    let read = cluster.read - before;
    // The leader still knows its producer's next record, and refuses no other.
    cluster.append((changes % 3) as usize, records);
    cluster.finish();
    read
}

#[test]
fn a_leader_change_reads_the_same_however_much_the_segment_holds() {
    for changes in [1, 3] {
        assert_eq!(read_during(changes, 1), read_during(changes, MOST));
    }
}

/// The usual change under load: the copies have records whose commit they do
/// not know of yet, so what they promise names a position before their end.
#[test]
fn records_on_their_way_do_not_make_a_leader_change_read_more() {
    let read = |records| {
        let mut cluster = filled(records);
        let mut buffer = cluster.buffers[0].take().unwrap();
        buffer.clear();
        buffer.prepare_append(append(12, records, 1)).unwrap();
        let proposal = cluster.lanes[0].try_submit(buffer).unwrap();
        assert!(cluster.run_until(|nodes| {
            nodes[1..].iter().all(|node| {
                let normal = node.status().normal.unwrap();
                normal.accepted.op > normal.applied.op
            })
        }));
        let before = cluster.read;
        cluster.move_to(1, 1);
        cluster.wait_for_view(1);
        let read = cluster.read - before;
        drop(proposal);
        // The new view has the record.
        cluster.append(1, records + 1);
        cluster.finish();
        read
    };
    // One more record has room beside these.
    assert_eq!(read(1), read(MOST - 1));
}

/// A view that a copy installed and that never served.
#[test]
fn a_view_that_nobody_served_leaves_the_copies_what_they_had() {
    let read = |records| {
        let mut cluster = filled(records);
        let before = cluster.read;
        cluster.move_to(1, 1);
        assert!(cluster.run_until(|nodes| {
            let status = nodes[1].status();
            status.normal.is_some_and(|normal| normal.scope.view == 1)
        }));
        assert!(!cluster.status(1).application_ready);
        cluster.move_to(2, 2);
        cluster.wait_for_view(2);
        let read = cluster.read - before;
        cluster.append(2, records);
        cluster.finish();
        read
    };
    assert_eq!(read(1), read(MOST));
}
