//! The leader changes while a device is full. What a copy has to store for
//! that finds no room. The copy waits, keeps what it has, and goes on by
//! itself.

use super::asking_voter::FILL;
use super::catching_up::{COPY, session};
use super::donor_memory::{GOES_ON, logged};
use super::retired_base::{create, segments};
use super::*;
use crate::replica_actor::CheckpointWait;
use ozzy_replication::wire::{self, Control};
use ozzy_replication::{Scope, StartViewChange};

const SEGMENT: usize = 32768;

/// Enough for a small file, and not for a segment.
const SMALL: usize = SEGMENT - 1;

/// The first record that is not sent yet.
const NEXT: u64 = 5 * FILL;

/// Three brokers. The copy lost its links and lacks some segments of records.
/// The others have nothing left to write.
fn behind() -> Cluster {
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::with(ActorSettings {
        retention_interval: None,
        ..Cluster::settings()
    });
    cluster.submit(0, "create", create);
    for sequence in 0..FILL {
        cluster.append_large(0, sequence);
    }
    cluster.wait_caught_up(COPY, "the copy");
    cluster.cut(COPY);
    for sequence in FILL..NEXT {
        cluster.append_large(0, sequence);
    }
    cluster.steps(500);
    cluster
}

/// The others changed to view 1 without the copy.
fn led_by_another() -> Cluster {
    let mut cluster = behind();
    cluster.enter(1, 0, 1);
    let elected = cluster.run_until(|nodes| leader(nodes) == Some(1));
    assert!(elected, "{:#?}", cluster.statuses());
    cluster.wait_caught_up(0, "the other copy");
    cluster.steps(500);
    cluster.come_back(0);
    cluster
}

/// The leader is gone, and the next one needs the vote of the copy.
fn led_by_nobody() -> Cluster {
    let mut cluster = behind();
    cluster.stop(0, Stop::Disconnected);
    cluster.come_back(0);
    cluster.now += Duration::from_secs(3);
    cluster
}

/// The copy itself is to lead view 2.
fn led_by_the_copy() -> Cluster {
    let mut cluster = behind();
    cluster.come_back(0);
    cluster.enter(COPY, 1, 2);
    cluster
}

impl Cluster {
    /// Have `actor` leave for `view`, as `from` did.
    fn enter(&mut self, actor: usize, from: usize, view: u64) {
        let scope = self.status(actor).scope;
        let scope = Scope { view, ..scope };
        let next = Control::StartViewChange(StartViewChange { scope });
        self.tell(from, actor, |sender, session, metadata| {
            wire::encode_control(sender, session, next, metadata).unwrap()
        });
    }

    /// Leave `bytes` free on the device. Returns how many are in use.
    pub(super) fn leave_free(&mut self, bytes: usize) -> usize {
        let used = self.controller.image().used_space();
        self.controller.limit_space(Some(used + bytes));
        used
    }

    /// Let up to `count` hundredths of a second pass, until `done`.
    pub(super) fn pass(&mut self, count: u32, done: impl Fn(&Self) -> bool) -> bool {
        (0..count).any(|_| {
            self.now += Duration::from_micros(9_900);
            MONOTONIC.set(Some(self.now));
            CLOCK.set(CLOCK.get() + 10);
            self.steps(1);
            done(self)
        })
    }

    /// Whether the copy waits for room for three seconds. `bytes` were free when
    /// the device had `used`. Something else takes what gets free since.
    fn keeps_waiting(&mut self, mut used: usize, bytes: usize) -> bool {
        (0..300).all(|_| {
            used = used.min(self.controller.image().used_space());
            self.controller.limit_space(Some(used + bytes));
            !self.pass(1, |cluster| !cluster.waits_for_room(COPY))
        })
    }

    /// There is room again. The copy catches up, and one of the others
    /// confirms the next record with it.
    fn goes_on(&mut self, context: &str) {
        let caught_up = self.pass(6_000, |cluster| has_caught_up(&cluster.nodes, COPY));
        assert!(caught_up, "{context}: {:#?}", self.statuses());
        self.steps(1);
        assert!(!self.waits_for_room(COPY));
        if self.leader() == Some(COPY) {
            if self.transport.stopped.is_empty() {
                self.stop(0, Stop::Disconnected);
            }
            self.append(COPY, NEXT);
        } else {
            self.rely_on_copy(NEXT);
        }
    }

    fn waits_for_room(&self, actor: usize) -> bool {
        self.status(actor).checkpoint_wait == Some(CheckpointWait::Room)
    }
}

/// How many steps apart the moments are, in the `stress` tests and in others.
const FINE: usize = 7;
const COARSE: usize = 80;
/// For what takes few steps.
const MEDIUM: usize = 25;

/// Have the device fill up to `free` bytes at one moment after another of the
/// change that `prepare` starts.
fn fill_at_every_moment(prepare: fn() -> Cluster, free: usize, stride: usize) {
    let mut waited = 0;
    for steps in (0..).step_by(stride) {
        let mut cluster = prepare();
        cluster.steps(steps);
        if has_caught_up(&cluster.nodes, COPY) {
            cluster.finish();
            assert!(steps > 50, "{steps}");
            break;
        }
        let used = cluster.leave_free(free);
        if cluster.pass(300, |cluster| cluster.waits_for_room(COPY)) {
            waited += 1;
            // It says so once, not each time that it tries.
            let waits = cluster.keeps_waiting(used, free);
            assert!(waits, "after {steps} steps: {:#?}", cluster.statuses());
        }
        cluster.controller.limit_space(None);
        cluster.goes_on(&format!("after {steps} steps"));
        cluster.finish();
    }
    assert!(waited > 3, "{waited}");
}

#[test]
fn a_copy_without_room_for_a_segment_installs_the_view_later() {
    fill_at_every_moment(led_by_another, SMALL, COARSE);
}

#[test]
fn a_copy_without_any_room_installs_the_view_later() {
    fill_at_every_moment(led_by_another, 0, COARSE);
}

#[test]
fn a_group_that_needs_a_copy_without_room_for_a_segment_goes_on_later() {
    fill_at_every_moment(led_by_nobody, SMALL, COARSE);
}

#[test]
fn a_group_that_needs_the_vote_of_a_copy_without_any_room_goes_on_later() {
    fill_at_every_moment(led_by_nobody, 0, COARSE);
}

#[test]
fn a_copy_without_room_for_a_segment_that_should_lead_goes_on_later() {
    fill_at_every_moment(led_by_the_copy, SMALL, COARSE);
}

#[test]
fn a_copy_without_any_room_that_should_lead_goes_on_later() {
    fill_at_every_moment(led_by_the_copy, 0, COARSE);
}

/// A copy that waits for room to install view 1.
fn waiting() -> Cluster {
    let mut cluster = led_by_another();
    cluster.leave_free(SMALL);
    let waits = cluster.pass(300, |cluster| cluster.waits_for_room(COPY));
    assert!(waits, "{:#?}", cluster.statuses());
    cluster
}

/// It may wait for days, and must not disturb the others.
#[test]
fn a_copy_that_waits_for_room_leaves_the_others_their_view() {
    let mut cluster = waiting();
    cluster.transport.sent = Some(Vec::new());
    for _ in 0..6 {
        cluster.pass(1_000, |_| false);
        for status in cluster.statuses() {
            assert_eq!(status.scope.view, 1);
        }
        assert!(cluster.waits_for_room(COPY));
    }
    let sent = cluster.transport.sent.take().unwrap();
    assert!(!sent.iter().any(|(_, kind)| *kind == Opcode::ExitView));
    assert_eq!((logged("no room on the device"), logged(GOES_ON)), (1, 0));

    cluster.controller.limit_space(None);
    cluster.goes_on("there is room");
    assert_eq!((logged("no room on the device"), logged(GOES_ON)), (1, 1));
    cluster.finish();
}

/// The log that the copy waits to install is one of the leader's old
/// incarnation then.
#[test]
fn a_leader_that_restarts_meanwhile_still_has_the_log_of_its_view() {
    let mut cluster = waiting();
    cluster.reopen(1, session(1), |stop| {
        Some(stop.expect("a leader whose log is durable stops cleanly"))
    });
    cluster.pass(1_000, |_| false);
    cluster.controller.limit_space(None);
    cluster.goes_on("the leader restarted");
    cluster.finish();
}

/// It installs the view from what its store has, the old log.
#[test]
fn a_copy_that_waits_for_room_may_restart() {
    for crash in [false, true] {
        let mut cluster = waiting();
        if crash {
            cluster.crash(COPY, session(1));
        } else {
            cluster.reopen(COPY, session(1), |_| None);
        }
        cluster.pass(1_000, |_| false);
        assert!(cluster.waits_for_room(COPY));
        cluster.controller.limit_space(None);
        cluster.goes_on("the copy restarted");
        cluster.finish();
    }
}

/// Its promise is in no file, and its journal has nothing to wait for. It
/// starts on the full device too: the space of its spare is enough for that.
#[test]
fn a_copy_that_waits_to_promise_may_restart() {
    for crash in [false, true] {
        let mut cluster = led_by_another();
        cluster.leave_free(0);
        assert!(cluster.pass(300, |cluster| cluster.waits_for_room(COPY)));
        if crash {
            cluster.crash(COPY, session(1));
        } else {
            cluster.reopen(COPY, session(1), |stop| {
                assert!(stop.is_none());
                None
            });
        }
        cluster.pass(1_000, |_| false);
        cluster.controller.limit_space(None);
        cluster.goes_on("the copy restarted");
        cluster.finish();
    }
}

/// The copy cannot lead, and hands over to one that has the whole log. That
/// takes no election timeout.
#[test]
fn a_leader_without_room_hands_over_at_once() {
    let mut cluster = led_by_the_copy();
    cluster.leave_free(SMALL);
    let start = cluster.now;
    let elected = cluster.run_until(|nodes| {
        leader(nodes).is_some_and(|leader| nodes[leader].status().scope.view > 2)
    });
    assert!(elected, "{:#?}", cluster.statuses());
    let took = cluster.now.saturating_sub(start);
    assert!(took < timing().election_timeout / 2, "{took:?}");
    assert_ne!(cluster.leader(), Some(COPY));
    let waits = cluster
        .run_until(|nodes| nodes[COPY].status().checkpoint_wait == Some(CheckpointWait::Room));
    assert!(waits, "{:#?}", cluster.statuses());
    cluster.controller.limit_space(None);
    cluster.goes_on("another one leads");
    cluster.finish();
}

/// The others retire what the copy waits to install. It takes a checkpoint.
#[test]
fn a_leader_may_retire_what_a_waiting_copy_lacks() {
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::new();
    cluster.submit(0, "create", create);
    cluster.wait_caught_up(COPY, "the copy");
    cluster.cut(COPY);
    for sequence in 0..3 * FILL {
        cluster.append_large(0, sequence);
    }
    cluster.enter(1, 0, 1);
    assert!(cluster.run_until(|nodes| leader(nodes) == Some(1)));
    cluster.wait_caught_up(0, "the other copy");
    cluster.steps(500);
    cluster.come_back(0);
    cluster.leave_free(SMALL);
    // It may take the copy a few attempts to run out of room.
    let waits = cluster.pass(1_000, |cluster| cluster.waits_for_room(COPY));
    assert!(waits, "{:#?}", cluster.statuses());

    // The copy hears its leader, but finds no room until that has retired.
    cluster.controller.limit_space(None);
    cluster.cut(COPY);
    cluster.retire_full(1, 3 * FILL, &[0, 1]);
    cluster.come_back(1);
    cluster.transport.sent = Some(Vec::new());
    let caught_up = cluster.pass(6_000, |cluster| has_caught_up(&cluster.nodes, COPY));
    assert!(caught_up, "{:#?}", cluster.statuses());
    let sent = cluster.transport.sent.take().unwrap();
    assert!(sent.iter().any(|(_, kind)| *kind == Opcode::SnapshotChunk));
    cluster.steps(1);
    assert!(!cluster.waits_for_room(COPY));
    cluster.rely_on_copy(4 * FILL);
    cluster.finish();
}

/// The leader is gone while all of them write, and roll their segments. Then
/// the device fills up.
fn fill_while_writing(free: usize, stride: usize) {
    for steps in (0..400).step_by(stride) {
        let mut cluster = Cluster::with(ActorSettings {
            retention_interval: None,
            ..Cluster::settings()
        });
        cluster.submit(0, "create", create);
        for sequence in 0..FILL - 1 {
            cluster.append_large(0, sequence);
        }
        // The next one needs another segment.
        let mut next = FILL - 1;
        while segments(&cluster, 0).count() < 3 {
            cluster.append_large(0, next);
            next += 1;
        }
        cluster.steps(steps);
        cluster.stop(0, Stop::Disconnected);
        cluster.leave_free(free);
        cluster.now += Duration::from_secs(3);
        cluster.pass(300, |_| false);
        cluster.controller.limit_space(None);
        let elected = cluster.pass(6_000, |cluster| {
            cluster.leader().is_some_and(|leader| leader != 0)
        });
        assert!(elected, "after {steps} steps: {:#?}", cluster.statuses());
        let leader = cluster.leader().unwrap();
        cluster.append(leader, next);
        cluster.finish();
    }
}

#[test]
fn brokers_that_write_when_the_device_fills_up_elect_later() {
    fill_while_writing(0, MEDIUM);
    fill_while_writing(SMALL, MEDIUM);
}

mod stress {
    use super::*;

    #[test]
    fn brokers_that_write_when_the_device_fills_up_at_any_moment_elect_later() {
        fill_while_writing(0, FINE);
        fill_while_writing(SMALL, FINE);
    }

    #[test]
    fn a_copy_without_room_for_a_segment_installs_at_any_moment() {
        fill_at_every_moment(led_by_another, SMALL, FINE);
    }

    #[test]
    fn a_copy_without_any_room_installs_at_any_moment() {
        fill_at_every_moment(led_by_another, 0, FINE);
    }

    #[test]
    fn a_needed_vote_without_room_for_a_segment_comes_at_any_moment() {
        fill_at_every_moment(led_by_nobody, SMALL, FINE);
    }

    #[test]
    fn a_needed_vote_without_any_room_comes_at_any_moment() {
        fill_at_every_moment(led_by_nobody, 0, FINE);
    }

    #[test]
    fn a_leader_without_room_for_a_segment_goes_on_at_any_moment() {
        fill_at_every_moment(led_by_the_copy, SMALL, FINE);
    }

    #[test]
    fn a_leader_without_any_room_goes_on_at_any_moment() {
        fill_at_every_moment(led_by_the_copy, 0, FINE);
    }
}
