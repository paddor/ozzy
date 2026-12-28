//! A copy without a vote recovers on a device that has no room for a second
//! log. It keeps its old files, takes no space from others while it waits,
//! and goes on by itself.

use super::asking_voter::FILL;
use super::catching_up::{COPY, NEXT, left_behind};
use super::donor_memory::{GOES_ON, logged};
use super::retired_base::{create, segments};
use super::*;
use crate::replica_actor::CheckpointWait;
use std::cell::Cell;

/// What the limits of these copies keep free: a checkpoint and a segment.
pub(super) const RESERVE: usize = 256 * 1024 + SEGMENT;
pub(super) const SEGMENT: usize = 32768;

const NO_ROOM: &str = "no room on the device";

impl Cluster {
    fn used(&self) -> usize {
        self.controller.image().used_space()
    }

    /// Whether the copy waits for room before it has recovered.
    fn lacks_room(&mut self) -> bool {
        let settled = self.pass_until(|nodes| {
            let waits = nodes[COPY].status().checkpoint_wait;
            waits == Some(CheckpointWait::Room) || matches!(nodes[COPY], Node::Normal(_))
        });
        assert!(settled, "{:#?}", self.statuses());
        matches!(self.nodes[COPY], Node::Recovering(_))
    }

    /// Let `seconds` pass. The others keep their view.
    fn hold(&mut self, seconds: u64) {
        let end = self.now + Duration::from_secs(seconds);
        while self.now < end {
            self.pass_until(|_| true);
            for leading in [0, 1] {
                assert_eq!(self.status(leading).scope.view, 0);
            }
        }
    }

    /// How many parts of a log or an image were sent since this was asked last.
    pub(super) fn copied(&mut self) -> usize {
        let sent = self.transport.sent.replace(Vec::new()).unwrap_or_default();
        let part =
            |(_, kind): &&(usize, Opcode)| matches!(kind, Opcode::Ops | Opcode::SnapshotChunk);
        sent.iter().filter(part).count()
    }

    /// Wait until the copy has recovered and has all that the others have.
    /// It may pause for up to 20 seconds first. It joins with an election.
    fn recovers(&mut self) {
        for _ in 0..3 {
            if self.pass_until(|nodes| matches!(nodes[COPY], Node::Normal(_))) {
                break;
            }
        }
        self.catch_up(1, "there is room");
        assert_eq!(self.status(COPY).checkpoint_wait, None);
    }
}

/// Three brokers whose copies have the whole history.
fn whole_history() -> Cluster {
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::new();
    cluster.submit(0, "create", create);
    for sequence in 0..NEXT {
        cluster.append_large(0, sequence);
    }
    cluster.wait_caught_up(COPY, "the copy");
    cluster
}

/// As [`left_behind`], with links for the copy again.
fn retired_history() -> Cluster {
    let mut cluster = left_behind();
    cluster.come_back(0);
    cluster
}

/// How many steps apart the moments are, in the `stress` tests and in others.
const FINE: usize = 25;
const COARSE: usize = 65;

/// Have the space end at moments `stride` steps apart of a recovery from
/// `prepare`. The copy has to wait for room more than `least` times.
fn run_out_at_moments(prepare: fn() -> Cluster, stride: usize, least: u32) {
    let (short, selected) = (Cell::new(0), Cell::new(0));
    for steps in (0..).step_by(stride) {
        let mut cluster = prepare();
        // The others have nothing left to write, for the device is theirs
        // too.
        cluster.steps(500);
        let old = Vec::from_iter(segments(&cluster, COPY));
        let used = cluster.used();
        cluster.quarantine(COPY);
        cluster.steps(steps);
        if matches!(cluster.nodes[COPY], Node::Normal(_)) {
            cluster.finish();
            assert!(steps > 100, "{steps}");
            break;
        }
        let full = cluster.used();
        cluster.controller.limit_space(Some(full));
        if cluster.lacks_room() {
            short.set(short.get() + 1);
            cluster.hold(3);
            // Old files stay for inspection. Of the attempt an empty log
            // stays at most, which the next one takes.
            let kept = Vec::from_iter(segments(&cluster, COPY));
            assert!(kept.starts_with(&old), "{old:?} {kept:?}");
            if kept.len() > old.len() + 1 {
                // The new log was selected already, and only the small
                // file that gives the vote back found no room.
                selected.set(selected.get() + 1);
            } else {
                assert!(cluster.used() < used + 2 * SEGMENT, "after {steps} steps");
            }
        }
        cluster.controller.limit_space(None);
        cluster.recovers();
        cluster.rely_on_copy(NEXT);
        cluster.finish();
    }
    assert!(short.get() > least, "{short:?}");
    assert!(selected.get() < 8, "{selected:?}");
}

#[test]
fn a_recovery_without_room_goes_on_once_there_is_some() {
    run_out_at_moments(whole_history, COARSE, 1);
}

#[test]
fn a_recovery_from_a_checkpoint_without_room_goes_on_once_there_is_some() {
    run_out_at_moments(retired_history, COARSE, 1);
}

/// The device takes the beginning of the log and not all of it. The copy
/// copies that part once, and not again and again.
#[test]
fn a_log_that_did_not_fit_is_not_copied_again_before_there_is_room() {
    let mut cluster = whole_history();
    for sequence in NEXT..NEXT + 3 * FILL {
        cluster.append_large(0, sequence);
    }
    cluster.steps(500);
    cluster.quarantine(COPY);
    let used = cluster.used();
    let room = RESERVE + 4 * SEGMENT;
    cluster.controller.limit_space(Some(used + room));
    cluster.copied();
    assert!(cluster.lacks_room());
    assert!(cluster.copied() > 0);
    cluster.hold(70);
    assert_eq!(cluster.copied(), 0);
    let status = cluster.status(COPY);
    assert_eq!(status.checkpoint_wait, Some(CheckpointWait::Room));
    assert_eq!((logged(NO_ROOM), logged(GOES_ON)), (1, 0));
    // The others kept what they need to go on.
    for sequence in NEXT + 3 * FILL..NEXT + 4 * FILL {
        cluster.append_large(0, sequence);
    }

    cluster.controller.limit_space(None);
    cluster.recovers();
    assert_eq!((logged(NO_ROOM), logged(GOES_ON)), (1, 1));
    cluster.rely_on_copy(NEXT + 4 * FILL);
    cluster.finish();
}

/// The others may retire history meanwhile. Then the rest may fit.
#[test]
fn a_shorter_log_begins_again_without_more_room() {
    let mut cluster = whole_history();
    for sequence in NEXT..NEXT + 3 * FILL {
        cluster.append_large(0, sequence);
    }
    cluster.steps(500);
    cluster.quarantine(COPY);
    let used = cluster.used();
    let room = RESERVE + 4 * SEGMENT;
    cluster.controller.limit_space(Some(used + room));
    assert!(cluster.lacks_room());
    for sequence in NEXT + 3 * FILL..NEXT + 4 * FILL {
        cluster.append_large(0, sequence);
    }
    CLOCK.with(|clock| clock.set(clock.get() + 10_000));
    assert!(matches!(cluster.nodes[COPY], Node::Recovering(_)));
    cluster.recovers();
    cluster.controller.limit_space(None);
    cluster.rely_on_copy(NEXT + 4 * FILL);
    cluster.finish();
}

mod stress {
    use super::*;

    #[test]
    fn a_recovery_without_room_at_any_moment_goes_on_once_there_is_some() {
        run_out_at_moments(whole_history, FINE, 5);
    }

    #[test]
    fn a_recovery_from_a_checkpoint_without_room_at_any_moment_goes_on() {
        run_out_at_moments(retired_history, FINE, 5);
    }
}
