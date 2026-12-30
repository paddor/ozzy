//! A voter that fell behind what its primary retained takes the primary's
//! checkpoint and log, whatever else happens meanwhile.

use super::asking_voter::FILL;
use super::retired_base::{create, oldest_segment, open_producer};
use super::*;
use ozzy_replication::wire::{self, Control};
use ozzy_replication::{Scope, StartViewChange};
use std::collections::BTreeSet;

/// The copy that is behind.
pub(super) const COPY: usize = 2;

/// What tells how far the copy is.
const PHASES: [Opcode; 4] = [
    Opcode::Recovery,
    Opcode::RecoveryState,
    Opcode::SnapshotChunk,
    Opcode::Ops,
];

/// Steps between two moments at which something happens. The copy needs about
/// 300 to catch up when nothing does.
pub(super) const STRIDE: usize = 10;
/// The same for what takes long enough to have its other moments in the
/// `stress` tests.
pub(super) const COARSE: usize = 25;

pub(super) fn session(number: u8) -> LinkSessionId {
    LinkSessionId::from_bytes([150 + number; 16])
}

/// Three brokers. The last one lost its links after the first records, and
/// the others retired what follows them.
pub(super) fn left_behind() -> Cluster {
    left_behind_with(|_| {}, |_| {})
}

/// As [`left_behind`], but `last` happens before the copy is alone, and `more`
/// after it.
fn left_behind_with(last: impl Fn(&mut Cluster), more: impl Fn(&mut Cluster)) -> Cluster {
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::new();
    cluster.submit(0, "create", create);
    cluster.wait_caught_up(COPY, "the copy");
    last(&mut cluster);
    cluster.cut(COPY);
    more(&mut cluster);
    cluster.retire_full(0, 0, &[0, 1]);
    for sequence in FILL..NEXT {
        cluster.append(0, sequence);
    }
    cluster
}

/// The next record after those of [`left_behind`].
pub(super) const NEXT: u64 = FILL + 1;

impl Cluster {
    /// Link the copy to every broker that runs.
    pub(super) fn come_back(&mut self, number: u8) {
        for peer in 0..COPY {
            if !self.transport.stopped.contains(&peer) {
                self.join(peer, COPY, session(number));
            }
        }
    }

    /// Step in larger parts of time until `done`, for at most 20 seconds.
    pub(super) fn pass_until(&mut self, mut done: impl FnMut(&[Node]) -> bool) -> bool {
        for _ in 0..10_000 {
            self.now += Duration::from_micros(1_900);
            self.steps(1);
            if done(&self.nodes) {
                return true;
            }
        }
        false
    }

    /// Wait until the copy has everything the leader of `view` has.
    pub(super) fn catch_up(&mut self, view: u64, context: &str) {
        let caught_up = self.pass_until(|nodes| has_caught_up(nodes, COPY));
        assert!(caught_up, "{context}: {:#?}", self.statuses());
        assert_eq!(self.status(COPY).scope.view, view, "{context}");
    }

    /// Confirm a record that only the copy can confirm.
    pub(super) fn rely_on_copy(&mut self, sequence: u64) {
        let leader = self.leader().unwrap();
        for other in (0..COPY).filter(|other| *other != leader) {
            if !self.transport.stopped.contains(&other) {
                self.stop(other, Stop::Disconnected);
            }
        }
        self.append(leader, sequence);
    }
}

/// Have `disturb` happen at one moment after another while the copy of
/// `prepare` catches up. It does so all the same, in the view that `disturb`
/// names, and votes. `disturb` also gives the next record.
pub(super) fn at_every_moment(
    prepare: impl Fn() -> Cluster,
    disturb: impl Fn(&mut Cluster) -> (u64, u64),
) {
    at_moments(STRIDE, prepare, disturb);
}

/// As [`at_every_moment`], with the moments `stride` steps apart.
pub(super) fn at_moments(
    stride: usize,
    prepare: impl Fn() -> Cluster,
    disturb: impl Fn(&mut Cluster) -> (u64, u64),
) {
    for steps in moments(stride, prepare()) {
        let context = format!("after {steps} steps");
        let mut cluster = prepare();
        cluster.come_back(0);
        cluster.steps(steps);
        let (view, next) = disturb(&mut cluster);
        cluster.catch_up(view, &context);
        cluster.rely_on_copy(next);
        cluster.finish();
    }
}

/// Every `stride` steps until the copy has caught up, and where each phase
/// begins. Some last for a few steps only.
fn moments(stride: usize, mut cluster: Cluster) -> BTreeSet<u32> {
    cluster.come_back(0);
    cluster.transport.sent = Some(Vec::new());
    let mut begins = [None; PHASES.len()];
    let mut steps = 0;
    while !has_caught_up(&cluster.nodes, COPY) {
        cluster.steps(1);
        steps += 1;
        for (_, kind) in cluster.transport.sent.as_mut().unwrap().drain(..) {
            if let Some(phase) = PHASES.iter().position(|phase| *phase == kind) {
                begins[phase].get_or_insert(steps);
            }
        }
    }
    cluster.finish();
    let begins = begins.map(|begin| begin.expect("the copy goes through every phase"));
    (0..steps).step_by(stride).chain(begins).collect()
}

/// Without a third broker the primary confirms nothing until the copy is
/// back, and nobody could offer it a recovery.
fn left_behind_in_a_pair() -> Cluster {
    let mut cluster = left_behind();
    cluster.stop(1, Stop::Disconnected);
    cluster
}

#[test]
fn a_link_that_breaks_and_comes_back_leaves_the_pair_its_view() {
    at_every_moment(left_behind_in_a_pair, |cluster| {
        cluster.cut(COPY);
        cluster.steps(50);
        cluster.come_back(1);
        // Nothing tells the copy that its primary forgot it, so it asks at once.
        let end = cluster.now + Duration::from_millis(200);
        cluster.run_until(|nodes| has_caught_up(nodes, COPY));
        assert!(cluster.now < end, "{:?}", cluster.now);
        (0, NEXT)
    });
}

/// The copy needs what comes after the offer as well.
#[test]
fn a_primary_that_goes_on_meanwhile_brings_the_copy_up_to_date() {
    at_every_moment(left_behind, |cluster| {
        cluster.append(0, NEXT);
        cluster.append(0, NEXT + 1);
        (0, NEXT + 2)
    });
}

fn retire_more(stride: usize) {
    at_moments(stride, left_behind, |cluster| {
        cluster.cut(COPY);
        cluster.retire_full(0, NEXT, &[0, 1]);
        cluster.come_back(1);
        (0, NEXT + FILL)
    });
}

#[test]
fn a_primary_that_retires_more_offers_what_it_still_has() {
    retire_more(COARSE);
}

#[test]
fn a_primary_that_restarts_offers_its_checkpoint_again() {
    at_every_moment(left_behind, |cluster| {
        // It may be about to write an operation of its own.
        assert!(cluster.run_until(|nodes| {
            let journal = nodes[0].status().normal.unwrap().journal;
            journal.durable == journal.accepted
        }));
        cluster.reopen(0, session(1), |stop| {
            Some(stop.expect("a leader whose log is durable stops cleanly"))
        });
        (0, NEXT)
    });
}

/// Two brokers whose newer copy retired what the older one has cannot elect
/// before the third is back. The copy keeps its vote until then.
#[test]
fn a_primary_that_is_gone_leaves_the_copy_its_vote_for_the_next_one() {
    at_every_moment(left_behind, |cluster| {
        cluster.stop(0, Stop::Disconnected);
        let votes = cluster.pass_until(|nodes| nodes[COPY].status().scope.view == 1);
        assert!(votes, "{:#?}", cluster.statuses());
        cluster.steps(500);
        cluster.transport.stopped.clear();
        cluster.reopen(0, session(1), |_| None);
        (1, NEXT)
    });
}

/// The copy starts over with what it kept of its own log.
#[test]
fn a_copy_that_stops_on_the_way_catches_up_once_it_runs_again() {
    at_every_moment(left_behind, |cluster| {
        cluster.reopen(COPY, session(1), |_| None);
        (0, NEXT)
    });
}

#[test]
fn a_copy_that_crashes_on_the_way_catches_up_once_it_runs_again() {
    at_every_moment(left_behind, |cluster| {
        cluster.crash(COPY, session(1));
        (0, NEXT)
    });
}

/// The others are in view 1, which the copy has yet to install. They retired
/// what it needs for that as well.
fn left_behind_by_a_view() -> Cluster {
    let mut cluster = left_behind();
    let scope = cluster.status(1).scope;
    let next = Control::StartViewChange(StartViewChange {
        scope: Scope { view: 1, ..scope },
    });
    cluster.tell(0, 1, |sender, session, metadata| {
        wire::encode_control(sender, session, next, metadata).unwrap()
    });
    let elected = cluster.run_until(|nodes| leader(nodes) == Some(1));
    assert!(elected, "{:#?}", cluster.statuses());
    cluster.wait_caught_up(0, "the other copy");
    cluster
}

#[test]
fn a_copy_that_installs_a_view_takes_the_checkpoint_of_that_view() {
    at_every_moment(left_behind_by_a_view, |cluster| {
        cluster.cut(COPY);
        cluster.steps(50);
        cluster.come_back(1);
        (1, NEXT)
    });
}

/// The copy depends on an answer that takes longer than any timeout. It hears
/// its primary all the same. With its vote the pair would leave the view, for
/// one that the copy leads and cannot install.
#[test]
fn a_copy_that_waits_for_an_offer_does_not_vote_against_the_view() {
    let mut cluster = left_behind_by_a_view();
    cluster.stop(0, Stop::Disconnected);
    let mut unconfirmed = Box::pin(cluster.send(1, NEXT));
    cluster.transport.drops = Some(Opcode::RecoveryState);
    cluster.transport.sent = Some(Vec::new());
    cluster.come_back(0);
    let end = cluster.now + Duration::from_secs(20);
    while cluster.now < end {
        cluster.pass_until(|_| true);
        assert_eq!(cluster.status(COPY).scope.view, 1, "{:?}", cluster.now);
    }
    let sent = cluster.transport.sent.take().unwrap();
    let copy = |kind| sent.iter().filter(|sent| **sent == (COPY, kind)).count();
    assert_eq!(copy(Opcode::ExitView), 0);
    // Nor does it ask again and again for history that it knows is gone.
    assert!(copy(Opcode::FetchOps) < 5, "{}", copy(Opcode::FetchOps));

    cluster.transport.drops = None;
    cluster.catch_up(1, "the offer arrives");
    assert!(cluster.pass_until(|_| match poll(unconfirmed.as_mut()) {
        Poll::Ready(reply) => {
            let outcome = reply.unwrap().outcome;
            assert!(matches!(outcome, ProposalOutcome::Committed { .. }));
            true
        }
        Poll::Pending => false,
    }));
    cluster.finish();
}

#[test]
fn a_view_change_ends_the_attempt_and_the_next_primary_offers_again() {
    at_every_moment(left_behind, |cluster| {
        let scope = cluster.status(1).scope;
        let scope = Scope { view: 1, ..scope };
        let next = Control::StartViewChange(StartViewChange { scope });
        cluster.tell(1, COPY, |sender, session, metadata| {
            wire::encode_control(sender, session, next, metadata).unwrap()
        });
        (1, NEXT)
    });
}

#[test]
fn any_message_can_get_lost() {
    for arrive in (0..).step_by(2) {
        let mut cluster = left_behind_in_a_pair();
        cluster.come_back(0);
        cluster.transport.loses = Some(arrive);
        cluster.catch_up(0, &format!("the message after {arrive} is lost"));
        let whole = cluster.transport.loses.is_some();
        cluster.transport.loses = None;
        cluster.rely_on_copy(NEXT);
        cluster.finish();
        if whole {
            assert!(arrive > 60, "{arrive}");
            return;
        }
    }
}

/// A copy with nothing but its own part of a request may use an answer. The
/// journal of the copy would stop for a range that comes twice.
#[test]
fn messages_that_arrive_twice_change_nothing() {
    let mut cluster = left_behind();
    cluster.transport.repeats = true;
    cluster.come_back(0);
    cluster.catch_up(0, "everything comes twice");
    cluster.rely_on_copy(NEXT);
    cluster.finish();
}

/// The old log goes while the view stays, and so does what the primary kept
/// for the copy: all three retire on.
#[test]
fn nothing_is_kept_for_a_copy_that_caught_up() {
    let mut cluster = left_behind();
    let old = oldest_segment(&cluster, COPY);
    cluster.come_back(0);
    cluster.catch_up(0, "nothing happens");
    assert!(cluster.run_until_oldest(COPY, |oldest| oldest > old));
    cluster.retire_full(0, NEXT, &[0, 1, 2]);
    for status in cluster.statuses() {
        assert_eq!(status.scope.view, 0);
    }
    cluster.finish();
}

/// The primary stopped with a record that nobody confirmed, and starts again.
/// It asks the copy for the log's end, and the copy lacks what comes before.
#[test]
fn a_copy_that_a_resumed_primary_needs_catches_up() {
    let mut cluster = left_behind_in_a_pair();
    cluster.transport.mute = Some(0);
    let _unconfirmed = cluster.send(0, NEXT);
    cluster.steps(100);
    cluster.transport.mute = None;
    let end = cluster.status(0).normal.unwrap();
    assert!(end.committed.op < end.accepted.op, "{end:?}");
    cluster.reopen(0, session(0), |stop| stop);
    cluster.come_back(1);
    cluster.catch_up(0, "the primary waits for its first backup");
    let normal = cluster.status(COPY).normal.unwrap();
    assert_eq!(normal.committed, end.accepted);
    cluster.finish();
}

/// An offer that starts where the copy's log ends. The copy got the last record
/// of that log, but never heard that it is confirmed.
#[test]
fn an_offer_that_the_copy_has_reached_is_dropped() {
    let last = |cluster: &mut Cluster| {
        let mut buffer = cluster.buffers[0].take().unwrap();
        buffer.clear();
        open_producer(&mut buffer, 14);
        let mut pending = Box::pin(cluster.lanes[0].try_submit(buffer).unwrap());
        assert!(cluster.run_until(|nodes| {
            let log = nodes[COPY].status().normal.unwrap();
            log.committed.op < log.accepted.op
        }));
        cluster.cut(COPY);
        let mut reply = None;
        cluster.run_until(|_| {
            if let Poll::Ready(confirmed) = poll(pending.as_mut()) {
                reply = Some(confirmed.unwrap());
            }
            reply.is_some()
        });
        cluster.buffers[0] = Some(reply.unwrap().buffer);
    };
    let mut cluster = left_behind_with(last, |_| {});
    let reached = cluster.status(COPY).normal.unwrap().accepted;
    cluster.transport.forge = Some(Box::new(move |offer| {
        let log = offer.primary.as_mut().unwrap();
        log.checkpoint.as_mut().unwrap().predecessor = reached;
    }));
    // Nor does it hear of any other operation that the primary confirmed. All
    // that keeps it in the view is that the primary told it to ask.
    cluster.transport.drops = Some(Opcode::Commit);
    cluster.transport.sent = Some(Vec::new());
    cluster.come_back(0);
    let end = cluster.now + Duration::from_millis(1_500);
    while cluster.now < end {
        cluster.steps(1);
        let normal = cluster.status(COPY).normal.expect("it stopped");
        assert_eq!(normal.accepted, reached);
    }
    let sent = cluster.transport.sent.take().unwrap();
    assert!(!sent.contains(&(COPY, Opcode::ExitView)));
    let offers = sent
        .iter()
        .filter(|(_, kind)| *kind == Opcode::RecoveryState);
    let offers = offers.count();
    assert!((50..150).contains(&offers), "{offers}");

    cluster.transport.forge = None;
    cluster.transport.drops = None;
    cluster.catch_up(0, "the next offer");
    cluster.rely_on_copy(NEXT);
    cluster.finish();
}

/// A checkpoint with more bytes than the offer says. The copy takes no part of
/// it that it did not ask for, and asks for another offer.
#[test]
fn a_checkpoint_longer_than_its_offer_ends_only_the_attempt() {
    let mut cluster = left_behind();
    cluster.transport.forge = Some(Box::new(|offer| {
        let log = offer.primary.as_mut().unwrap();
        log.checkpoint.as_mut().unwrap().state_bytes -= 1;
    }));
    cluster.transport.sent = Some(Vec::new());
    cluster.come_back(0);
    // It takes parts of the checkpoint, and is then sent another offer.
    let offered_again = |cluster: &Cluster| {
        let sent = cluster.transport.sent.as_ref().unwrap();
        let mut parts = sent.iter().enumerate();
        let second = parts
            .by_ref()
            .filter(|(_, sent)| **sent == (0, Opcode::SnapshotChunk))
            .nth(1);
        second.is_some_and(|(second, _)| sent[second..].contains(&(0, Opcode::RecoveryState)))
    };
    while !offered_again(&cluster) {
        assert!(cluster.now < Duration::from_secs(10));
        cluster.pass_until(|_| true);
    }

    cluster.transport.forge = None;
    cluster.catch_up(0, "the next offer");
    cluster.rely_on_copy(NEXT);
    cluster.finish();
}

/// A state of several thousand bytes comes in ranges, one after another.
#[test]
fn a_large_checkpoint_comes_in_ranges() {
    let producers = |cluster: &mut Cluster| {
        for batch in 0..24 {
            cluster.submit(0, &format!("batch {batch}"), |buffer| {
                for producer in 0..4 {
                    open_producer(buffer, 100 + batch * 4 + producer);
                }
            });
        }
    };
    let mut cluster = left_behind_with(|_| {}, producers);
    cluster.transport.sent = Some(Vec::new());
    cluster.come_back(0);
    cluster.catch_up(0, "many producers");
    let sent = cluster.transport.sent.take().unwrap();
    let ranges = (sent.iter()).filter(|(_, kind)| *kind == Opcode::SnapshotChunk);
    assert!(ranges.count() > 2);
    cluster.rely_on_copy(NEXT);
    cluster.finish();
}

mod stress {
    use super::*;

    #[test]
    fn a_primary_that_retires_more_at_any_moment_offers_what_it_still_has() {
        retire_more(STRIDE);
    }
}
