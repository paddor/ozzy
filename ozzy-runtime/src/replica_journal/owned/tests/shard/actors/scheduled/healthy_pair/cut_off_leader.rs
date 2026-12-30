//! A leader that loses its links goes on taking records that nobody confirms.
//! It comes back when the others have retired the history it left them at, and
//! finds only one of them.

use super::asking_voter::FILL;
use super::retired_base::create;
use super::*;

/// Broker time in which the two elect a leader and it serves. The follower has
/// to miss its earlier leader first.
const ELECTION: Duration = Duration::from_secs(4);

/// Nothing in either log tells whether one continues the other. They serve
/// without the third copy, whichever of them leads their next view.
#[test]
fn a_leader_that_took_records_alone_and_one_other_copy_elect() {
    for own in [0, 1, 8] {
        for leads in [false, true] {
            two_copies_elect(own, leads);
        }
    }
}

/// The leader took `own` records alone. It `leads` the first view that the two
/// copies choose, or the second.
fn two_copies_elect(own: u8, leads: bool) {
    let context = format!("{own} records of its own, leads={leads}");
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::new();
    cluster.submit(0, &context, create);
    for follower in [1, 2] {
        cluster.wait_caught_up(follower, &context);
    }
    cluster.cut(0);
    let end = cluster.status(0).normal.unwrap().accepted.op.0 + u64::from(own);
    let alone = cluster.take_alone(0, own);
    let took = cluster.run_until(|nodes| {
        let normal = nodes[0].status().normal;
        normal.is_some_and(|normal| normal.accepted.op.0 == end)
    });
    assert!(took, "{context}: {:#?}", cluster.statuses());

    cluster.now += Duration::from_secs(3);
    let mut led = 1;
    if leads {
        cluster.wait_led_by(1, &context);
        // A leader that crashed asks for the next view.
        cluster.reopen(1, LinkSessionId::from_bytes([120; 16]), |_| None);
        cluster.disconnect(0, 1);
        cluster.disconnect(1, 0);
        led = 2;
    }
    cluster.wait_led_by(led, &context);
    let other = 3 - led;
    cluster.retire_full(led, 0, &[led, other]);
    cluster.wait_caught_up(other, &context);

    cluster.stop(led, Stop::Disconnected);
    cluster.join(0, other, LinkSessionId::from_bytes([121; 16]));
    let limit = cluster.now + ELECTION;
    cluster.wait_led_by(other, &context);
    assert!(
        cluster.now < limit,
        "{context}: took until {:?}",
        cluster.now
    );
    // Its next view, or the one after the old leader's.
    let view = if leads { 4 } else { 2 };
    assert_eq!(cluster.status(other).scope.view, view, "{context}");
    cluster.append(other, FILL);
    cluster.wait_caught_up(0, &context);
    drop(alone);
    cluster.finish();
}

/// A process that dies closes its connections, so the others need not wait
/// until its silence is too long. One that hangs keeps them.
#[test]
fn a_leader_that_crashed_is_replaced_sooner_than_a_silent_one() {
    let timeout = timing().primary_timeout;
    let replaced_after = |stop| {
        CLOCK.with(|clock| clock.set(1_000));
        let context = format!("{stop:?}");
        let mut cluster = Cluster::new();
        cluster.submit(0, &context, create);
        for follower in [1, 2] {
            cluster.wait_caught_up(follower, &context);
        }
        cluster.stop(0, stop);
        let before = cluster.now;
        cluster.wait_led_by(1, &context);
        cluster.now.saturating_sub(before)
    };
    let silent = replaced_after(Stop::Silent);
    assert!(silent > timeout * 9 / 10, "{silent:?}");
    let crashed = replaced_after(Stop::Disconnected);
    assert!(crashed < timeout / 2, "{crashed:?}");
}

impl Cluster {
    fn wait_led_by(&mut self, broker: usize, context: &str) {
        let led = self.run_until(|nodes| leader(nodes) == Some(broker));
        assert!(led, "{context}: {:#?}", self.statuses());
    }

    /// Give `leader` records that nobody can confirm.
    pub(super) fn take_alone(&mut self, leader: usize, count: u8) -> Option<PendingProposal> {
        if count == 0 {
            return None;
        }
        let mut buffer = self
            .normal(leader)
            .lease_proposal_buffer_with_limits(pipeline())
            .unwrap();
        for id in 0..count {
            let kind = ozzy_journal::operation::OperationKind::Barrier;
            buffer.push(kind, &[200 + id; 16]).unwrap();
        }
        Some(self.lanes[leader].try_submit(buffer).unwrap())
    }
}
