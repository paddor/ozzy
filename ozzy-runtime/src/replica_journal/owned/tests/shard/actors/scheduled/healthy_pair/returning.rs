//! A copy that comes back asks nobody before it takes its role again. One that
//! fell behind what the others retired is told so in that role, and takes the
//! checkpoint of its primary without giving up its vote.

use super::super::super::super::proposal::request;
use super::retired_base::{create, oldest_segment};
use super::*;

/// How the copy left, and what the others did meanwhile.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Left {
    /// It followed a leader that still leads.
    Follower,
    /// It followed a leader that restarted since, which moved the view.
    FollowerOfEarlierView,
    /// It led, and the others elected another leader.
    Leader,
    /// It voted for the view the others are in, but never installed it.
    Voter,
    /// It promised to lead the next view, and nobody heard. The others stayed
    /// in the view they had.
    LonePromise,
}

impl Left {
    const fn copy(self) -> usize {
        match self {
            Self::Leader => 0,
            Self::LonePromise => 1,
            Self::Follower | Self::FollowerOfEarlierView | Self::Voter => 2,
        }
    }

    /// The view the others are in when the copy comes back.
    const fn view(self) -> u64 {
        match self {
            Self::Follower | Self::LonePromise => 0,
            Self::FollowerOfEarlierView | Self::Leader | Self::Voter => 1,
        }
    }

    /// The view the copy comes back in.
    const fn promised(self) -> u64 {
        match self {
            Self::Follower | Self::FollowerOfEarlierView => 0,
            Self::Leader | Self::Voter | Self::LonePromise => 1,
        }
    }
}

/// Links of the brokers after one of them changed.
fn session(number: u8) -> LinkSessionId {
    LinkSessionId::from_bytes([120 + number; 16])
}

#[test]
fn a_follower_rejoins_its_view_at_once_while_another_broker_is_gone() {
    let context = "one broker is gone";
    let mut cluster = Cluster::new();
    cluster.propose(0, 1, context);
    cluster.wait_caught_up(2, context);
    cluster.stop(1, Stop::Disconnected);
    cluster.reopen(2, session(0), |stop| stop);
    let end = cluster.now + Duration::from_millis(100);
    assert!(cluster.run_until(|nodes| nodes[2].status().application_ready));
    assert!(cluster.now < end, "it waited until {:?}", cluster.now);
    assert_eq!(cluster.status(2).scope.view, 0);
    cluster.propose(0, 2, context);
    cluster.close();
}

#[test]
fn a_copy_that_comes_back_behind_retired_history_catches_up_in_the_view() {
    come_back_behind(Left::Follower, false);
    come_back_behind(Left::FollowerOfEarlierView, false);
    for left in [
        Left::Follower,
        Left::FollowerOfEarlierView,
        Left::Leader,
        Left::Voter,
        Left::LonePromise,
    ] {
        come_back_behind(left, true);
    }
}

/// With `stored`, the copy has the first operations of the partition.
/// Otherwise it left before there were any.
fn come_back_behind(left: Left, stored: bool) {
    let context = format!("{left:?} stored={stored}");
    CLOCK.with(|clock| clock.set(1_000));
    let mut cluster = Cluster::new();
    let copy = left.copy();
    if stored {
        cluster.submit(0, &context, create);
        cluster.wait_caught_up(1, &context);
        cluster.wait_caught_up(2, &context);
    }
    cluster.leave(copy, left);
    let leads = cluster.run_until(|nodes| {
        leader(nodes).is_some_and(|leader| {
            leader != copy && nodes[leader].status().scope.view == left.view()
        })
    });
    assert!(leads, "{context}: {:#?}", cluster.statuses());
    let leader = cluster.leader().unwrap();
    if !stored {
        cluster.submit(leader, &context, create);
    }
    cluster.submit(leader, &context, |buffer| {
        buffer.prepare_append(request(12, 0, 1)).unwrap();
    });
    cluster.retire(leader);

    cluster.transport.stopped.clear();
    cluster.reopen(copy, session(1), |_| None);
    assert_eq!(
        cluster.status(copy).scope.view,
        left.promised(),
        "{context}"
    );
    let old = oldest_segment(&cluster, copy);
    if left == Left::LonePromise {
        // Nobody can offer a checkpoint to the copy that leads the view.
        cluster.recover(copy, &context);
    } else {
        let caught_up = cluster.run_until(|nodes| {
            let Node::Normal(actor) = &nodes[copy] else {
                panic!("{context}: the copy recovers");
            };
            assert!(!actor.needs_checkpoint_recovery(), "{context}: it gave up");
            has_caught_up(nodes, copy)
        });
        assert!(caught_up, "{context}: {:#?}", cluster.statuses());
        // The log it had goes without another election, whatever pinned it.
        let gone = cluster.run_until_oldest(copy, |oldest| oldest > old);
        assert!(gone, "{context}: {old:?} stays");
        let view = left.view().max(left.promised());
        for status in cluster.statuses() {
            assert_eq!(status.scope.view, view, "{context}");
        }
        // It reports the log it has now when the view ends.
        cluster.stop(leader, Stop::Disconnected);
        cluster.now += Duration::from_secs(3);
        let elected = cluster.run_until(|nodes| {
            let leader = super::leader(nodes).map(|leader| nodes[leader].status());
            leader.is_some_and(|status| status.scope.view > view)
        });
        assert!(elected, "{context}: {:#?}", cluster.statuses());
    }
    CLOCK.with(|clock| clock.set(123));
    cluster.close();
}

impl Cluster {
    /// Let `copy` recover from both others once it gave its vote up.
    fn recover(&mut self, copy: usize, context: &str) {
        let gave_up = self.run_until(|nodes| {
            matches!(&nodes[copy], Node::Normal(actor) if actor.needs_checkpoint_recovery())
        });
        assert!(gave_up, "{context}: {:#?}", self.statuses());
        self.quarantine(copy);
        let recovered = self.run_until(|nodes| matches!(nodes[copy], Node::Normal(_)));
        assert!(recovered, "{context}: {:#?}", self.statuses());
        self.wait_caught_up(copy, context);
    }

    /// Let `copy` go as `left` says. The others can then form their view.
    fn leave(&mut self, copy: usize, left: Left) {
        match left {
            Left::Follower => self.stop(copy, Stop::Disconnected),
            Left::FollowerOfEarlierView => {
                self.stop(copy, Stop::Disconnected);
                // A leader that crashed asks for the next view.
                self.reopen(0, session(0), |_| None);
                self.disconnect(copy, 0);
                self.disconnect(0, copy);
            }
            Left::Leader => {
                self.stop(copy, Stop::Disconnected);
                self.now += Duration::from_secs(3);
            }
            Left::Voter => {
                self.cut(0);
                self.now += Duration::from_secs(3);
                // The next leader installs with this vote.
                let elected = self.run_until(|nodes| nodes[1].status().normal.is_some());
                assert!(elected, "{:#?}", self.statuses());
                assert_eq!(self.status(copy).normal, None, "it installed the view");
                self.stop(copy, Stop::Disconnected);
                self.join(0, 1, session(0));
            }
            Left::LonePromise => {
                self.cut(0);
                self.transport.mute = Some(copy);
                self.now += Duration::from_secs(3);
                let promises = self.run_until(|nodes| nodes[copy].status().scope.view == 1);
                assert!(promises, "{:#?}", self.statuses());
                // The promise reaches its disk.
                self.steps(100);
                assert_eq!(self.status(2).scope.view, 0, "another copy heard");
                self.stop(copy, Stop::Disconnected);
                self.transport.mute = None;
                self.join(0, 2, session(0));
            }
        }
    }
}
