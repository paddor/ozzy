//! Elections in which no log leads from what the returning copy holds to the
//! others' boundary. Nobody can prove its commit, and it cannot install the
//! later log itself, so it leaves its view to the copy that has that log.

use super::*;

/// The view in which the first copy leads the others, whichever of the two
/// views the returning copy came back to.
const SERVED: u64 = 6;

/// Logs that end before the boundary, and logs that left the lineage before
/// it. The latter end before it, at it, and past the later log.
const UNPROVEN: [Tail; 5] = [
    Tail { shared: 1, own: 0 },
    Tail { shared: 2, own: 0 },
    Tail { shared: 1, own: 1 },
    Tail { shared: 2, own: 1 },
    Tail { shared: 2, own: 4 },
];

/// Whether all `actors` serve the same log, which holds `accepted`.
fn agree(actors: &[Scheduled], installed_view: u64, accepted: Prefix) -> bool {
    let status = actors[0].status();
    let Some(applied) = status.normal.map(|normal| normal.applied) else {
        return false;
    };
    applied.op >= accepted.op
        && actors.iter().all(|actor| {
            actor.status().scope == status.scope && serves(actor, installed_view, applied)
        })
}

/// The returning copy gave the view it led to another.
fn yielded(actors: &[Scheduled]) -> bool {
    actors[RETURNED].status().scope.view == SERVED
}

impl Retired {
    /// Let `actors` go on until all of them serve the same log.
    fn serve(&mut self, limit: Duration, actors: &mut [Scheduled], view: u64, context: &str) {
        let accepted = self.accepted;
        let served = self.run_until(limit, actors, |actors| agree(actors, view, accepted));
        assert!(served, "{context}: {:#?}", statuses(actors));
    }

    /// The first two copies, up to the moment at which the returning one
    /// yields.
    fn yielding(&mut self, context: &str) -> Vec<Scheduled> {
        let mut actors = vec![self.open(0), self.open(RETURNED)];
        let gave_way = self.run_until(QUIET, &mut actors, yielded);
        assert!(gave_way, "{context}: {:#?}", statuses(&actors));
        assert!(!agree(&actors, REMOTE_SOURCE, self.accepted), "{context}");
        actors
    }

    /// End copy `index` of the first two in the middle of what it does, and
    /// start it again.
    fn crash(&mut self, actors: &mut Vec<Scheduled>, index: usize) {
        // Its peers notice at once, and link to the new one.
        let session = LinkSessionId::from_bytes([100 + self.opened as u8; 16]);
        let relink = |actor: &mut Scheduled, peer: usize, now| {
            let peer = NodeId::from_bytes([peer as u8 + 1; 16]);
            let old = actor_config().sessions[0];
            actor.replace_session(peer, old, session, now).unwrap();
        };
        let other = 1 - index;
        relink(&mut actors[other], index, self.now);
        drop(actors.remove(index));
        while !self.controller.jobs().is_empty() {
            settle(&mut self.controller, &[]);
        }
        let mut new = self.open(index);
        relink(&mut new, other, self.now);
        actors.insert(index, new);
    }

    /// The first two copies in the view after `view`. The first will name a
    /// boundary that the returning copy holds and it does not hold itself.
    fn misled(view: u64) -> (Self, Vec<Scheduled>) {
        let mut group = Self::new(view, Tail { shared: 2, own: 1 });
        assert_eq!(group.returned.op.0, group.earlier.op.0 + 1);
        group.misnamed = Some(group.returned);
        let mut actors = vec![group.open(0), group.open(RETURNED)];
        let left = group.run_until(QUIET, &mut actors, |actors| {
            actors[RETURNED].status().scope.view > view
        });
        assert!(left, "{:#?}", statuses(&actors));
        (group, actors)
    }

    /// The first copy retired history in `view`. The other two went on with
    /// one more operation, and the returning one installed `later` with it.
    fn with_confirmed_tail(view: u64, later: u64) -> Self {
        let (mut controller, io) = setup();
        let mut copies: [Replica; 3] =
            std::array::from_fn(|index| replica(&mut controller, io.clone(), index as u8, 8192));
        let whole = Tail { shared: 4, own: 0 };
        let earlier = write_history(&mut controller, &mut copies, whole);
        let [primary, returned, witness] = &mut copies;
        let trim = operation_floor_trim(&primary.journal, 93);
        let boundary = raise_operation_floor(&mut controller, primary, witness, 93);
        let (_, _, receipt) = admit_encoded(&mut controller, returned, [trim]);
        let work = prepare(returned);
        finish(&mut controller, returned, work);
        writeback::settle(returned, receipt);
        synchronize(&mut controller, returned);
        assert_eq!(
            returned.driver.normal().unwrap().snapshot().accepted,
            boundary
        );
        let accepted = persist(&mut controller, returned);
        assert_eq!(persist(&mut controller, witness), accepted);
        retire(&mut controller, primary, 3);
        record_snapshot(&mut controller, &mut copies[RETURNED]);
        for (copy, view) in copies.iter_mut().zip([view, later, later]) {
            install_metadata(&mut controller, copy, |manifest| {
                manifest.promised_view = view;
                manifest.last_normal_view = view;
            });
        }
        Self::stopped(controller, io, copies, [earlier, accepted])
    }
}

/// Two intact copies need no third one, whichever leads first. The election
/// that the returning copy gives away costs a promise, not a timeout.
#[test]
fn two_copies_serve_although_nobody_proves_the_commit_of_one() {
    for view in [REMOTE_SOURCE, LOCAL_SOURCE] {
        for tail in UNPROVEN {
            let context = format!("{tail:?} after view {view}");
            let mut group = Retired::new(view, tail);
            let mut actors = vec![group.open(0), group.open(RETURNED)];
            let left = |actors: &[Scheduled]| {
                let views = actors.iter().map(|actor| actor.status().scope.view);
                views.min() > Some(view)
            };
            assert!(group.run_until(QUIET, &mut actors, left), "{context}");
            group.serve(timing().primary_timeout, &mut actors, view, &context);
            assert_eq!(actors[0].status().scope.view, SERVED, "{context}");
            group.close(actors);
        }
    }
}

/// When the third copy comes back.
#[derive(Debug, Clone, Copy)]
enum Comes {
    /// The other two chose their next leader.
    Elected,
    /// The returning copy gave its view away, if it had one.
    Yielded,
    /// The other two serve.
    Served,
}

/// The third copy may have a longer log than the copy that gets the view, or
/// a shorter one. It may change who leads, but never what everybody serves.
#[test]
fn a_third_copy_that_comes_back_meanwhile_ends_up_with_the_same_log() {
    let whens = [Comes::Elected, Comes::Yielded, Comes::Served];
    for (view, whens) in [(REMOTE_SOURCE, &whens[..]), (LOCAL_SOURCE, &whens[1..])] {
        for tail in [UNPROVEN[1], UNPROVEN[4]] {
            for ahead in [None, Some(0), Some(2)] {
                for &when in whens {
                    third_copy_comes(
                        Logs {
                            view,
                            tail,
                            retired: 3,
                            ahead,
                        },
                        when,
                    );
                }
            }
        }
    }
}

fn third_copy_comes(logs: Logs, when: Comes) {
    let context = format!("{when:?} {logs:?}");
    let mut group = Retired::with_logs(logs);
    let mut actors = vec![group.open(0), group.open(RETURNED)];
    let accepted = group.accepted;
    let came = group.run_until(QUIET, &mut actors, |actors| match when {
        Comes::Elected => actors[RETURNED].status().scope.view > logs.view,
        Comes::Yielded => yielded(actors),
        Comes::Served => agree(actors, logs.view, accepted),
    });
    assert!(came, "{context}: {:#?}", statuses(&actors));
    let served = actors[0].status().normal.map(|normal| normal.committed);
    actors.push(group.open(2));
    group.serve(PATIENCE, &mut actors, logs.view, &context);
    if let Comes::Served = when {
        let kept = actors[2].status().normal.map(|normal| normal.committed);
        assert_eq!(kept, served, "{context}: the pair confirmed its log");
    }
    group.close(actors);
}

/// Each copy retired up to another point, one of them nothing.
#[test]
fn copies_with_three_different_boundaries_elect() {
    for view in [REMOTE_SOURCE, LOCAL_SOURCE] {
        for tail in UNPROVEN {
            for ahead in [None, Some(2)] {
                let logs = Logs {
                    view,
                    tail,
                    retired: 2,
                    ahead,
                };
                let context = format!("{logs:?}");
                let mut group = Retired::with_logs(logs);
                let mut actors: Vec<_> = (0..3).map(|index| group.open(index)).collect();
                group.serve(PATIENCE, &mut actors, view, &context);
                group.close(actors);
            }
        }
    }
}

/// The view that the returning copy asks for waits for its next message, not
/// for the end of a view.
#[test]
fn a_yield_whose_messages_are_lost_still_brings_the_same_view() {
    for lost in [Duration::from_millis(50), Duration::from_secs(5)] {
        let mut group = Retired::new(REMOTE_SOURCE, UNPROVEN[1]);
        let context = format!("lost for {lost:?}");
        let mut actors = group.yielding(&context);
        group.cut = Some(RETURNED);
        assert!(!group.run_until(lost, &mut actors, |actors| !yielded(actors)));
        assert_ne!(actors[0].status().scope.view, SERVED, "{context}");
        group.cut = None;
        group.serve(QUIET, &mut actors, REMOTE_SOURCE, &context);
        assert_eq!(actors[0].status().scope.view, SERVED, "{context}");
        group.close(actors);
    }
}

/// The copy that should lead is gone. The returning one cannot end the view
/// alone, and with the third copy it takes a timeout. That copy has the log as
/// well, so the next yield gives it the view, and no more are needed.
#[test]
fn a_yield_to_a_copy_that_is_gone_does_not_race_through_views() {
    let mut group = Retired::new(REMOTE_SOURCE, UNPROVEN[1]);
    let mut actors = group.yielding("before the copy goes");
    group.cut = Some(0);
    let alone = group.run_until(PATIENCE, &mut actors, |actors| !yielded(actors));
    assert!(!alone, "{:#?}", statuses(&actors));

    actors.push(group.open(2));
    let (accepted, began) = (group.accepted, group.now);
    let left = group.run_until(PATIENCE, &mut actors, |actors| !yielded(actors));
    assert!(left, "{:#?}", statuses(&actors));
    let timed_out = began + timing().election_timeout;
    assert!(group.now >= timed_out, "after {began:?}: {:?}", group.now);
    let served = group.run_until(timing().primary_timeout, &mut actors, |actors| {
        agree(&actors[1..], REMOTE_SOURCE, accepted)
    });
    assert!(served, "{:#?}", statuses(&actors));
    assert_eq!(actors[RETURNED].status().scope.view, SERVED + 2);
    group.close(actors);
}

/// Either copy crashes after the yield, at one moment after another until the
/// two serve before it comes to that. The view may end over it, and the next
/// one may begin with another yield. They still need no third copy.
#[test]
fn two_copies_serve_although_one_crashes_after_the_yield() {
    for crashed in [0, RETURNED] {
        for after in (0..).step_by(45) {
            let context = format!("{crashed} crashes after {after} ms");
            let mut group = Retired::new(REMOTE_SOURCE, UNPROVEN[1]);
            let mut actors = group.yielding(&context);
            let (accepted, crash) = (group.accepted, Duration::from_millis(after));
            let done = group.run_until(crash, &mut actors, |actors| {
                agree(actors, REMOTE_SOURCE, accepted)
            });
            if done {
                assert!(after > 90, "{context}");
                group.close(actors);
                break;
            }
            group.crash(&mut actors, crashed);
            group.serve(QUIET, &mut actors, REMOTE_SOURCE, &context);
            group.close(actors);
        }
    }
}

/// The returning copy leads the next view. A source that does not hold the
/// boundary it named proves nothing, not even that it retired anything, so the
/// copy installs nothing and gives its view to nobody.
#[test]
fn an_elected_copy_waits_when_its_source_contradicts_itself() {
    let (mut group, mut actors) = Retired::misled(REMOTE_SOURCE);
    let elected = group.now;
    let left = group.run_until(PATIENCE, &mut actors, |actors| {
        let status = actors[RETURNED].status();
        assert!(status.normal.is_none(), "{status:#?}");
        status.scope.view > REMOTE_SOURCE + 1
    });
    assert!(left && group.misnamed.is_none(), "{:#?}", statuses(&actors));
    let ended = elected + timing().election_timeout;
    assert!(group.now >= ended, "left {:?} before {ended:?}", group.now);
    group.serve(PATIENCE, &mut actors, REMOTE_SOURCE, "after that view");
    group.close(actors);
}

/// The same source leads the next view. The returning copy takes all of its
/// log, and none of that depends on the boundary.
#[test]
fn a_backup_takes_the_whole_log_of_a_source_that_contradicts_itself() {
    let (mut group, mut actors) = Retired::misled(LOCAL_SOURCE);
    group.serve(QUIET, &mut actors, LOCAL_SOURCE, "as a backup");
    assert!(group.misnamed.is_none(), "{:#?}", statuses(&actors));
    assert_eq!(actors[0].status().scope.view, SERVED);
    group.close(actors);
}

/// A copy that holds what a quorum confirmed without the one that retired
/// history ranks above it. It is its own source, so it gives no view away,
/// and the other copy takes that log.
#[test]
fn the_only_confirmed_tail_is_what_two_copies_serve() {
    for (view, later) in [
        (REMOTE_SOURCE, REMOTE_SOURCE + 1),
        (LOCAL_SOURCE, LOCAL_SOURCE),
    ] {
        let mut group = Retired::with_confirmed_tail(view, later);
        let mut actors = vec![group.open(0), group.open(RETURNED)];
        let context = format!("confirmed in view {later}");
        group.serve(PATIENCE, &mut actors, later, &context);
        group.close(actors);
    }
}
