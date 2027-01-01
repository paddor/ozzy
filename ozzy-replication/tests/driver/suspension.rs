//! A copy that has to wait before it can take its primary's checkpoint: for
//! an offer, for room, or for its turn.

use super::checkpoint::{
    NEW, NOW, activate, active_answer, anchor, answer, end, finish, follower, frozen, installed,
    log, rejoining, scope, starting,
};
use super::*;

/// Every copy that a checkpoint may replace the log of, with its view.
fn behind() -> [(ReplicaDriver, u64); 3] {
    [
        (follower(2, 3, 1), 0),
        (rejoining(3, 1), 0),
        (starting(&installed(6, 4), 2, 1), 1),
    ]
}

/// The vote to leave `view`.
fn vote(view: u64) -> Action {
    Action::Broadcast(Control::ExitView(scope(view)))
}

/// The primary of `view` says something that shows it is alive.
fn signs(view: u64) -> [Control; 2] {
    let committed = end(6);
    [
        Control::Commit(ozzy_replication::Commit {
            scope: scope(view),
            committed,
        }),
        Control::StartView(ozzy_replication::StartView {
            scope: scope(view),
            generation: JournalGeneration(50),
            accepted: committed,
            committed,
        }),
    ]
}

/// A copy without room for a second log may wait for days. A vote that
/// stands all that time would let every hiccup of one other voter end a
/// healthy view. The copy still notices a primary that is gone.
#[test]
fn a_suspended_copy_votes_to_leave_only_while_its_primary_is_silent() {
    let step = timing().election_timeout / 2;
    for (mut copy, view) in behind() {
        let primary = configuration().primary(view);
        let offer = active_answer(view, 6, 4);
        let ticket = copy.install_checkpoint(primary, offer, NEW, NOW).unwrap();
        let mut now = timing().election_timeout;
        assert_eq!(copy.poll(now).unwrap(), Some(vote(view)));
        copy.suspend_installation(ticket, now).unwrap();
        assert_eq!(copy.installation_ticket(), Some(ticket));
        assert_eq!(copy.next_deadline(), Some(now + 2 * step));
        now += timing().retransmit;
        assert_eq!(copy.poll(now).unwrap(), None, "the vote is withdrawn");
        for _ in 0..4 {
            for sign in signs(view).into_iter().map(Some).chain([None]) {
                now += step;
                match sign {
                    Some(sign) => {
                        assert_eq!(copy.receive(primary, sign, now).unwrap(), None);
                    }
                    None => copy.observe_primary(primary, scope(view), now).unwrap(),
                }
                peer_exit(&mut copy, 1 - view as u8, now);
                assert_eq!(copy.poll(now).unwrap(), None);
                assert_eq!(copy.scope(), scope(view));
                assert!(copy.normal().is_none(), "it acknowledges nothing");
            }
        }
        now += timing().election_timeout;
        assert_eq!(copy.next_deadline(), Some(now));
        assert_eq!(copy.poll(now).unwrap(), Some(vote(view)));
        copy.observe_primary(primary, scope(view), now).unwrap();
        now += timing().retransmit;
        assert_eq!(copy.poll(now).unwrap(), None);
        now += timing().election_timeout;
        peer_exit(&mut copy, 1 - view as u8, now);
        copy.poll(now).unwrap();
        assert_eq!(copy.scope(), scope(view + 1));
    }
}

/// A primary that is alive does not excuse an installation that goes on and
/// moves nothing. Nor does the word of anybody else excuse a suspended one.
#[test]
fn only_the_primary_of_the_view_keeps_a_suspended_installation_waiting() {
    let deadline = timing().election_timeout;
    let half = deadline / 2;
    for (mut copy, view) in behind() {
        let primary = configuration().primary(view);
        let offer = active_answer(view, 6, 4);
        copy.install_checkpoint(primary, offer, NEW, NOW).unwrap();
        for sign in signs(view) {
            copy.receive(primary, sign, half).unwrap();
        }
        copy.observe_primary(primary, scope(view), half).unwrap();
        assert_eq!(copy.poll(deadline).unwrap(), Some(vote(view)));
    }
    for (mut copy, view) in behind() {
        let primary = configuration().primary(view);
        let offer = active_answer(view, 6, 4);
        let ticket = copy.install_checkpoint(primary, offer, NEW, NOW).unwrap();
        copy.suspend_installation(ticket, NOW).unwrap();
        let other = configuration().primary(view + 1);
        copy.observe_primary(other, scope(view), half).unwrap();
        copy.observe_primary(primary, scope(view + 3), half)
            .unwrap();
        assert!(copy.receive(other, signs(view)[0], half).is_err());
        let first = StartViewChange { scope: scope(view) };
        copy.receive(primary, Control::StartViewChange(first), half)
            .unwrap();
        assert_eq!(copy.poll(deadline).unwrap(), Some(vote(view)));
        let nobody = copy.observe_primary(node(3), scope(view), deadline);
        let unknown = DriverError::Replication(ReplicationError::UnknownVoter);
        assert_eq!(nobody, Err(unknown));
    }
}

/// What was staged is gone, so nothing may complete the ticket, not even when
/// its log ends at the checkpoint and has nothing to transfer. The next offer
/// takes its place.
#[test]
fn a_suspended_installation_goes_on_only_with_another_offer() {
    let stale = Err(DriverError::ViewChange(ViewChangeError::StaleInstallation));
    for (mut copy, view) in behind() {
        let primary = configuration().primary(view);
        let pinned = active_answer(view, 6, 4).primary.unwrap();
        let bare = answer(view, &pinned, anchor(6, 6));
        let first = copy.install_checkpoint(primary, bare, NEW, NOW).unwrap();
        copy.suspend_installation(first, NOW).unwrap();
        let complete = copy.complete_installation(first, first.committed(), NOW);
        assert_eq!(complete, stale);

        let newer = JournalGeneration(301);
        let offer = active_answer(view, 7, 5);
        let second = copy.install_checkpoint(primary, offer, newer, NOW).unwrap();
        assert_eq!(copy.suspend_installation(first, NOW), stale);
        copy.suspend_installation(second, NOW).unwrap();
        assert_eq!(copy.validate_install_suffix(&log(7)[5..]), stale);

        let last = JournalGeneration(302);
        let third = copy.install_checkpoint(primary, offer, last, NOW).unwrap();
        finish(&mut copy, &third, &log(7));
        activate(&mut copy);
        assert_eq!(copy.scope(), scope(view));
        assert!(copy.suspend_installation(third, NOW).is_err());
    }
}

#[test]
fn a_later_view_ends_a_suspended_installation_with_the_old_report() {
    let reports = [frozen(3, 1), frozen(3, 1), frozen(2, 1)];
    for ((mut copy, view), old) in behind().into_iter().zip(reports) {
        let primary = configuration().primary(view);
        let offer = active_answer(view, 6, 4);
        let ticket = copy.install_checkpoint(primary, offer, NEW, NOW).unwrap();
        copy.validate_install_suffix(&log(6)[4..]).unwrap();
        copy.suspend_installation(ticket, NOW).unwrap();
        let early = copy.complete_abandon(ticket, NOW);
        let same = DriverError::ViewChange(ViewChangeError::ViewNotHigher);
        assert_eq!(early, Err(same));
        let later = StartViewChange { scope: scope(5) };
        copy.receive(node(1), Control::StartViewChange(later), NOW)
            .unwrap();
        copy.complete_abandon(ticket, NOW).unwrap();
        let Some(Action::PersistPromise(promise)) = copy.poll(NOW).unwrap() else {
            panic!("the copy promises the later view")
        };
        assert_eq!((promise.scope(), promise.log()), (scope(5), old));
    }
}

/// A copy that asked gets no records. A primary that suspects its own view
/// sends no COMMIT either, but it answers, and its vote needs no second one.
#[test]
fn a_running_copy_that_waits_for_an_offer_hears_its_primary() {
    let step = timing().primary_timeout / 2;
    // It holds operations that it does not know as committed.
    let mut copy = follower(2, 3, 1);
    let mut now = NOW;
    for _ in 0..8 {
        now += step;
        copy.observe_primary(node(0), scope(0), now).unwrap();
        peer_exit(&mut copy, 0, now);
        assert_eq!(copy.poll(now).unwrap(), None);
        assert_eq!(copy.scope(), scope(0));
    }
    now += step;
    copy.observe_primary(node(1), scope(0), now).unwrap();
    copy.observe_primary(node(0), scope(3), now).unwrap();
    now += step;
    assert_eq!(copy.poll(now).unwrap(), Some(vote(0)));
}

/// A copy without room for the log of a view installs that same log once there
/// is some. Its primary and what it sends stay the same.
#[test]
fn a_suspended_installation_of_a_view_goes_on_with_the_same_log() {
    let mut copy = starting(&installed(6, 4), 2, 1);
    let ticket = copy.installation_ticket().unwrap();
    let stale = Err(DriverError::ViewChange(ViewChangeError::StaleInstallation));
    assert_eq!(copy.resume_installation(ticket, NOW), stale, "it goes on");
    let first = ticket.committed().op.0 as usize;
    copy.validate_install_suffix(&log(6)[first..=first])
        .unwrap();
    copy.suspend_installation(ticket, NOW).unwrap();
    copy.resume_installation(ticket, NOW).unwrap();
    assert_eq!(copy.installation_ticket(), Some(ticket));
    assert_eq!(copy.resume_installation(ticket, NOW), stale, "once");

    // It starts over, with all operations.
    copy.validate_install_suffix(&log(6)[first..]).unwrap();
    copy.complete_installation(ticket, ticket.committed(), NOW)
        .unwrap();
    assert_eq!(copy.scope(), scope(1));
}

/// The log of a checkpoint needs another offer: the primary may have dropped
/// the checkpoint.
#[test]
fn a_suspended_checkpoint_does_not_go_on_by_itself() {
    for (mut copy, view) in behind() {
        let primary = configuration().primary(view);
        let offer = active_answer(view, 6, 4);
        let ticket = copy.install_checkpoint(primary, offer, NEW, NOW).unwrap();
        copy.suspend_installation(ticket, NOW).unwrap();
        let stale = Err(DriverError::ViewChange(ViewChangeError::StaleInstallation));
        assert_eq!(copy.resume_installation(ticket, NOW), stale);
    }
}
