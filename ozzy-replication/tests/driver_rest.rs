//! Cover and rest: an adapter's own liveness proof stands in for a voter's
//! heartbeats and votes.

use std::time::Duration;

use ozzy_proto::NodeId;
use ozzy_replication::driver::{Action, ReplicaDriver};
use ozzy_replication::wire::Control;
use ozzy_replication::{BeatSource, Scope, StartViewChange};

use crate::fixture::{self, configuration, node};

/// Voter `index` in its first view.
fn driver(index: u8) -> ReplicaDriver {
    fixture::driver(fixture::normal(index))
}

const SOURCE: BeatSource = BeatSource { shard: 3, epoch: 9 };

fn at(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

fn exits(action: Option<Action>) -> bool {
    matches!(action, Some(Action::Broadcast(Control::ExitView(_))))
}

#[test]
fn a_covered_backup_waits_for_no_contact_until_it_is_uncovered() {
    let mut backup = driver(1);
    assert!(backup.settled());
    // Only the primary's liveness matters to a backup.
    assert!(backup.cover(node(2)).is_err());
    assert!(backup.cover(node(1)).is_err());
    assert!(backup.cover(NodeId::from_bytes([9; 16])).is_err());
    backup.cover(node(0)).unwrap();
    assert!(backup.covered(node(0)) && !backup.covered(node(2)));
    assert_eq!(backup.poll(at(500)).unwrap(), None);
    assert_eq!(backup.next_deadline(), None, "no contact timer runs");
    // The proof last held at 450: contact counts from there.
    backup.uncover(node(0), at(450)).unwrap();
    assert!(!backup.covered(node(0)));
    assert_eq!(backup.next_deadline(), Some(at(550)));
    assert_eq!(backup.poll(at(549)).unwrap(), None);
    assert!(exits(backup.poll(at(550)).unwrap()));
}

#[test]
fn a_proof_that_failed_long_ago_is_suspicion_at_once() {
    let mut backup = driver(1);
    backup.cover(node(0)).unwrap();
    backup.poll(at(500)).unwrap();
    backup.uncover(node(0), at(400)).unwrap();
    assert!(exits(backup.poll(at(500)).unwrap()));
    // Uncovering a voter that is not covered changes nothing.
    let mut backup = driver(1);
    backup.poll(at(50)).unwrap();
    backup.uncover(node(0), at(50)).unwrap();
    assert!(exits(backup.poll(at(100)).unwrap()));
}

/// The offer that renewed an agreement can be younger than the last beat.
#[test]
fn a_failed_proof_takes_no_contact_away() {
    let mut backup = driver(1);
    let commit = driver(0).normal().unwrap().announcement().unwrap();
    let offer = Control::Rest {
        commit,
        source: SOURCE,
    };
    backup.receive(node(0), offer, at(90)).unwrap();
    backup.cover(node(0)).unwrap();
    assert_eq!(backup.poll(at(120)).unwrap(), None);
    backup.uncover(node(0), at(20)).unwrap();
    assert_eq!(backup.poll(at(189)).unwrap(), None);
    assert!(exits(backup.poll(at(190)).unwrap()));
}

#[test]
fn a_rest_offer_is_contact_and_an_acceptance_is_a_vote() {
    let mut primary = driver(0);
    let mut backup = driver(1);
    let commit = primary.normal().unwrap().announcement().unwrap();
    backup
        .receive(
            node(0),
            Control::Rest {
                commit,
                source: SOURCE,
            },
            at(90),
        )
        .unwrap();
    assert_eq!(backup.poll(at(189)).unwrap(), None);
    assert!(exits(backup.poll(at(190)).unwrap()));
    let ack = driver(1).normal().unwrap().acknowledgment().unwrap();
    primary.poll(at(100)).unwrap();
    assert!(primary.primary_doubt());
    let accept = Control::RestOk {
        ack,
        source: SOURCE,
    };
    primary.receive(node(1), accept, at(150)).unwrap();
    assert!(!primary.primary_doubt());
    // Only the primary offers, and only it collects acceptances.
    let offer = Control::Rest {
        commit,
        source: SOURCE,
    };
    assert!(driver(2).receive(node(1), offer, at(1)).is_err());
    assert!(driver(2).receive(node(1), accept, at(1)).is_err());
}

#[test]
fn a_resting_primary_sends_no_heartbeat_and_a_covered_one_has_no_doubt() {
    let mut primary = driver(0);
    assert!(primary.cover(node(0)).is_err());
    primary.cover(node(1)).unwrap();
    primary.poll(at(500)).unwrap();
    assert!(!primary.primary_doubt(), "one covered backup is enough");
    // One backup is still spoken to: the heartbeat runs.
    assert!(!primary.resting());
    while primary.poll(at(500)).unwrap().is_some() {}
    assert_eq!(primary.next_deadline(), Some(at(510)));
    primary.cover(node(2)).unwrap();
    primary.rest(true);
    assert!(primary.resting());
    assert_eq!(primary.poll(at(900)).unwrap(), None);
    assert_eq!(primary.next_deadline(), None);
    // Ending the rest sends the held heartbeat at once.
    primary.rest(false);
    assert!(matches!(
        primary.poll(at(900)).unwrap(),
        Some(Action::Broadcast(Control::Commit(_)))
    ));
    // Doubt counts from when the last proof held.
    primary.uncover(node(1), at(850)).unwrap();
    primary.uncover(node(2), at(880)).unwrap();
    primary.poll(at(979)).unwrap();
    assert!(!primary.primary_doubt());
    primary.poll(at(980)).unwrap();
    assert!(primary.primary_doubt());
}

/// Its PREPARE tells the backups that the primary is there.
#[test]
fn accepted_work_ends_a_rest_without_a_heartbeat_of_its_own() {
    let mut primary = driver(0);
    primary.cover(node(1)).unwrap();
    primary.cover(node(2)).unwrap();
    primary.rest(true);
    assert_eq!(primary.poll(at(900)).unwrap(), None);
    let (scope, operation) = (configuration().scope(), crate::driver::operation());
    primary
        .prepare(node(0), scope, &[operation], at(900))
        .unwrap();
    assert!(!primary.settled());
    primary.rest(false);
    assert_eq!(primary.poll(at(900)).unwrap(), None);
    assert_eq!(primary.poll(at(909)).unwrap(), None);
    assert!(matches!(
        primary.poll(at(910)).unwrap(),
        Some(Action::Broadcast(Control::Commit(_)))
    ));
}

/// A process that dies closes its connections at once.
#[test]
fn a_backup_waits_less_for_a_primary_whose_link_broke() {
    let commit = || {
        let primary = driver(0);
        Control::Commit(primary.normal().unwrap().announcement().unwrap())
    };
    let mut backup = driver(1);
    backup.receive(node(0), commit(), at(40)).unwrap();
    backup.link_lost(node(2), at(50)).unwrap();
    assert_eq!(backup.next_deadline(), Some(at(140)), "only the primary's");
    backup.link_lost(node(0), at(50)).unwrap();
    assert_eq!(backup.poll(at(74)).unwrap(), None);
    assert!(exits(backup.poll(at(75)).unwrap()));

    // It has a new link and speaks.
    let mut backup = driver(1);
    backup.link_lost(node(0), at(50)).unwrap();
    backup.receive(node(0), commit(), at(74)).unwrap();
    assert_eq!(backup.poll(at(173)).unwrap(), None);
    assert!(exits(backup.poll(at(174)).unwrap()));

    // It was silent before its link broke.
    let mut backup = driver(1);
    backup.link_lost(node(0), at(90)).unwrap();
    assert!(exits(backup.poll(at(100)).unwrap()));

    // The proof that covered it came over that link.
    let mut backup = driver(1);
    backup.cover(node(0)).unwrap();
    backup.poll(at(500)).unwrap();
    backup.link_lost(node(0), at(510)).unwrap();
    assert!(!backup.covered(node(0)));
    backup.uncover(node(0), at(500)).unwrap();
    assert_eq!(backup.poll(at(534)).unwrap(), None);
    assert!(exits(backup.poll(at(535)).unwrap()));
}

/// Nor does a primary leave its view because a backup is gone.
#[test]
fn a_primary_does_not_mind_a_broken_link() {
    let mut primary = driver(0);
    let before = primary.next_deadline();
    primary.link_lost(node(1), at(5)).unwrap();
    primary.link_lost(node(2), at(5)).unwrap();
    assert_eq!(primary.next_deadline(), before);
}

#[test]
fn a_view_change_ends_every_cover_and_the_rest() {
    let mut primary = driver(0);
    primary.cover(node(1)).unwrap();
    primary.cover(node(2)).unwrap();
    primary.rest(true);
    let scope = Scope {
        view: 1,
        ..configuration().scope()
    };
    primary
        .receive(
            node(1),
            Control::StartViewChange(StartViewChange { scope }),
            at(5),
        )
        .unwrap();
    assert!(primary.normal().is_none());
    assert!(!primary.settled());
    assert!(!primary.resting());
    assert!(!primary.covered(node(1)) && !primary.covered(node(2)));
    assert!(
        primary.cover(node(1)).is_err(),
        "no normal role to cover in"
    );
}
