//! A copy that fell behind the history its primary retains takes that
//! primary's checkpoint, in their view.

use super::*;
use ozzy_proto::RequestId;
use ozzy_replication::recovery::{RecoveryError, RecoveryLog, RecoveryResponse};
use ozzy_replication::{DoViewChange, PrepareOk};

const NOW: Duration = Duration::ZERO;
const NONCE: RequestId = RequestId::from_bytes([5; 16]);

/// The scope of `view`.
fn scope(view: u64) -> Scope {
    Scope {
        view,
        ..configuration().scope()
    }
}

/// The first `count` operations of the log, all from view 0.
fn log(count: u64) -> Vec<PreparedOperation> {
    let mut operations: Vec<PreparedOperation> = Vec::new();
    for number in 1..=count {
        let previous = operations
            .last()
            .map_or(Digest::ZERO, |last| last.prefix().digest);
        operations.push(barrier(number, 10 + number as u8, previous));
    }
    operations
}

/// The end of the first `count` operations.
fn end(count: u64) -> Prefix {
    log(count)
        .last()
        .map_or(Prefix::GENESIS, |last| last.prefix())
}

/// Voter `index` of view 0 after it accepted `accepted` operations, with
/// `committed` of them known as committed.
fn follower(index: u8, accepted: u64, committed: u64) -> ReplicaDriver {
    let mut voter = driver(normal(index));
    accept(&mut voter, &log(accepted));
    if committed > 0 {
        commit(&mut voter, end(committed));
        voter.apply_through(end(committed)).unwrap();
    }
    voter
}

/// Admit and store what `voter` lacks of `operations`, from node 0.
fn accept(voter: &mut ReplicaDriver, operations: &[PreparedOperation]) {
    if operations.is_empty() {
        return;
    }
    let Admission::Write { ticket, .. } =
        voter.prepare(node(0), scope(0), operations, NOW).unwrap()
    else {
        panic!("new operations")
    };
    voter.complete_durable_write(ticket, NOW).unwrap();
}

/// Let `voter` learn `committed` from the primary of its view.
fn commit(voter: &mut ReplicaDriver, committed: Prefix) {
    let scope = voter.scope();
    let commit = ozzy_replication::Commit { scope, committed };
    let from = configuration().primary(scope.view);
    voter.receive(from, Control::Commit(commit), NOW).unwrap();
}

/// Let the primary of view `view` count that node `from` holds `durable`.
fn acknowledge(primary: &mut ReplicaDriver, from: u8, durable: Prefix) {
    let ack = PrepareOk {
        scope: primary.scope(),
        durable,
    };
    primary
        .receive(node(from), Control::PrepareOk { ack }, NOW)
        .unwrap();
}

/// Node 0, the active primary of view 0, with `accepted` operations of which
/// it committed the first `committed` with node 1.
fn active(accepted: u64, committed: u64) -> ReplicaDriver {
    let mut primary = driver(normal(0));
    accept(&mut primary, &log(accepted));
    acknowledge(&mut primary, 1, end(committed));
    assert_eq!(
        primary.normal().unwrap().snapshot().committed,
        end(committed)
    );
    primary
}

/// A log that a copy of view 0 reports.
fn frozen(accepted: u64, committed: u64) -> FrozenLog {
    FrozenLog {
        last_normal_view: 0,
        accepted: end(accepted),
        committed: end(committed),
    }
}

/// Voter `index` after a restart, with its promise of view 1 and a log from
/// view 0.
fn promised(index: u8, accepted: u64, committed: u64) -> ReplicaDriver {
    let state = RecoveredState {
        scope: scope(1),
        log: frozen(accepted, committed),
    };
    restarted(recover(index, state))
}

/// Node 1, elected with node 0 to lead view 1 with `accepted` operations.
/// It knows the first `committed` of them as committed and waits for its
/// first backup.
fn installed(accepted: u64, committed: u64) -> ReplicaDriver {
    let mut primary = promised(1, accepted, committed);
    let first = StartViewChange { scope: scope(1) };
    primary
        .receive(node(0), Control::StartViewChange(first), NOW)
        .unwrap();
    let report = DoViewChange {
        scope: scope(1),
        generation: JournalGeneration(1),
        log: frozen(accepted, committed),
    };
    start(&mut primary, NOW);
    assert_eq!(primary.poll(NOW).unwrap(), None); // Its own report.
    primary
        .receive(node(0), Control::DoViewChange(report), NOW)
        .unwrap();
    primary.select(|_, prefix| Some(prefix.digest)).unwrap();
    let ticket = primary
        .begin_install(None, JournalGeneration(201), |_, _| None)
        .unwrap();
    primary
        .validate_install_suffix(&log(accepted)[committed as usize..])
        .unwrap();
    primary
        .complete_installation(ticket, ticket.committed(), NOW)
        .unwrap();
    primary
}

/// What `primary` offers a voter of its view.
fn offered(primary: &ReplicaDriver) -> RecoveryLog {
    let offer = RecoveryResponse::for_voter(primary.normal().unwrap(), primary.scope(), NONCE);
    let offer = offer.expect("the primary of the view offers its log");
    assert_eq!((offer.scope, offer.nonce), (primary.scope(), NONCE));
    offer.primary.unwrap()
}

/// A `COMMIT` may name any position after the commit of an active primary,
/// so it offers nothing past it. A primary without a backup commits its log
/// only whole, and needs a backup that holds all of it.
#[test]
fn a_primary_offers_its_whole_log_until_a_backup_holds_it_and_its_commit_afterwards() {
    let mut primary = installed(6, 4);
    let whole = offered(&primary);
    assert_eq!(whole.generation, JournalGeneration(201));
    assert_eq!((whole.accepted, whole.committed), (end(6), end(4)));

    acknowledge(&mut primary, 0, end(6));
    let settled = offered(&primary);
    assert_eq!((settled.accepted, settled.committed), (end(6), end(6)));
    let activation = primary.begin_activation().unwrap();
    primary.complete_activation(activation).unwrap();
    assert!(primary.normal().unwrap().snapshot().ready_for_appends);
    assert_eq!(offered(&primary), settled);

    let busy = active(7, 5);
    assert_eq!(busy.normal().unwrap().snapshot().accepted, end(7));
    let committed = offered(&busy);
    assert_eq!((committed.accepted, committed.committed), (end(5), end(5)));
}

#[test]
fn only_the_running_primary_of_exactly_that_view_offers_its_log() {
    let primary = active(3, 3);
    let normal = primary.normal().unwrap();
    assert_eq!(RecoveryResponse::for_voter(normal, scope(1), NONCE), None);
    assert_eq!(RecoveryResponse::for_voter(normal, scope(3), NONCE), None);
    let zero = RequestId::from_bytes([0; 16]);
    assert_eq!(RecoveryResponse::for_voter(normal, scope(0), zero), None);
    let backup = follower(1, 3, 3);
    let normal = backup.normal().unwrap();
    assert_eq!(RecoveryResponse::for_voter(normal, scope(0), NONCE), None);
    let mut stopped = super::normal(0);
    assert!(RecoveryResponse::for_voter(&stopped, scope(0), NONCE).is_some());
    stopped.fence();
    assert_eq!(RecoveryResponse::for_voter(&stopped, scope(0), NONCE), None);
}

/// A copy that votes for nothing would take one broker's word for a log that
/// no quorum holds, so its request keeps the gate and gets the whole log.
#[test]
fn a_copy_that_does_not_vote_waits_until_the_primary_is_active() {
    let waiting = installed(6, 4);
    let answer = waiting.normal().unwrap().recovery_response(NONCE);
    assert_eq!(answer, Err(RecoveryError::NotReady));
    let busy = active(7, 5);
    let answer = busy.normal().unwrap().recovery_response(NONCE).unwrap();
    assert_eq!(answer.primary.unwrap().accepted, end(7));
}

/// Both a primary without a backup and one with unconfirmed records vote to
/// leave after their deadline. Two brokers still need its log to go on.
#[test]
fn a_primary_that_suspects_its_own_view_goes_on_offering() {
    let late = timing().max_election_timeout;
    for mut primary in [installed(6, 4), active(7, 5)] {
        let before = offered(&primary);
        let vote = Control::ExitView(primary.scope());
        assert_eq!(primary.poll(late).unwrap(), Some(Action::Broadcast(vote)));
        assert_eq!(offered(&primary), before);
    }
}
