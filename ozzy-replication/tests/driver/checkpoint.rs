//! A copy that fell behind the history its primary retains takes that
//! primary's checkpoint, in their view.

use super::*;
use ozzy_proto::RequestId;
use ozzy_replication::recovery::{CheckpointAnchor, RecoveryError, RecoveryLog, RecoveryResponse};
use ozzy_replication::{DoViewChange, InstallTicket, PrepareOk};

pub(super) const NOW: Duration = Duration::ZERO;
const NONCE: RequestId = RequestId::from_bytes([5; 16]);
/// The fresh writer incarnation of an installation.
pub(super) const NEW: JournalGeneration = JournalGeneration(300);

/// The scope of `view`.
pub(super) fn scope(view: u64) -> Scope {
    Scope {
        view,
        ..configuration().scope()
    }
}

/// A log of `old` operations from view 0 and `new` ones from view 1. Another
/// `lineage` is another log.
fn history(old: u64, new: u64, lineage: u8) -> Vec<PreparedOperation> {
    let mut operations: Vec<PreparedOperation> = Vec::new();
    for number in 1..=old + new {
        let previous = operations
            .last()
            .map_or(Digest::ZERO, |last| last.prefix().digest);
        let (view, id) = (u64::from(number > old), lineage + number as u8);
        operations.push(barrier_of(view, number, id, previous));
    }
    operations
}

/// The first `count` operations of the log, all from view 0.
pub(super) fn log(count: u64) -> Vec<PreparedOperation> {
    history(count, 0, 10)
}

/// The end of the first `count` operations.
pub(super) fn end(count: u64) -> Prefix {
    log(count)
        .last()
        .map_or(Prefix::GENESIS, |last| last.prefix())
}

/// Voter `index` of view 0 after it accepted `accepted` operations, with
/// `committed` of them known as committed.
pub(super) fn follower(index: u8, accepted: u64, committed: u64) -> ReplicaDriver {
    let mut voter = driver(normal(index));
    accept(&mut voter, &log(accepted));
    if committed > 0 {
        commit(&mut voter, end(committed));
        voter.apply_through(end(committed)).unwrap();
    }
    voter
}

/// Admit and store what `voter` lacks of `operations`, from its primary.
fn accept(voter: &mut ReplicaDriver, operations: &[PreparedOperation]) {
    if operations.is_empty() {
        return;
    }
    let scope = voter.scope();
    let from = configuration().primary(scope.view);
    let Admission::Write { ticket, .. } = voter.prepare(from, scope, operations, NOW).unwrap()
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
pub(super) fn frozen(accepted: u64, committed: u64) -> FrozenLog {
    FrozenLog {
        last_normal_view: 0,
        accepted: end(accepted),
        committed: end(committed),
    }
}

/// Voter `index` after a restart, with its promise of view 1 and a log from
/// view 0.
pub(super) fn promised(index: u8, accepted: u64, committed: u64) -> ReplicaDriver {
    let state = RecoveredState {
        scope: scope(1),
        log: frozen(accepted, committed),
    };
    restarted(recover(index, state))
}

/// Node 1, elected with node 0 to lead view 1 with `accepted` operations.
/// It knows the first `committed` of them as committed and waits for its
/// first backup.
pub(super) fn installed(accepted: u64, committed: u64) -> ReplicaDriver {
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
    primary
        .select(|_, prefix| Some(HistoryEvidence::Digest(prefix.digest)))
        .unwrap();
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

/// Leave the first `retired` operations out and hold the state after
/// `position` in the checkpoint.
pub(super) fn anchor(retired: u64, position: u64) -> CheckpointAnchor {
    CheckpointAnchor {
        predecessor: end(retired),
        position: end(position),
        schema: Digest::from_bytes([1; 32]),
        state_digest: Digest::from_bytes([2; 32]),
        state_bytes: 100,
        chunk_bytes: 10,
    }
}

/// What the primary of `view` answers with its log and pinned checkpoint.
pub(super) fn answer(view: u64, log: &RecoveryLog, anchor: CheckpointAnchor) -> RecoveryResponse {
    RecoveryResponse {
        scope: scope(view),
        nonce: NONCE,
        primary: Some(RecoveryLog {
            checkpoint: Some(anchor),
            ..*log
        }),
    }
}

/// An active primary of `view` that committed `committed` operations and
/// retired `retired` of them.
pub(super) fn active_answer(view: u64, committed: u64, retired: u64) -> RecoveryResponse {
    let log = RecoveryLog {
        generation: JournalGeneration(50),
        accepted: end(committed),
        committed: end(committed),
        checkpoint: None,
    };
    answer(view, &log, anchor(retired, retired + 1))
}

/// The error of an offer that `copy` refuses without changing its role.
fn refusal(copy: &mut ReplicaDriver, from: u8, offer: &RecoveryResponse) -> DriverError {
    let before = (copy.scope(), copy.installation_ticket());
    let normal = copy.normal().map(NormalReplica::snapshot);
    let error = copy
        .install_checkpoint(node(from), *offer, JournalGeneration(299), NOW)
        .unwrap_err();
    assert_eq!((copy.scope(), copy.installation_ticket()), before);
    assert_eq!(copy.normal().map(NormalReplica::snapshot), normal);
    error
}

/// Transfer the log that `ticket` names out of `operations`, and publish it.
pub(super) fn finish(
    copy: &mut ReplicaDriver,
    ticket: &InstallTicket,
    operations: &[PreparedOperation],
) {
    let first = ticket.anchor().unwrap().predecessor.op.0 as usize;
    let last = ticket.accepted().op.0 as usize;
    copy.validate_install_suffix(&operations[first..last])
        .unwrap();
    copy.complete_installation(*ticket, ticket.committed(), NOW)
        .unwrap();
}

/// Voter 2, which holds `accepted` operations of view 0 and knows `committed`
/// of them as committed, promised view 1 and began to install what `primary`
/// announced.
pub(super) fn starting(primary: &ReplicaDriver, accepted: u64, committed: u64) -> ReplicaDriver {
    let mut copy = promised(2, accepted, committed);
    let start = primary.normal().unwrap().start_view().unwrap().unwrap();
    let message = Control::StartView(start);
    let received = copy.receive(node(1), message, NOW).unwrap().unwrap();
    let start = ReceivedStart {
        from: node(1),
        start: received,
    };
    copy.begin_install(Some(start), JournalGeneration(102), |_, _| None)
        .unwrap();
    copy
}

/// Voter 2 after a restart in view 0, while it installs its own log there.
pub(super) fn rejoining(accepted: u64, committed: u64) -> ReplicaDriver {
    let state = RecoveredState {
        scope: scope(0),
        log: frozen(accepted, committed),
    };
    let mut copy = restarted(recover(2, state));
    copy.begin_rejoin_install(JournalGeneration(102)).unwrap();
    copy
}

/// Activate the installed log of `replica`, all of which is committed.
pub(super) fn activate(replica: &mut ReplicaDriver) {
    let activation = replica.begin_activation().unwrap();
    replica.complete_activation(activation).unwrap();
    assert!(replica.normal().unwrap().snapshot().ready_for_appends);
}

/// Two brokers are up. The primary cannot lead before a backup holds its
/// log, and the backup lacks what the primary retired. The checkpoint brings
/// both to work in the view they elected.
#[test]
fn a_copy_with_an_old_log_and_a_primary_without_a_backup_start_their_view() {
    let mut primary = installed(6, 4);
    let mut copy = starting(&primary, 2, 1);
    let offer = answer(1, &offered(&primary), anchor(3, 4));
    let ticket = copy.install_checkpoint(node(1), offer, NEW, NOW).unwrap();
    assert_eq!(copy.installation_ticket(), Some(ticket));
    assert_eq!(ticket.scope(), scope(1));
    assert_eq!(ticket.anchor(), Some(anchor(3, 4)));
    assert_eq!(ticket.retained(), end(3));
    assert_eq!((ticket.accepted(), ticket.committed()), (end(6), end(4)));
    assert_eq!(ticket.protected_committed(), end(1));
    assert_eq!(ticket.previous_generation(), JournalGeneration(101));
    assert_eq!(ticket.generation(), NEW);
    assert_eq!(ticket.source().voter, node(1));
    assert_eq!(ticket.source().generation, JournalGeneration(201));
    assert!(ticket.admits_view_tail() && !ticket.rejoins());

    finish(&mut copy, &ticket, &log(6));
    assert_eq!(copy.scope(), scope(1));
    let ack = copy.normal().unwrap().acknowledgment().unwrap();
    assert_eq!(ack.durable, end(6));
    acknowledge(&mut primary, 2, ack.durable);
    activate(&mut primary);
    commit(&mut copy, end(6));
    activate(&mut copy);
    let fresh = &history(6, 1, 10);
    accept(&mut primary, fresh.split_at(6).1);
    accept(&mut copy, fresh.split_at(6).1);
}

/// The primary went on with the third voter before this copy asked. Its
/// `START_VIEW` named an earlier end, and may be all this copy heard of it.
/// The view starts here with the offered log instead.
#[test]
fn a_copy_becomes_active_with_a_log_past_the_end_that_start_view_named() {
    let operations = history(4, 3, 10);
    let (at, tail) = (|op: usize| operations[op - 1].prefix(), &operations[4..]);
    for retired in [3, 5] {
        let mut primary = installed(4, 4);
        acknowledge(&mut primary, 0, end(4));
        activate(&mut primary);
        let mut copy = starting(&primary, 2, 1);
        assert_eq!(copy.installation_ticket().unwrap().accepted(), end(4));
        accept(&mut primary, tail);
        acknowledge(&mut primary, 0, at(6));
        let checkpoint = CheckpointAnchor {
            predecessor: at(retired),
            position: at(5),
            ..anchor(0, 1)
        };
        let offer = answer(1, &offered(&primary), checkpoint);
        let ticket = copy.install_checkpoint(node(1), offer, NEW, NOW).unwrap();
        assert_eq!((ticket.accepted(), ticket.committed()), (at(6), at(6)));
        finish(&mut copy, &ticket, &operations);
        activate(&mut copy);
        // It takes the rest as every backup does.
        accept(&mut copy, &operations[6..]);
        let ack = copy.normal().unwrap().acknowledgment().unwrap();
        assert_eq!(ack.durable, at(7));
        commit(&mut copy, at(7));
        assert_eq!(copy.normal().unwrap().snapshot().committed, at(7));
    }
}

/// A backup that runs on, or that restarted in its view, needs no election.
/// One that holds nothing yet is no different.
#[test]
fn a_backup_takes_the_checkpoint_in_the_view_it_runs_in() {
    for (accepted, committed) in [(3, 1), (5, 0), (0, 0)] {
        for (mut copy, generation) in [
            (follower(2, accepted, committed), JournalGeneration(3)),
            (rejoining(accepted, committed), JournalGeneration(101)),
        ] {
            let offer = active_answer(0, 6, 4);
            let ticket = copy.install_checkpoint(node(0), offer, NEW, NOW).unwrap();
            assert!(copy.normal().is_none(), "it acknowledges nothing now");
            assert_eq!(ticket.scope(), scope(0));
            assert_eq!(ticket.protected_committed(), end(committed));
            assert_eq!(ticket.previous_generation(), generation);
            assert!(!ticket.rejoins());
            finish(&mut copy, &ticket, &log(6));
            activate(&mut copy);
            assert_eq!(copy.scope(), scope(0));
            let ack = copy.normal().unwrap().acknowledgment().unwrap();
            assert_eq!(ack.durable, end(6));
            accept(&mut copy, &log(8)[6..]);
            commit(&mut copy, end(8));
        }
    }
}

/// Records still arrive after the copy asked, and the primary may count its
/// vote for them. A log without them would take that vote back.
#[test]
fn a_copy_that_accepted_past_the_offered_end_keeps_its_log() {
    let offer = active_answer(0, 6, 4);
    let stale = DriverError::ViewChange(ViewChangeError::StaleOffer);
    let mut copy = follower(2, 3, 1);
    accept(&mut copy, &log(7)[3..]);
    let voted = copy.normal().unwrap().acknowledgment().unwrap();
    assert_eq!(voted.durable, end(7));
    assert_eq!(refusal(&mut copy, 0, &offer), stale);
    let kept = copy.normal().unwrap().acknowledgment().unwrap();
    assert_eq!(kept, voted);
    // Another request finds a primary that committed as much.
    let later = active_answer(0, 7, 4);
    copy.install_checkpoint(node(0), later, NEW, NOW).unwrap();
    // The same holds for what a restart found, and for a log this copy
    // already began to install.
    assert_eq!(refusal(&mut rejoining(7, 1), 0, &offer), stale);
    assert_eq!(refusal(&mut copy, 0, &offer), stale);
}

#[test]
fn a_copy_that_reaches_the_retained_history_needs_no_checkpoint() {
    let stale = DriverError::ViewChange(ViewChangeError::StaleOffer);
    let offer = active_answer(0, 6, 4);
    for committed in [4, 5] {
        assert_eq!(refusal(&mut follower(2, 5, committed), 0, &offer), stale);
        assert_eq!(refusal(&mut rejoining(5, committed), 0, &offer), stale);
    }
    let mut whole = offer;
    whole.primary.as_mut().unwrap().checkpoint = None;
    assert_eq!(refusal(&mut follower(2, 3, 1), 0, &whole), stale);
}

/// An abandoned installation reports the old log from the disk, so that log
/// has to be there whole.
#[test]
fn a_copy_settles_its_writes_before_it_takes_a_checkpoint() {
    let offer = active_answer(0, 6, 4);
    let mut copy = follower(2, 2, 1);
    let Admission::Write { ticket, .. } =
        copy.prepare(node(0), scope(0), &log(3)[2..], NOW).unwrap()
    else {
        panic!("new operation")
    };
    assert_eq!(
        refusal(&mut copy, 0, &offer),
        DriverError::ViewChange(ViewChangeError::StoragePending)
    );
    copy.complete_durable_write(ticket, NOW).unwrap();
    copy.install_checkpoint(node(0), offer, NEW, NOW).unwrap();
}

/// What a failed write or publication left on the disk is unknown. An offer
/// must not bring such a copy back to work, only a restart can.
#[test]
fn a_copy_whose_storage_failed_takes_no_checkpoint() {
    let faulted = DriverError::ViewChange(ViewChangeError::Faulted);
    let offer = active_answer(0, 6, 4);
    let mut running = follower(2, 3, 1);
    running.fail_io(JournalGeneration(3)).unwrap();
    assert_eq!(refusal(&mut running, 0, &offer), faulted);
    let mut restarting = rejoining(3, 1);
    restarting.fail_io(JournalGeneration(102)).unwrap();
    let mut transferring = follower(2, 3, 1);
    let ticket = transferring
        .install_checkpoint(node(0), offer, NEW, NOW)
        .unwrap();
    transferring.fail_io(NEW).unwrap();
    let suspend = transferring.suspend_installation(ticket, NOW);
    assert_eq!(suspend, Err(faulted));
    for mut copy in [restarting, transferring] {
        assert_eq!(refusal(&mut copy, 0, &offer), faulted);
        assert_eq!(copy.poll(NOW), Err(faulted));
    }
}

/// The primary retired all that it offers, so no operation follows the
/// checkpoint.
#[test]
fn a_checkpoint_that_holds_the_whole_offered_log_needs_no_transfer() {
    let log = active_answer(0, 6, 4).primary.unwrap();
    let mut copy = follower(2, 3, 1);
    let offer = answer(0, &log, anchor(6, 6));
    let ticket = copy.install_checkpoint(node(0), offer, NEW, NOW).unwrap();
    assert_eq!(ticket.retained(), ticket.accepted());
    copy.complete_installation(ticket, end(6), NOW).unwrap();
    activate(&mut copy);
    accept(&mut copy, &self::log(7)[6..]);
    let ack = copy.normal().unwrap().acknowledgment().unwrap();
    assert_eq!(ack.durable, end(7));
}

/// Node 0 leads view 3 as well as view 0. A log of another view, published as
/// that of this one, would outrank a log that holds what was confirmed here.
#[test]
fn only_the_primary_of_exactly_this_view_can_offer_a_checkpoint() {
    let scoped = DriverError::Replication(ReplicationError::ScopeMismatch);
    let role = DriverError::Replication(ReplicationError::WrongRole);
    let mut running = follower(2, 3, 1);
    let mut installing = starting(&installed(6, 4), 2, 1);
    assert_eq!(refusal(&mut running, 0, &active_answer(3, 6, 4)), scoped);
    assert_eq!(refusal(&mut installing, 0, &active_answer(0, 6, 4)), scoped);
    assert_eq!(refusal(&mut installing, 1, &active_answer(4, 6, 4)), scoped);
    let mut foreign = active_answer(0, 6, 4);
    foreign.scope.configuration_epoch += 1;
    assert_eq!(refusal(&mut running, 0, &foreign), scoped);

    let offer = active_answer(0, 6, 4);
    assert_eq!(refusal(&mut running, 1, &offer), role);
    assert_eq!(refusal(&mut running, 2, &offer), role);
    assert_eq!(
        refusal(&mut running, 3, &offer),
        DriverError::Replication(ReplicationError::UnknownVoter)
    );
    assert_eq!(refusal(&mut active(3, 3), 0, &offer), role);
    assert_eq!(
        refusal(&mut promised(2, 3, 1), 1, &active_answer(1, 6, 4)),
        role
    );

    // It heard of view 4 and heads there.
    let later = StartViewChange { scope: scope(4) };
    installing
        .receive(node(0), Control::StartViewChange(later), NOW)
        .unwrap();
    assert_eq!(refusal(&mut installing, 1, &active_answer(1, 6, 4)), scoped);
    assert_eq!(refusal(&mut installing, 1, &active_answer(4, 6, 4)), role);
}

#[test]
fn a_malformed_offer_or_a_used_writer_generation_is_refused() {
    let mut copy = follower(2, 3, 1);
    let offer = active_answer(0, 6, 4);
    let invalid = DriverError::ViewChange(ViewChangeError::InvalidReport);
    let mut backup = offer;
    backup.primary = None;
    assert_eq!(refusal(&mut copy, 0, &backup), invalid);
    let log = offer.primary.unwrap();
    let past_state = answer(0, &log, anchor(5, 4));
    assert_eq!(refusal(&mut copy, 0, &past_state), invalid);
    let past_commit = answer(0, &log, anchor(4, 7));
    assert_eq!(refusal(&mut copy, 0, &past_commit), invalid);
    let committed = end(7);
    let past_end = answer(0, &RecoveryLog { committed, ..log }, anchor(4, 5));
    assert_eq!(refusal(&mut copy, 0, &past_end), invalid);

    let reused = Err(DriverError::ViewChange(ViewChangeError::ReusedGeneration));
    for own in [JournalGeneration(3), log.generation] {
        assert_eq!(copy.install_checkpoint(node(0), offer, own, NOW), reused);
    }
    copy.install_checkpoint(node(0), offer, NEW, NOW).unwrap();
    // Neither the writer that ends nor the one of the old log.
    for own in [NEW, JournalGeneration(3)] {
        assert_eq!(copy.install_checkpoint(node(0), offer, own, NOW), reused);
    }
}

/// The transfer has to pass every position whose digest the copy knows: the
/// checkpoint, the commit, the end, and what `START_VIEW` named.
#[test]
fn the_transferred_log_agrees_with_everything_the_copy_was_told() {
    let conflict = Err(DriverError::ViewChange(
        ReplicationError::ConflictingHistory.into(),
    ));
    let primary = installed(6, 4);
    let told = answer(1, &offered(&primary), anchor(3, 5));
    let mut log = told.primary.unwrap();
    (log.accepted, log.committed) = (end(8), end(7));
    let good = answer(1, &log, anchor(3, 5));
    // Each offer names one position of another log. The chain has the digest
    // of this one there.
    let other = |op: usize| history(8, 0, 90)[op - 1].prefix();
    let position = CheckpointAnchor {
        position: other(5),
        ..anchor(3, 5)
    };
    let committed = other(7);
    let accepted = other(8);
    let offers = [
        (answer(1, &log, position), 5),
        (
            answer(1, &RecoveryLog { committed, ..log }, anchor(3, 5)),
            7,
        ),
        (answer(1, &RecoveryLog { accepted, ..log }, anchor(3, 5)), 8),
    ];
    for (offer, at) in offers {
        let mut copy = starting(&primary, 2, 1);
        copy.install_checkpoint(node(1), offer, NEW, NOW).unwrap();
        copy.validate_install_suffix(&self::log(8)[3..at - 1])
            .unwrap();
        let last = &self::log(8)[at - 1..at];
        assert_eq!(copy.validate_install_suffix(last), conflict, "at {at}");
    }
    // This chain is whole and ends where the offer says, but START_VIEW
    // named another operation 6.
    let mut fork = self::log(3);
    for number in 4..=8 {
        let previous = fork.last().unwrap().prefix().digest;
        fork.push(barrier(number, 90 + number as u8, previous));
    }
    let forked = CheckpointAnchor {
        position: fork[4].prefix(),
        ..anchor(3, 5)
    };
    (log.accepted, log.committed) = (fork[7].prefix(), fork[6].prefix());
    let mut copy = starting(&primary, 2, 1);
    let offer = answer(1, &log, forked);
    copy.install_checkpoint(node(1), offer, NEW, NOW).unwrap();
    copy.validate_install_suffix(&fork[3..5]).unwrap();
    assert_eq!(copy.validate_install_suffix(&fork[5..6]), conflict);

    // Nothing before the retained history, after a gap, or past the end. A
    // refused chunk leaves the cursor where it was.
    let mut copy = starting(&primary, 2, 1);
    let ticket = copy.install_checkpoint(node(1), good, NEW, NOW).unwrap();
    let gap = Err(DriverError::ViewChange(ReplicationError::HistoryGap.into()));
    assert_eq!(copy.validate_install_suffix(&self::log(8)[2..4]), gap);
    assert_eq!(copy.validate_install_suffix(&self::log(8)[4..5]), gap);
    let foreign = &history(8, 0, 90)[3..4];
    assert_eq!(copy.validate_install_suffix(foreign), conflict);
    let end_missing = copy.complete_installation(ticket, ticket.committed(), NOW);
    let missing = DriverError::ViewChange(ViewChangeError::HistoryMissing);
    assert_eq!(end_missing, Err(missing));
    finish(&mut copy, &ticket, &self::log(8));
}

/// Two positions of one view's log disagree: the end of what the copy holds,
/// and the boundary or the end that the primary offers. Neither side can be
/// trusted, so the copy stops.
#[test]
fn an_offer_that_contradicts_the_log_of_the_view_stops_the_copy() {
    let offer = active_answer(0, 6, 4);
    let fork = |count: usize| {
        let mut copy = driver(normal(2));
        accept(&mut copy, &history(8, 0, 90)[..count]);
        copy
    };
    for (count, contradicts) in [(3, false), (4, true), (5, false), (6, true)] {
        let mut copy = fork(count);
        let result = copy.install_checkpoint(node(0), offer, NEW, NOW);
        if !contradicts {
            // Position 5 meets its other digest in the transfer.
            result.unwrap();
            continue;
        }
        let conflict = DriverError::ViewChange(ViewChangeError::ConflictingHistory);
        assert_eq!(result, Err(conflict));
        assert!(copy.normal().is_none());
        assert!(copy.poll(NOW).is_err());
        assert!(copy.install_checkpoint(node(0), offer, NEW, NOW).is_err());
    }
}

/// Until the new log is published, a later view gets the report that the copy
/// would have made without the checkpoint.
#[test]
fn a_later_view_finds_the_old_log_of_a_copy_that_was_taking_a_checkpoint() {
    let copies = [
        (follower(2, 3, 1), 0, JournalGeneration(3), frozen(3, 1)),
        (rejoining(3, 1), 0, JournalGeneration(101), frozen(3, 1)),
        (follower(2, 0, 0), 0, JournalGeneration(3), frozen(0, 0)),
        (
            starting(&installed(6, 4), 2, 1),
            1,
            JournalGeneration(101),
            frozen(2, 1),
        ),
    ];
    for (mut copy, view, generation, old) in copies {
        let primary = configuration().primary(view);
        let offer = active_answer(view, 6, 4);
        let ticket = copy.install_checkpoint(primary, offer, NEW, NOW).unwrap();
        copy.validate_install_suffix(&log(6)[4..5]).unwrap();
        assert_eq!(
            copy.complete_abandon(ticket, NOW),
            Err(DriverError::ViewChange(ViewChangeError::ViewNotHigher)),
            "a copy goes back only to a later view"
        );
        let later = StartViewChange { scope: scope(5) };
        copy.receive(node(1), Control::StartViewChange(later), NOW)
            .unwrap();
        assert!(copy.normal().is_none());
        assert_eq!(copy.poll(NOW).unwrap(), None);
        copy.complete_abandon(ticket, NOW).unwrap();
        let Some(Action::PersistPromise(promise)) = copy.poll(NOW).unwrap() else {
            panic!("the copy promises the later view")
        };
        assert_eq!(promise.scope(), scope(5));
        assert_eq!(promise.generation(), generation);
        assert_eq!(promise.log(), old);
    }
}

/// The primary retires more, or restarts and serves its log under a new
/// writer. A later offer takes the place of the earlier one, and the copy is
/// as far from its old log as before.
#[test]
fn a_later_offer_replaces_the_installation_of_an_earlier_one() {
    let mut copy = follower(2, 3, 1);
    let offer = active_answer(0, 6, 4);
    let first = copy.install_checkpoint(node(0), offer, NEW, NOW).unwrap();
    copy.validate_install_suffix(&log(6)[4..]).unwrap();
    let offer = active_answer(0, 8, 6);
    let newer = JournalGeneration(301);
    let second = copy.install_checkpoint(node(0), offer, newer, NOW).unwrap();
    assert_eq!(second.previous_generation(), first.previous_generation());
    assert_eq!(second.protected_committed(), first.protected_committed());
    let stale = Err(DriverError::ViewChange(ViewChangeError::StaleInstallation));
    let late = copy.complete_installation(first, first.committed(), NOW);
    assert_eq!(late, stale);
    finish(&mut copy, &second, &log(8));
    activate(&mut copy);
}

/// The primary spoke last through its offer. A vote to leave from before
/// ends there, and so does a rest: that was an agreement with a running
/// copy, and nobody renews it while this one installs.
#[test]
fn a_copy_that_begins_a_checkpoint_neither_suspects_its_view_nor_rests() {
    let late = timing().primary_timeout;
    let mut copy = follower(2, 3, 1);
    let vote = Action::Broadcast(Control::ExitView(scope(0)));
    assert_eq!(copy.poll(late).unwrap(), Some(vote));
    copy.cover(node(0)).unwrap();
    let offer = active_answer(0, 6, 4);
    let retry = late + timing().retransmit;
    let ticket = copy.install_checkpoint(node(0), offer, NEW, retry).unwrap();
    assert!(!copy.covered(node(0)));
    assert_eq!(copy.poll(retry).unwrap(), None);
    let deadline = retry + timing().election_timeout;
    assert_eq!(copy.next_deadline(), Some(deadline));
    copy.validate_install_suffix(&log(6)[4..]).unwrap();
    copy.complete_installation(ticket, ticket.committed(), retry)
        .unwrap();
    activate(&mut copy);
    // The primary falls silent, and this copy notices again.
    let silent = retry + timing().primary_timeout;
    assert_eq!(copy.poll(silent).unwrap(), Some(vote));
}
