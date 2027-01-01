//! A primary that stopped cleanly resumes its view after a restart.

use super::*;
use ozzy_replication::driver::CleanStop;
use ozzy_replication::{InstallTicket, LogSource, PrepareOk, StartView};

/// Node 1 restarted on `found`, with evidence that it stopped cleanly with
/// `committed`.
fn resumed(found: RecoveredState, committed: Prefix) -> ReplicaDriver {
    let mut changing = recover(1, found);
    assert!(changing.resume_primary(JournalGeneration(101), found, committed));
    restarted(changing)
}

/// The resumed `primary` installs its own log in the view it led: it
/// validates `suffix`, if any, and completes with `applied`.
fn reinstall(
    primary: &mut ReplicaDriver,
    suffix: &[PreparedOperation],
    applied: Prefix,
    now: Duration,
) -> InstallTicket {
    let ticket = primary
        .begin_rejoin_install(JournalGeneration(102))
        .unwrap();
    if !suffix.is_empty() {
        primary.validate_install_suffix(suffix).unwrap();
    }
    primary.complete_installation(ticket, applied, now).unwrap();
    ticket
}

/// The recovered disk with [`second`] accepted after the first operation.
fn recovered_two() -> RecoveredState {
    RecoveredState {
        log: FrozenLog {
            accepted: second().prefix(),
            ..recovered().log
        },
        ..recovered()
    }
}

/// With evidence of a clean stop, the restarted primary installs its own
/// log in the view it led, announces it under its new writer incarnation,
/// and commits again once a backup acknowledges the whole log.
#[test]
fn a_primary_that_stopped_cleanly_resumes_its_view() {
    let now = Duration::from_millis(5);
    let mut primary = resumed(recovered(), Prefix::GENESIS);
    assert!(primary.rejoin_pending());
    assert_eq!(primary.poll(now).unwrap(), None, "no promise of view 5");
    let ticket = reinstall(&mut primary, &[operation()], Prefix::GENESIS, now);
    assert_eq!(ticket.scope().view, 4);
    let normal = primary.normal().unwrap();
    let scope = normal.scope();
    assert_eq!(scope.view, 4);
    assert!(!normal.snapshot().ready_for_appends);
    // A backup may hold the end of this log unapplied and need it again.
    assert_eq!(normal.replay_floor().unwrap(), Prefix::GENESIS);
    let announced = StartView {
        scope,
        generation: JournalGeneration(102),
        accepted: operation().prefix(),
        committed: Prefix::GENESIS,
    };
    assert_eq!(
        primary.poll(now).unwrap(),
        Some(Action::Broadcast(Control::StartView(announced)))
    );
    let ack = PrepareOk {
        scope,
        durable: operation().prefix(),
    };
    primary
        .receive(node(2), Control::PrepareOk { ack }, now)
        .unwrap();
    assert_eq!(
        primary.normal().unwrap().snapshot().committed,
        operation().prefix()
    );
    assert_eq!(
        primary.clean_stop(),
        Some(CleanStop {
            view: 4,
            accepted: operation().prefix(),
            committed: operation().prefix(),
        })
    );
}

/// Without the evidence the primary leaves its view. A backup, and a copy
/// that promised a later view, get no right from it.
#[test]
fn only_the_primary_of_the_installed_view_may_resume_it() {
    let mut primary = restarted(recover(1, recovered()));
    assert!(!primary.rejoin_pending());
    let Some(Action::PersistPromise(promise)) = primary.poll(Duration::ZERO).unwrap() else {
        panic!("the primary promises the next view");
    };
    assert_eq!(promise.scope().view, 5);

    let mut backup = recover(2, recovered());
    assert!(backup.rejoinable());
    assert!(!backup.resume_primary(JournalGeneration(101), recovered(), Prefix::GENESIS));

    // View 7 is node 1's too, but it never installed it.
    let promised = RecoveredState {
        scope: Scope {
            view: 7,
            ..configuration().scope()
        },
        ..recovered()
    };
    let mut changing = recover(1, promised);
    assert!(!changing.resume_primary(JournalGeneration(101), promised, Prefix::GENESIS));
    assert!(!changing.rejoinable());
}

/// Only a normal primary whose whole log is durable leaves evidence.
#[test]
fn clean_stop_evidence_needs_a_primary_with_a_durable_log() {
    let now = Duration::from_secs(1);
    assert_eq!(driver(normal(1)).clean_stop(), None, "a backup");
    let mut primary = driver(normal(0));
    let empty = CleanStop {
        view: 0,
        accepted: Prefix::GENESIS,
        committed: Prefix::GENESIS,
    };
    assert_eq!(primary.clean_stop(), Some(empty));
    let Admission::Write { ticket, .. } = primary
        .prepare(node(0), configuration().scope(), &[operation()], now)
        .unwrap()
    else {
        panic!("new operation")
    };
    assert_eq!(primary.clean_stop(), None, "admitted, not stored");
    primary.complete_write(ticket).unwrap();
    assert_eq!(primary.clean_stop(), None, "written, not synchronized");
    let sync = primary.begin_sync().unwrap();
    primary.complete_sync(sync, now).unwrap();
    assert_eq!(
        primary.clean_stop(),
        Some(CleanStop {
            view: 0,
            accepted: operation().prefix(),
            committed: Prefix::GENESIS,
        })
    );
}

/// The operation after [`operation`].
fn second() -> PreparedOperation {
    barrier(2, 11, operation().prefix().digest)
}

/// A backup that lacks the end of the resumed primary's log acknowledges
/// an operation inside it. The primary keeps that log on disk and has no
/// prefix to count the acknowledgment at: it commits nothing and keeps
/// leading. The acknowledgment of the whole log commits it.
#[test]
fn a_resumed_primary_waits_for_a_backup_that_lacks_the_end_of_its_log() {
    let now = Duration::from_millis(5);
    let mut primary = resumed(recovered_two(), Prefix::GENESIS);
    let suffix = [operation(), second()];
    reinstall(&mut primary, &suffix, Prefix::GENESIS, now);
    let scope = primary.normal().unwrap().scope();
    let mut acknowledge = |durable: Prefix| {
        let ack = PrepareOk { scope, durable };
        primary
            .receive(node(2), Control::PrepareOk { ack }, now)
            .unwrap();
        primary.normal().unwrap().snapshot().committed
    };
    assert_eq!(acknowledge(operation().prefix()), Prefix::GENESIS);
    assert_eq!(acknowledge(second().prefix()), second().prefix());
}

/// The primary stopped with its whole log committed, as its evidence says,
/// though the journal recorded no commit. It resumes with the log
/// committed and waits only for a backup that still follows the view. One
/// that lacks the end of the log will do: the primary activates, and
/// catches that backup up as it does any lagging one.
#[test]
fn a_resumed_primary_with_a_committed_log_needs_only_a_backup_in_its_view() {
    let now = Duration::from_millis(5);
    let mut primary = resumed(recovered_two(), second().prefix());
    let ticket = reinstall(&mut primary, &[], second().prefix(), now);
    assert_eq!(ticket.committed(), second().prefix());
    let scope = primary.normal().unwrap().scope();
    assert!(primary.begin_activation().is_err(), "no backup yet");
    let ack = PrepareOk {
        scope,
        durable: operation().prefix(),
    };
    primary
        .receive(node(2), Control::PrepareOk { ack }, now)
        .unwrap();
    let activation = primary.begin_activation().unwrap();
    primary.complete_activation(activation).unwrap();
    let snapshot = primary.normal().unwrap().snapshot();
    assert!(snapshot.ready_for_appends);
    assert_eq!(snapshot.committed, second().prefix());
}

/// Evidence of a commit outside the recovered log gives no right to resume.
#[test]
fn a_commit_past_the_recovered_log_does_not_resume() {
    let mut changing = recover(1, recovered());
    assert!(!changing.resume_primary(JournalGeneration(101), recovered(), second().prefix()));
    assert!(!changing.rejoinable());
}

/// A backup learns from the announcement of a resumed primary that it
/// lacks the end of a log with unconfirmed operations, and names the source
/// to fetch it from. It names none once it holds that log, and none for a
/// log that was committed: its primary sends that one itself.
#[test]
fn a_backup_names_the_end_it_lacks_of_a_resumed_primarys_log() {
    let now = Duration::from_secs(1);
    let mut backup = driver(normal(1));
    let scope = configuration().scope();
    let announce = |committed: Prefix| StartView {
        scope,
        generation: JournalGeneration(102),
        accepted: operation().prefix(),
        committed,
    };
    assert_eq!(backup.normal().unwrap().missing_tail(), None);
    let start = Control::StartView(announce(operation().prefix()));
    backup.receive(node(0), start, now).unwrap();
    assert_eq!(backup.normal().unwrap().missing_tail(), None, "committed");
    let start = Control::StartView(announce(Prefix::GENESIS));
    backup.receive(node(0), start, now).unwrap();
    assert_eq!(
        backup.normal().unwrap().missing_tail(),
        Some(LogSource {
            voter: node(0),
            generation: JournalGeneration(102),
            accepted: operation().prefix(),
        })
    );
    backup.prepare(node(0), scope, &[operation()], now).unwrap();
    assert_eq!(backup.normal().unwrap().missing_tail(), None, "caught up");
}

/// The source of an expansion resumes its expansion view with its whole log
/// committed. It serves once a newcomer asks it for recovery, and proposes
/// nothing there. A log with uncommitted operations gets no such right.
#[test]
fn an_expansion_source_serves_once_a_newcomer_asks() {
    let now = Duration::from_millis(5);
    let mut uncommitted = recover(1, recovered());
    assert!(!uncommitted.resume_expansion(JournalGeneration(101), recovered()));
    let found = RecoveredState {
        log: FrozenLog {
            committed: operation().prefix(),
            ..recovered().log
        },
        ..recovered()
    };
    let mut changing = recover(1, found);
    assert!(changing.resume_expansion(JournalGeneration(101), found));
    let mut source = restarted(changing);
    reinstall(&mut source, &[], operation().prefix(), now);
    let snapshot = source.normal().unwrap().snapshot();
    assert!(snapshot.expanding && !snapshot.ready_for_appends);
    // A copy that is no newcomer proves nothing about later views.
    source.observe_recovering(node(2), false, now).unwrap();
    assert!(!source.normal().unwrap().snapshot().ready_for_appends);
    source.observe_recovering(node(2), true, now).unwrap();
    stays(&mut source, now);
    let snapshot = source.normal().unwrap().snapshot();
    assert_eq!(snapshot.committed, operation().prefix());
}

/// The ready `source` of an expansion refuses to step down, and hearing no
/// vote is no suspicion. The others have none until they recovered, and only
/// this view lets them take their copies from the source alone.
fn stays(source: &mut ReplicaDriver, now: Duration) {
    let before = source.normal().unwrap().snapshot();
    assert!(before.expanding && before.ready_for_appends);
    for target in [0, 2] {
        assert!(matches!(
            source.step_down(node(target), now),
            Err(DriverError::Replication(ReplicationError::Expanding))
        ));
    }
    assert_eq!(source.normal().unwrap().snapshot(), before);
    let later = now + 5 * timing().primary_timeout;
    assert!(matches!(
        source.poll(later).unwrap(),
        Some(Action::Broadcast(
            Control::Commit(_) | Control::StartView(_)
        ))
    ));
}

/// A source without operations is ready before any newcomer asks, and stays
/// too.
#[test]
fn an_expansion_source_of_an_empty_log_does_not_step_down() {
    let now = Duration::from_millis(5);
    let found = RecoveredState {
        log: FrozenLog {
            accepted: Prefix::GENESIS,
            committed: Prefix::GENESIS,
            ..recovered().log
        },
        ..recovered()
    };
    let mut changing = recover(1, found);
    assert!(changing.resume_expansion(JournalGeneration(101), found));
    let mut source = restarted(changing);
    reinstall(&mut source, &[], Prefix::GENESIS, now);
    stays(&mut source, now);
}
