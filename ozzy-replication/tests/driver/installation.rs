use super::*;

/// `start` as node 1 sent it, the primary of view 1.
fn received(start: ozzy_replication::StartView) -> ReceivedStart {
    ReceivedStart {
        from: node(1),
        start,
    }
}

fn selected_pair() -> (ReplicaDriver, ReplicaDriver, Duration) {
    selected_pair_with_commit(false)
}

fn selected_pair_with_commit(committed: bool) -> (ReplicaDriver, ReplicaDriver, Duration) {
    let mut normal = normal(1);
    let Admission::Write { ticket, .. } = normal
        .prepare(node(0), configuration().scope(), &[operation()])
        .unwrap()
    else {
        panic!("new operation")
    };
    normal.complete_durable_write(ticket).unwrap();
    if committed {
        normal
            .receive_commit(
                node(0),
                ozzy_replication::Commit {
                    scope: configuration().scope(),
                    committed: operation().prefix(),
                },
            )
            .unwrap();
    }
    let mut primary = driver(normal);
    let mut backup = driver(super::normal(2));
    let now = timing().primary_timeout;
    peer_exit(&mut primary, 2, now);
    peer_exit(&mut backup, 1, now);
    persist(&mut primary, now);
    persist(&mut backup, now);
    let primary_start = start(&mut primary, now);
    let backup_start = start(&mut backup, now);
    primary.receive(node(2), backup_start, now).unwrap();
    backup.receive(node(1), primary_start, now).unwrap();
    assert_eq!(primary.poll(now).unwrap(), None);
    let Some(Action::Send { to, message }) = backup.poll(now).unwrap() else {
        panic!("second phase report")
    };
    assert_eq!(to, node(1));
    primary.receive(node(2), message, now).unwrap();
    primary.select(|_, _| None).unwrap();
    (primary, backup, now)
}

#[test]
fn abandoned_installation_preserves_commit_floor_and_rejects_old_publication() {
    let (mut primary, _, now) = selected_pair_with_commit(true);
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    primary
        .receive(
            node(2),
            Control::StartViewChange(StartViewChange {
                scope: Scope {
                    view: 4,
                    ..ticket.scope()
                },
            }),
            now,
        )
        .unwrap();
    primary.complete_abandon(ticket, now).unwrap();
    assert!(primary.normal().is_none());
    assert!(primary.installation_ticket().is_none());
    assert!(primary.begin_activation().is_err());
    assert!(
        primary
            .complete_installation(ticket, ticket.committed(), now)
            .is_err()
    );
    let Some(Action::PersistPromise(promise)) = primary.poll(now).unwrap() else {
        panic!("must persist a later promise, never reuse the abandoned view");
    };
    assert_eq!(promise.scope().view, 4);
    assert_eq!(promise.generation(), ticket.previous_generation());
    assert_eq!(promise.log().last_normal_view, 0);
    assert_eq!(promise.log().committed, ticket.protected_committed());
    assert_eq!(promise.log().committed, operation().prefix());
}

#[test]
fn previously_committed_tail_still_requires_new_view_backup_before_primary_activation() {
    let (mut primary, _, now) = selected_pair_with_commit(true);
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    assert_eq!(ticket.committed(), ticket.accepted());
    primary
        .complete_installation(ticket, ticket.committed(), now)
        .unwrap();
    assert!(primary.begin_activation().is_err());
    primary
        .receive(
            node(2),
            Control::PrepareOk {
                ack: ozzy_replication::PrepareOk {
                    scope: primary.scope(),
                    durable: operation().prefix(),
                },
            },
            now,
        )
        .unwrap();
    let activation = primary.begin_activation().unwrap();
    primary.complete_activation(activation).unwrap();
    assert!(primary.normal().unwrap().snapshot().ready_for_appends);
}

#[test]
fn activation_ticket_requires_new_view_quorum_and_rejects_late_completion() {
    let (mut primary, _, now) = selected_pair();
    assert!(primary.begin_activation().is_err());
    let installed = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    primary.validate_install_suffix(&[operation()]).unwrap();
    primary
        .complete_installation(installed, Prefix::GENESIS, now)
        .unwrap();
    assert!(primary.begin_activation().is_err());
    primary
        .receive(
            node(2),
            Control::PrepareOk {
                ack: ozzy_replication::PrepareOk {
                    scope: primary.scope(),
                    durable: operation().prefix(),
                },
            },
            now,
        )
        .unwrap();
    let activation = primary.begin_activation().unwrap();
    assert_eq!(activation.local(), node(1));
    assert_eq!(activation.generation(), installed.generation());
    assert_eq!(activation.through(), operation().prefix());
    assert_eq!(activation.applied(), Prefix::GENESIS);
    peer_exit(&mut primary, 2, now + timing().max_election_timeout);
    primary.poll(now + timing().max_election_timeout).unwrap();
    assert!(primary.complete_activation(activation).is_err());
    assert!(primary.normal().is_none());
}

#[test]
fn newer_view_during_installation_never_exposes_intermediate_normal_authority() {
    let (mut primary, _, now) = selected_pair();
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    assert!(primary.normal().is_none());
    assert_eq!(primary.installation_ticket(), Some(ticket));
    primary.validate_install_suffix(&[operation()]).unwrap();
    primary
        .receive(
            node(2),
            Control::StartViewChange(StartViewChange {
                scope: Scope {
                    view: 4,
                    ..configuration().scope()
                },
            }),
            now,
        )
        .unwrap();
    assert_eq!(primary.scope().view, 4); // Durable first-phase request fences immediately.
    primary
        .receive(
            node(0),
            Control::StartViewChange(StartViewChange {
                scope: Scope {
                    view: 4,
                    ..configuration().scope()
                },
            }),
            now,
        )
        .unwrap();
    assert_eq!(primary.scope().view, 4);
    assert_eq!(primary.poll(now).unwrap(), None); // Publication must settle first.
    primary
        .complete_installation(ticket, Prefix::GENESIS, now)
        .unwrap();
    assert!(primary.normal().is_none());
    assert_eq!(primary.installation_ticket(), None);
    assert_eq!(primary.scope().view, 4);
    let Some(Action::PersistPromise(promise)) = primary.poll(now).unwrap() else {
        panic!("newer view needs a separate durable promise")
    };
    assert_eq!(promise.scope().view, 4);
    assert_eq!(promise.log().last_normal_view, 1);
    assert_eq!(promise.log().accepted, operation().prefix());
    assert_eq!(promise.log().committed, Prefix::GENESIS);
    assert!(
        primary
            .complete_installation(ticket, Prefix::GENESIS, now)
            .is_err()
    );
}

/// A copy that installs view 1 hears of view 4 and has not promised it. It
/// supports leaving view 1 but claims nothing about view 4: neither its
/// durable fence nor, with a slow disk, the wish to leave it.
#[test]
fn an_installing_copy_claims_no_view_it_has_not_promised() {
    let (mut primary, _, now) = selected_pair();
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    primary.validate_install_suffix(&[operation()]).unwrap();
    let view = |view| Scope {
        view,
        ..configuration().scope()
    };
    let start = Control::StartViewChange(StartViewChange { scope: view(4) });
    primary.receive(node(0), start, now).unwrap();
    assert_eq!(primary.scope(), view(4));
    let exit = Control::ExitView(view(1));
    primary.receive(node(2), exit, now).unwrap();
    assert_eq!(
        primary.poll(now).unwrap(),
        Some(Action::Send {
            to: node(2),
            message: exit,
        })
    );
    let late = now + timing().max_election_timeout;
    assert_eq!(primary.poll(late).unwrap(), None);
    // The installation settles, then the promise of view 4 goes first.
    primary
        .complete_installation(ticket, Prefix::GENESIS, late)
        .unwrap();
    assert!(matches!(
        primary.poll(late).unwrap(),
        Some(Action::PersistPromise(promise)) if promise.scope() == view(4)
    ));
}

#[test]
fn lost_start_view_retries_then_installed_quorum_releases_fresh_admission() {
    let (mut primary, mut backup, now) = selected_pair();
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    let outsider = Control::ExitView(Scope {
        view: 99,
        ..configuration().scope()
    });
    primary
        .receive(node(0), wire_control(0, outsider), now)
        .unwrap();
    backup
        .receive(node(0), wire_control(0, outsider), now)
        .unwrap();
    assert_eq!(primary.scope().view, 1);
    assert_eq!(backup.scope().view, 1);
    primary.validate_install_suffix(&[operation()]).unwrap();
    primary
        .complete_installation(ticket, Prefix::GENESIS, now)
        .unwrap();
    assert!(!primary.normal().unwrap().snapshot().ready_for_appends);
    let Some(Action::Broadcast(Control::StartView(start))) = primary.poll(now).unwrap() else {
        panic!("published primary must announce installed view")
    }; // Drop first START_VIEW.
    assert!(matches!(
        primary.poll(now).unwrap(),
        Some(Action::Broadcast(Control::Commit(_)))
    ));
    assert_eq!(primary.poll(now).unwrap(), None);
    let now = now + timing().heartbeat;
    assert_eq!(
        primary.poll(now).unwrap(),
        Some(Action::Broadcast(Control::StartView(start)))
    );
    assert_eq!(
        backup
            .receive(node(1), Control::StartView(start), now)
            .unwrap(),
        Some(start)
    );
    let installed = backup
        .begin_install(Some(received(start)), JournalGeneration(20), |_, _| None)
        .unwrap();
    assert!(backup.normal().is_none());
    backup.validate_install_suffix(&[operation()]).unwrap();
    backup
        .complete_installation(installed, Prefix::GENESIS, now)
        .unwrap();
    let ack = backup.normal().unwrap().acknowledgment().unwrap();
    assert_eq!(ack.scope.view, 1);
    assert_eq!(ack.durable, operation().prefix());
    primary
        .receive(node(2), Control::PrepareOk { ack }, now)
        .unwrap();
    assert_eq!(
        primary.normal().unwrap().snapshot().committed,
        operation().prefix()
    );
    assert!(!primary.normal().unwrap().snapshot().ready_for_appends);
    assert_eq!(
        primary.begin_validation(),
        Err(DriverError::Replication(
            ReplicationError::ActivationPending
        ))
    );
    primary.apply_through(operation().prefix()).unwrap();
    assert!(primary.normal().unwrap().snapshot().ready_for_appends);
    let Some(Action::Broadcast(commit @ Control::Commit(_))) = primary.poll(now).unwrap() else {
        panic!("paired heartbeat announces current commit")
    };
    backup.receive(node(1), commit, now).unwrap();
    backup.apply_through(operation().prefix()).unwrap();
    assert!(backup.normal().unwrap().snapshot().ready_for_appends);
}

/// Node 2 installed the log node 1 was elected with, one operation that
/// nobody has announced as committed yet.
fn installed_backup() -> (ReplicaDriver, ozzy_replication::StartView, Duration) {
    let (mut primary, mut backup, now) = selected_pair();
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    primary.validate_install_suffix(&[operation()]).unwrap();
    primary
        .complete_installation(ticket, Prefix::GENESIS, now)
        .unwrap();
    let start = primary.normal().unwrap().start_view().unwrap().unwrap();
    // Every backup of an elected view installs the whole selected log.
    assert_eq!(
        primary.normal().unwrap().replay_floor().unwrap(),
        start.accepted
    );
    let ticket = backup
        .begin_install(Some(received(start)), JournalGeneration(20), |_, _| None)
        .unwrap();
    backup.validate_install_suffix(&[operation()]).unwrap();
    backup
        .complete_installation(ticket, Prefix::GENESIS, now)
        .unwrap();
    (backup, start, now)
}

/// The primary committed the installed log and more, stopped cleanly, and
/// resumed the view before this backup heard of any of it. It then announces
/// only commits past the backup's log. They cover all of that log, and the
/// backup must take it: only then does it accept the rest.
#[test]
fn an_installed_backup_takes_its_log_from_a_commit_past_it() {
    let (mut backup, start, now) = installed_backup();
    let ahead = Control::Commit(ozzy_replication::Commit {
        scope: start.scope,
        committed: barrier(2, 11, operation().prefix().digest).prefix(),
    });
    assert_eq!(
        backup.receive(node(1), ahead, now),
        Err(DriverError::Replication(ReplicationError::HistoryGap))
    );
    let snapshot = backup.normal().unwrap().snapshot();
    assert_eq!(snapshot.committed, operation().prefix());
    let activation = backup.begin_activation().unwrap();
    assert_eq!(activation.through(), operation().prefix());
    backup.complete_activation(activation).unwrap();
    assert!(backup.normal().unwrap().snapshot().ready_for_appends);
}

#[test]
fn installed_backup_takes_a_resumed_primarys_descriptor_without_reinstalling() {
    let (mut backup, start, now) = installed_backup();
    let before = backup.normal().unwrap().snapshot();
    assert_eq!(
        backup
            .receive(node(1), Control::StartView(start), now)
            .unwrap(),
        None
    );
    assert_eq!(backup.normal().unwrap().snapshot(), before);
    assert_eq!(
        backup.normal().unwrap().acknowledgment().unwrap().durable,
        operation().prefix()
    );
    assert_eq!(backup.installation_ticket(), None);
    let conflicting = ozzy_replication::StartView {
        generation: JournalGeneration(99),
        ..start
    };
    // A primary that resumed the view after a clean stop announces its
    // own log under a new writer incarnation.
    assert_eq!(
        backup
            .receive(node(1), Control::StartView(conflicting), now)
            .unwrap(),
        None
    );
    assert_eq!(backup.normal().unwrap().snapshot(), before);
    assert_eq!(backup.installation_ticket(), None);
    assert_eq!(
        backup.normal().unwrap().acknowledgment().unwrap().durable,
        operation().prefix()
    );
}

#[test]
fn timed_out_installation_settles_before_new_promise_and_old_writer_cannot_fault_it() {
    let (mut primary, _, now) = selected_pair();
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    primary.validate_install_suffix(&[operation()]).unwrap();
    assert!(primary.fail_io(ticket.previous_generation()).is_err());
    let later = now + timing().election_timeout;
    peer_exit(&mut primary, 2, later);
    assert_eq!(primary.poll(later).unwrap(), None);
    assert_eq!(primary.scope().view, 2);
    primary
        .complete_installation(ticket, Prefix::GENESIS, later)
        .unwrap();
    assert!(primary.normal().is_none());
    assert!(matches!(
        primary.poll(later).unwrap(),
        Some(Action::PersistPromise(_))
    ));
}

#[test]
fn failed_installation_never_reuses_old_role_or_emits_election_actions() {
    let (mut primary, _, now) = selected_pair();
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    primary.validate_install_suffix(&[operation()]).unwrap();
    primary.fail_io(ticket.generation()).unwrap();
    assert!(primary.poll(now).is_err());
    assert!(primary.poll(now + timing().election_timeout).is_err());
    assert!(
        primary
            .complete_installation(ticket, Prefix::GENESIS, now + timing().election_timeout)
            .is_err()
    );
    assert!(primary.normal().is_none());
}

#[test]
fn selected_tail_activation_uses_recovery_deadline_not_steady_state_timeout() {
    let (mut primary, mut backup, now) = selected_pair();
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    primary.validate_install_suffix(&[operation()]).unwrap();
    primary
        .complete_installation(ticket, Prefix::GENESIS, now)
        .unwrap();
    let start = primary.normal().unwrap().start_view().unwrap().unwrap();
    let later = now + timing().primary_timeout;
    assert!(matches!(
        primary.poll(later).unwrap(),
        Some(Action::Broadcast(Control::StartView(_)))
    ));
    let installed = backup
        .begin_install(Some(received(start)), JournalGeneration(20), |_, _| None)
        .unwrap();
    backup.validate_install_suffix(&[operation()]).unwrap();
    backup
        .complete_installation(installed, Prefix::GENESIS, later)
        .unwrap();
    primary
        .receive(
            node(2),
            Control::PrepareOk {
                ack: backup.normal().unwrap().acknowledgment().unwrap(),
            },
            later,
        )
        .unwrap();
    let after_application_io = later + timing().primary_timeout;
    assert!(matches!(
        primary.poll(after_application_io).unwrap(),
        Some(Action::Broadcast(Control::Commit(_)))
    ));
    assert!(!primary.normal().unwrap().snapshot().ready_for_appends);
    primary.apply_through(operation().prefix()).unwrap();
    assert!(primary.normal().unwrap().snapshot().ready_for_appends);
}

#[test]
fn stalled_selected_tail_still_fences_at_the_recovery_deadline() {
    let (mut primary, _, now) = selected_pair();
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    primary.validate_install_suffix(&[operation()]).unwrap();
    primary
        .complete_installation(ticket, Prefix::GENESIS, now)
        .unwrap();
    peer_exit(&mut primary, 2, now + timing().election_timeout);
    assert!(matches!(
        primary.poll(now + timing().election_timeout).unwrap(),
        Some(Action::PersistPromise(_))
    ));
    assert!(primary.normal().is_none());
    assert_eq!(primary.scope().view, 2);
}

#[test]
fn installation_progress_keeps_its_view_until_one_delay_after_the_last() {
    let (mut primary, _, now) = selected_pair();
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    // Chunks staged more often than the election delay: the other voter's
    // suspicion finds no partner, long past the first deadline.
    let step = timing().election_timeout / 2;
    let mut at = now;
    for _ in 0..8 {
        at += step;
        primary.history_progress(at).unwrap();
        peer_exit(&mut primary, 2, at);
        assert_eq!(primary.poll(at).unwrap(), None);
        assert_eq!(primary.scope().view, 1);
    }
    primary.validate_install_suffix(&[operation()]).unwrap();
    // Progress stops; one delay later local suspicion joins the peer's.
    let stalled = at + timing().election_timeout;
    assert_eq!(primary.poll(at + step).unwrap(), None);
    assert_eq!(primary.scope().view, 1);
    peer_exit(&mut primary, 2, stalled);
    assert_eq!(primary.poll(stalled).unwrap(), None);
    assert_eq!(primary.scope().view, 2);
    primary
        .complete_installation(ticket, Prefix::GENESIS, stalled)
        .unwrap();
    assert!(primary.normal().is_none());
}

#[test]
fn an_installing_backup_withdraws_suspicion_until_its_installation_stalls() {
    let (mut primary, mut backup, now) = selected_pair();
    // The backup times out while the primary selects.
    let late = now + timing().max_election_timeout;
    let suspicion = Some(Action::Broadcast(Control::ExitView(backup.scope())));
    assert_eq!(backup.poll(late).unwrap(), suspicion);
    let ticket = primary
        .begin_install(None, JournalGeneration(10), |_, _| None)
        .unwrap();
    primary.validate_install_suffix(&[operation()]).unwrap();
    primary
        .complete_installation(ticket, Prefix::GENESIS, late)
        .unwrap();
    let Some(Action::Broadcast(Control::StartView(start))) = primary.poll(late).unwrap() else {
        panic!("published primary must announce installed view")
    };
    assert_eq!(
        backup
            .receive(node(1), Control::StartView(start), late)
            .unwrap(),
        Some(start)
    );
    let installed = backup
        .begin_install(Some(received(start)), JournalGeneration(20), |_, _| None)
        .unwrap();
    // The old timeout neither repeats nor joins the primary's own.
    let at = late + timing().retransmit;
    assert_eq!(backup.poll(at).unwrap(), None);
    peer_exit(&mut backup, 1, at);
    assert_eq!(backup.scope().view, 1);
    // A stall raises suspicion again; the next staged chunk withdraws it.
    let stalled = late + timing().max_election_timeout;
    assert_eq!(backup.poll(stalled).unwrap(), suspicion);
    backup.history_progress(stalled).unwrap();
    assert_eq!(backup.poll(stalled + timing().retransmit).unwrap(), None);
    backup.validate_install_suffix(&[operation()]).unwrap();
    backup
        .complete_installation(installed, Prefix::GENESIS, stalled + timing().retransmit)
        .unwrap();
    assert_eq!(backup.normal().unwrap().scope().view, 1);
}

/// A backup of view 4 whose disk holds one accepted, uncommitted operation.
fn restarted_backup() -> ReplicaDriver {
    restarted(recover(2, recovered()))
}

/// An intact restarted backup installs its own log in the view it last
/// installed and votes there again: it acknowledges its stored tail, takes
/// the primary's own descriptor, and commits on the primary's word.
#[test]
fn a_restarted_backup_rejoins_its_installed_view_from_its_own_log() {
    let now = Duration::from_millis(5);
    let mut backup = restarted_backup();
    assert!(backup.rejoin_pending());
    assert_eq!(backup.poll(now).unwrap(), None, "no promise of view 5");
    let ticket = backup.begin_rejoin_install(JournalGeneration(102)).unwrap();
    assert!(ticket.rejoins() && !backup.rejoin_pending());
    assert_eq!(ticket.scope().view, 4);
    assert_eq!(backup.scope().view, 4);
    assert_eq!(ticket.source().voter, node(2));
    assert_eq!(ticket.accepted(), operation().prefix());
    assert_eq!(
        (ticket.committed(), ticket.retained()),
        (Prefix::GENESIS, Prefix::GENESIS)
    );
    backup.validate_install_suffix(&[operation()]).unwrap();
    backup
        .complete_installation(ticket, Prefix::GENESIS, now)
        .unwrap();
    let normal = backup.normal().unwrap();
    assert_eq!(normal.scope().view, 4);
    assert_eq!(
        normal.acknowledgment().unwrap().durable,
        operation().prefix()
    );
    let scope = normal.scope();
    let start = ozzy_replication::StartView {
        scope,
        generation: JournalGeneration(77),
        accepted: Prefix::GENESIS,
        committed: Prefix::GENESIS,
    };
    backup
        .receive(node(1), Control::StartView(start), now)
        .unwrap();
    let commit = ozzy_replication::Commit {
        scope,
        committed: operation().prefix(),
    };
    backup
        .receive(node(1), Control::Commit(commit), now)
        .unwrap();
    assert_eq!(
        backup.normal().unwrap().snapshot().committed,
        operation().prefix()
    );
}

/// The right to rejoin lapses at the election deadline, or as soon as a
/// peer shows a later view. Then the ordinary election runs.
#[test]
fn a_restarted_backup_that_cannot_rejoin_asks_for_the_next_view() {
    let mut waiting = restarted_backup();
    let deadline = timing().election_timeout;
    assert_eq!(waiting.next_deadline(), Some(timing().retransmit));
    let before = deadline.checked_sub(Duration::from_nanos(1)).unwrap();
    assert_eq!(waiting.poll(before).unwrap(), None);
    let Some(Action::PersistPromise(promise)) = waiting.poll(deadline).unwrap() else {
        panic!("the lapsed backup promises the next view");
    };
    assert_eq!(promise.scope().view, 5);
    assert!(!waiting.rejoin_pending());
    assert!(
        waiting
            .begin_rejoin_install(JournalGeneration(102))
            .is_err()
    );

    let mut fenced = restarted_backup();
    let later = StartViewChange {
        scope: Scope {
            view: 6,
            ..configuration().scope()
        },
    };
    fenced
        .receive(node(0), Control::StartViewChange(later), Duration::ZERO)
        .unwrap();
    assert!(!fenced.rejoin_pending());
    assert_eq!(fenced.scope().view, 6);
}

/// Failed elections lengthen the time the next one gets. A view that serves
/// ends that, also when its log needs no commit any more to be ready.
#[test]
fn a_view_installed_with_everything_committed_ends_the_election_backoff() {
    let mut backup = driver(normal(2));
    let mut now = timing().primary_timeout;
    for view in 1..=4 {
        peer_exit(&mut backup, 0, now);
        persist(&mut backup, now);
        assert_eq!(backup.scope().view, view);
        if view < 4 {
            now += timing().max_election_timeout;
        }
    }
    let start = ozzy_replication::StartView {
        scope: backup.scope(),
        generation: JournalGeneration(10),
        accepted: Prefix::GENESIS,
        committed: Prefix::GENESIS,
    };
    let ticket = backup
        .begin_install(Some(received(start)), JournalGeneration(20), |_, _| None)
        .unwrap();
    backup
        .complete_installation(ticket, Prefix::GENESIS, now)
        .unwrap();
    let activation = backup.begin_activation().unwrap();
    backup.complete_activation(activation).unwrap();
    assert!(backup.normal().unwrap().snapshot().ready_for_appends);

    now += timing().primary_timeout;
    peer_exit(&mut backup, 0, now);
    persist(&mut backup, now);
    assert_eq!(backup.scope().view, 5);
    let gives_up = now + timing().election_timeout;
    let asks = (0..4).any(|_| {
        matches!(
            backup.poll(gives_up).unwrap(),
            Some(Action::Broadcast(Control::ExitView(_)))
        )
    });
    assert!(asks, "the next election waits longer than the first one");
}
