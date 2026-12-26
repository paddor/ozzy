use super::*;
use crate::replica_journal::InstallationConfig;
use ozzy_journal::operation::{CanonicalOperation, OperationKind, logical_operation_digest};
use ozzy_journal_segment::{BodyEncoding, LogPosition};
use ozzy_proto::RequestId;
use ozzy_replication::{
    HistoryEvidence, InstallTicket, LogSource, OpNumber, ReceivedStart,
    driver::{Action, ReplicaDriver},
    recovery::{RecoveryLog, RecoveryResponse},
    wire::{Control, FetchOps},
};

mod checkpoint;

/// When a restarted voter may no longer rejoin its view: its election
/// timeout.
const LAPSED: Duration = Duration::from_secs(2);

struct Voter {
    config: OwnedConfig,
    journal: OwnedJournal,
    driver: ReplicaDriver,
    source: LogSource,
}

fn voter(controller: &mut Controller, io: Local, index: u8, count: u8) -> Voter {
    let mut config = config(&format!("/broker-{index}"), 7);
    config.identity.replica_node_id = NodeId::from_bytes([index + 1; 16]);
    config.delay = Some(crate::replica_journal::DelayLimits::new(16));
    let (mut journal, _) = drive(
        controller,
        OwnedJournal::format_new(
            config.clone(),
            io.clone(),
            JournalGeneration(u128::from(index) + 1),
            32768,
        ),
    )
    .unwrap();
    // Seed pre-restart storage through the production async segment engine.
    // Normal APPEND admission is tested separately, not bypassed by this fixture.
    let stored = journal.journal.ready_mut().unwrap();
    drive(controller, async {
        let mut end = Prefix::GENESIS;
        let mut committed = LogPosition::GENESIS;
        for number in 1..=count {
            let bytes = [number; 16];
            let operation = CanonicalOperation {
                group_id: config.identity.group_id,
                configuration_epoch: 1,
                original_view: 0,
                op_number: u64::from(number),
                previous_digest: end.digest,
                kind: OperationKind::Barrier,
                body: &bytes,
            };
            end = Prefix {
                op: OpNumber(u64::from(number)),
                digest: logical_operation_digest(&operation),
            };
            let written = stored
                .append(&[operation], BodyEncoding::Raw)
                .await
                .unwrap();
            stored.sync_through(written).await.unwrap();
            if number == 1 {
                committed = crate::replica_journal::authority::position(end);
            }
        }
        stored.publish_durable_progress().await.unwrap();
        let mut next = stored.manifest().clone();
        next.parent_generation = next.generation;
        next.generation += 1;
        next.accepted = crate::replica_journal::authority::position(end);
        next.committed = committed;
        stored.install_metadata(next).await.unwrap();
    });
    drive(controller, journal.shutdown()).unwrap();
    // The retained tail exceeds both the transfer and live transition window.
    config.append_limits.max_operations = 1;
    config.recovery.accepted_transitions = 1;
    config.writeback.max_operations = 1;
    let (mut journal, startup) = drive(
        controller,
        OwnedJournal::open(
            config.clone(),
            io,
            JournalGeneration(u128::from(index) + 11),
        ),
    )
    .unwrap();
    let source = LogSource {
        voter: config.identity.replica_node_id,
        generation: startup.generation(),
        accepted: startup.recovered().unwrap().log.accepted,
    };
    let mut driver = startup
        .into_driver(Duration::ZERO, timing(), config.append_limits)
        .unwrap();
    // These voters take part in an election, not a rejoin.
    let Some(Action::PersistPromise(ticket)) = driver.poll(LAPSED).unwrap() else {
        panic!("restart requires promise")
    };
    driver
        .complete_promise(drive(controller, journal.persist_promise(ticket)).unwrap())
        .unwrap();
    journal.capture_history(source).unwrap();
    Voter {
        config,
        journal,
        driver,
        source,
    }
}

fn selected(controller: &mut Controller, io: Local) -> (Voter, Voter) {
    selected_from(controller, io, (3, 2))
}

/// An election the first voter wins, with `counts` stored operations each.
fn selected_from(controller: &mut Controller, io: Local, counts: (u8, u8)) -> (Voter, Voter) {
    let mut primary = voter(controller, io.clone(), 1, counts.0);
    let mut backup = voter(controller, io, 2, counts.1);
    let Some(Action::Broadcast(left)) = primary.driver.poll(LAPSED).unwrap() else {
        panic!("start")
    };
    let Some(Action::Broadcast(right)) = backup.driver.poll(LAPSED).unwrap() else {
        panic!("start")
    };
    primary
        .driver
        .receive(backup.source.voter, right, LAPSED)
        .unwrap();
    backup
        .driver
        .receive(primary.source.voter, left, LAPSED)
        .unwrap();
    assert_eq!(primary.driver.poll(LAPSED).unwrap(), None);
    let Some(Action::Send { to, message }) = backup.driver.poll(LAPSED).unwrap() else {
        panic!("report")
    };
    assert_eq!(to, primary.source.voter);
    primary
        .driver
        .receive(backup.source.voter, message, LAPSED)
        .unwrap();
    let common = drive(
        controller,
        primary
            .journal
            .history_position(primary.source, backup.source.accepted.op),
    )
    .unwrap();
    assert_eq!(common.position, Some(backup.source.accepted));
    let protected = drive(
        controller,
        primary
            .journal
            .history_position(primary.source, OpNumber(1)),
    )
    .unwrap();
    let result = primary
        .driver
        .select(|source, expected: ozzy_replication::Prefix| {
            [common, protected]
                .iter()
                .find(|entry| source == entry.source && expected.op == entry.op)
                .and_then(|entry| entry.position)
                .map(|position| HistoryEvidence::Digest(position.digest))
        })
        .unwrap();
    assert_eq!(result.source(), primary.source);
    (primary, backup)
}

fn policy() -> InstallationConfig {
    InstallationConfig {
        segment_capacity: 16384,
        body_encoding: BodyEncoding::Raw,
        max_staged_bytes: 128 * 1024,
        max_orphan_probes: 16,
    }
}

/// The policy of a store that keeps the primary's segment size.
fn kept_policy() -> InstallationConfig {
    InstallationConfig {
        segment_capacity: 32768,
        ..policy()
    }
}

fn request(ticket: &InstallTicket) -> FetchOps {
    FetchOps {
        scope: ticket.scope(),
        request_id: RequestId::from_bytes([71; 16]),
        source: ticket.source(),
        predecessor: ticket.retained(),
        max_operations: 1,
        max_body_bytes: 8192,
    }
}

fn stage_local(controller: &mut Controller, voter: &mut Voter) -> InstallTicket {
    stage_local_with(controller, voter, policy())
}

fn stage_local_with(
    controller: &mut Controller,
    voter: &mut Voter,
    config: InstallationConfig,
) -> InstallTicket {
    let ticket = voter
        .driver
        .begin_install(None, JournalGeneration(101), |_, _| None)
        .unwrap();
    drive(controller, voter.journal.begin_installation(ticket, config))
        .unwrap()
        .unwrap();
    let mut fetch = request(&ticket);
    let mut buffer = voter.journal.lease_append_buffer().unwrap();
    while fetch.predecessor != ticket.accepted() {
        let history = drive(controller, voter.journal.fetch_history(fetch, buffer)).unwrap();
        assert_eq!(history.request(), fetch);
        let chunk = drive(
            controller,
            voter.journal.install_chunk(ticket, history.into_buffer()),
        )
        .unwrap()
        .unwrap();
        if !chunk.prepared().is_empty() {
            voter
                .driver
                .validate_install_suffix(chunk.prepared())
                .unwrap();
        }
        fetch.predecessor = chunk.end();
        buffer = chunk.into_buffer();
        buffer.clear();
    }
    ticket
}

fn finish(controller: &mut Controller, voter: &mut Voter, ticket: &InstallTicket) {
    let installed = drive(controller, voter.journal.finish_installation(*ticket))
        .unwrap()
        .unwrap();
    assert_eq!(installed.applied(), ticket.committed());
    assert!(voter.journal.images().is_err());
    // The commit point is recorded under the installed view only.
    let view = ticket.scope().view;
    let ends = voter.journal.installed_ends.as_ref().unwrap();
    let images = voter.journal.selected.as_ref().unwrap().committed_images();
    for (partition, state) in images.committed().partitions() {
        assert_eq!(ends.end(view, partition), Some(state.next_offset));
        assert_eq!(ends.end(view + 1, partition), None);
    }
    voter
        .driver
        .complete_installation(installed.ticket(), installed.applied(), LAPSED)
        .unwrap();
}

fn installed_pair(controller: &mut Controller, io: Local) -> (Voter, Voter) {
    let (mut primary, mut backup) = selected(controller, io);
    let ticket = stage_local(controller, &mut primary);
    finish(controller, &mut primary, &ticket);
    assert!(primary.driver.begin_activation().is_err());
    assert!(primary.driver.begin_validation().is_err());
    // Old generation remains readable after replacement publication.
    let old = drive(
        controller,
        primary
            .journal
            .history_position(primary.source, primary.source.accepted.op),
    )
    .unwrap();
    assert_eq!(old.position, Some(primary.source.accepted));
    primary.journal.release_history(primary.source).unwrap();
    let start = primary
        .driver
        .normal()
        .unwrap()
        .start_view()
        .unwrap()
        .unwrap();
    let source = LogSource {
        voter: primary.source.voter,
        generation: start.generation,
        accepted: start.accepted,
    };
    primary.journal.capture_history(source).unwrap();
    let protected = drive(
        controller,
        primary.journal.history_position(source, start.committed.op),
    )
    .unwrap();
    backup
        .driver
        .receive(primary.source.voter, Control::StartView(start), LAPSED)
        .unwrap();
    let ticket = backup
        .driver
        .begin_install(
            Some(ReceivedStart {
                from: primary.source.voter,
                start,
            }),
            JournalGeneration(102),
            |source, expected: ozzy_replication::Prefix| {
                (source == protected.source && expected.op == protected.op)
                    .then(|| HistoryEvidence::Digest(protected.position.unwrap().digest))
            },
        )
        .unwrap();
    drive(
        controller,
        backup.journal.begin_installation(ticket, policy()),
    )
    .unwrap()
    .unwrap();
    let mut fetch = request(&ticket);
    let mut output = primary.journal.lease_append_buffer().unwrap();
    let mut input = backup.journal.lease_append_buffer().unwrap();
    while fetch.predecessor != ticket.accepted() {
        let history = drive(controller, primary.journal.fetch_history(fetch, output)).unwrap();
        for operation in history.buffer().operations() {
            input.push(operation).unwrap();
        }
        let chunk = drive(controller, backup.journal.install_chunk(ticket, input))
            .unwrap()
            .unwrap();
        if !chunk.prepared().is_empty() {
            backup
                .driver
                .validate_install_suffix(chunk.prepared())
                .unwrap();
        }
        fetch.predecessor = chunk.end();
        input = chunk.into_buffer();
        input.clear();
        output = history.into_buffer();
        output.clear();
    }
    finish(controller, &mut backup, &ticket);
    let normal = backup.driver.normal().unwrap();
    let confirmation = Control::PrepareOk {
        ack: normal.acknowledgment().unwrap(),
    };
    primary
        .driver
        .receive(backup.source.voter, confirmation, LAPSED)
        .unwrap();
    (primary, backup)
}

#[test]
fn owned_selected_history_requires_new_view_agreement_and_exact_activation() {
    let (mut controller, io) = setup();
    let (mut primary, mut backup) = installed_pair(&mut controller, io.clone());
    let ticket = primary.driver.begin_activation().unwrap();
    let completed = drive(&mut controller, primary.journal.activate_installed(ticket)).unwrap();
    primary.driver.complete_activation(completed).unwrap();
    assert!(
        primary
            .driver
            .normal()
            .unwrap()
            .snapshot()
            .ready_for_appends
    );
    assert_eq!(primary.journal.images().unwrap().committed().revision(), 3);
    let commit = primary.driver.normal().unwrap().announcement().unwrap();
    backup
        .driver
        .receive(primary.source.voter, Control::Commit(commit), LAPSED)
        .unwrap();
    let ticket = backup.driver.begin_activation().unwrap();
    backup
        .driver
        .complete_activation(
            drive(&mut controller, backup.journal.activate_installed(ticket)).unwrap(),
        )
        .unwrap();
    assert_eq!(backup.journal.images().unwrap().committed().revision(), 3);
    for voter in std::iter::once(primary).chain(std::iter::once(backup)) {
        drive(&mut controller, voter.journal.shutdown()).unwrap();
        let (journal, startup) = drive(
            &mut controller,
            OwnedJournal::open(voter.config, io.clone(), JournalGeneration(200)),
        )
        .unwrap();
        assert_eq!(startup.recovered().unwrap().log.committed, commit.committed);
        assert!(journal.images().is_err());
        drive(&mut controller, journal.shutdown()).unwrap();
    }
}

/// The first backup of a view may need the primary's log before it can become
/// one. The primary pins that log once it installed the view, and the pin lasts
/// when the view becomes active.
#[test]
fn owned_primary_pins_its_log_from_the_installation_on() {
    let nonce = RequestId::from_bytes([91; 16]);
    let (mut controller, io) = setup();
    let (mut primary, _backup) = selected(&mut controller, io);
    let promised = RecoveryResponse {
        scope: primary.driver.scope(),
        nonce,
        primary: Some(RecoveryLog {
            generation: primary.source.generation,
            accepted: primary.source.accepted,
            committed: Prefix::GENESIS,
            checkpoint: None,
        }),
    };
    let requester = NodeId::from_bytes([3; 16]);
    let refused = primary.journal.pin_recovery(requester, promised);
    assert!(matches!(
        drive(&mut controller, refused),
        Err(JournalError::HistorySourceMismatch)
    ));
    assert!(!primary.journal.is_faulted());

    let (mut controller, io) = setup();
    let (mut primary, _backup) = installed_pair(&mut controller, io);
    assert!(primary.journal.images().is_err());
    let normal = primary.driver.normal().unwrap();
    let response = RecoveryResponse::for_voter(normal, normal.scope(), nonce).unwrap();
    let pin = primary.journal.pin_recovery(requester, response);
    let pin = drive(&mut controller, pin).unwrap();
    let ticket = primary.driver.begin_activation().unwrap();
    drive(&mut controller, primary.journal.activate_installed(ticket)).unwrap();
    let mut fetch = FetchOps {
        scope: response.scope,
        request_id: nonce,
        source: pin.source(),
        predecessor: Prefix::GENESIS,
        max_operations: 1,
        max_body_bytes: 8192,
    };
    while fetch.predecessor != response.primary.unwrap().accepted {
        let buffer = primary.journal.lease_append_buffer().unwrap();
        let read = primary.journal.prepare_recovery_read(pin, fetch, buffer);
        let done = drive(&mut controller, read.unwrap().read());
        let fetched = primary.journal.complete_recovery_read(done).unwrap();
        fetch.predecessor = fetched.end();
    }
    primary.journal.release_recovery(pin).unwrap();
}

#[test]
fn owned_aborted_installation_keeps_old_promise_history_and_arena() {
    let (mut controller, io) = setup();
    let (mut voter, _) = selected(&mut controller, io);
    let ticket = stage_local(&mut controller, &mut voter);
    assert_eq!(
        drive(&mut controller, voter.journal.abort_installation(ticket)).unwrap(),
        ticket
    );
    assert_eq!(
        voter
            .journal
            .journal
            .ready()
            .unwrap()
            .writer()
            .durable_position()
            .generation(),
        voter.source.generation
    );
    assert_eq!(voter.journal.scope().view, 1);
    let found = drive(
        &mut controller,
        voter
            .journal
            .history_position(voter.source, voter.source.accepted.op),
    )
    .unwrap();
    assert_eq!(found.position, Some(voter.source.accepted));
    assert!(voter.journal.images().is_err());
    // The same core ticket and old generation still select an unpublished attempt.
    drive(
        &mut controller,
        voter.journal.begin_installation(ticket, policy()),
    )
    .unwrap()
    .unwrap();
    drive(&mut controller, voter.journal.abort_installation(ticket)).unwrap();
    drive(&mut controller, voter.journal.shutdown()).unwrap();
}

/// A crash leaves what the copy staged for a view or for a checkpoint. The next
/// view may come before a cleanup does.
#[test]
fn owned_installation_begins_past_any_number_of_leftovers() {
    let (mut controller, io) = setup();
    let (mut voter, _) = selected(&mut controller, io.clone());
    let segments = &voter.journal.journal.ready().unwrap().manifest().segments;
    let last = segments.last().unwrap().segment_id;
    for id in last + 1..=last + 1 + policy().max_orphan_probes as u64 {
        let path = voter.config.root.join(format!("segments/{id}.log"));
        maintenance::orphan(&mut controller, &io, path);
    }
    let ticket = stage_local(&mut controller, &mut voter);
    finish(&mut controller, &mut voter, &ticket);
    drive(&mut controller, voter.journal.shutdown()).unwrap();
}

#[test]
fn owned_shutdown_aborts_unpublished_selected_history_without_activation() {
    let (mut controller, io) = setup();
    let (mut voter, _) = selected(&mut controller, io.clone());
    let ticket = stage_local(&mut controller, &mut voter);
    let old = voter.source;
    drive(&mut controller, voter.journal.shutdown()).unwrap();
    let (journal, startup) = drive(
        &mut controller,
        OwnedJournal::open(voter.config, io, JournalGeneration(201)),
    )
    .unwrap();
    let recovered = startup.recovered().unwrap();
    assert_eq!(recovered.scope, ticket.scope());
    assert_eq!(recovered.log.accepted, old.accepted);
    assert_eq!(recovered.log.last_normal_view, 0);
    assert!(journal.images().is_err());
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn owned_recovery_parts_abort_unpublished_installation_before_reading_authority() {
    let (mut controller, io) = setup();
    let (mut voter, _) = selected(&mut controller, io.clone());
    let ticket = stage_local(&mut controller, &mut voter);
    let old = voter.source;
    let (config, _, memory) = drive(&mut controller, voter.journal.recovery_parts()).unwrap();
    assert_eq!(config.identity, voter.config.identity);
    assert_eq!(config.configuration, voter.config.configuration);
    // Recovery keeps the leader's admission limits.
    assert_eq!(config.delay, voter.config.delay);
    assert!(memory.is_none());
    assert!(!voter.journal.is_faulted());
    let journal = voter.journal.journal.ready().unwrap();
    assert_eq!(journal.manifest().promised_view, ticket.scope().view);
    assert_eq!(prefix(journal.accepted_position().unwrap()), old.accepted);
    assert_eq!(
        journal.writer().written_position().generation(),
        old.generation
    );
    assert!(voter.journal.images().is_err());
    drive(&mut controller, voter.journal.shutdown()).unwrap();
    let (journal, startup) = drive(
        &mut controller,
        OwnedJournal::open(config, io, JournalGeneration(205)),
    )
    .unwrap();
    let recovered = startup.recovered().unwrap();
    assert_eq!(recovered.scope, ticket.scope());
    assert_eq!(recovered.log.accepted, old.accepted);
    assert_eq!(recovered.log.last_normal_view, 0);
    assert!(journal.images().is_err());
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn owned_canceled_recovery_parts_never_expose_the_unpublished_installation() {
    for physical_completion in [false, true] {
        let (mut controller, io) = setup();
        let (mut voter, _) = selected(&mut controller, io.clone());
        let ticket = stage_local(&mut controller, &mut voter);
        let old = voter.source;
        let held = {
            let mut work = std::pin::pin!(voter.journal.recovery_parts());
            assert!(poll(work.as_mut()).is_pending());
            let held = controller.jobs()[0].0;
            if physical_completion {
                controller.execute(held, Effect::Normal).unwrap();
            }
            held
        };
        assert!(voter.journal.is_faulted());
        assert!(voter.journal.images().is_err());
        assert!(matches!(
            drive_except(
                &mut controller,
                voter.journal.recovery_parts(),
                Some(held),
                |_| Effect::Normal,
            ),
            Err(JournalError::Faulted)
        ));
        drop(voter.journal);
        if !physical_completion {
            controller.execute(held, Effect::Normal).unwrap();
        }
        controller.deliver(held).unwrap();
        let reopened = drive(
            &mut controller,
            OwnedJournal::open(voter.config.clone(), io.clone(), JournalGeneration(206)),
        );
        let (journal, startup) = reopened.unwrap();
        let recovered = startup.recovered().unwrap();
        assert_eq!(recovered.scope, ticket.scope());
        assert_eq!(recovered.log.accepted, old.accepted);
        assert_eq!(recovered.log.last_normal_view, 0);
        assert!(journal.images().is_err());
        drive(&mut controller, journal.shutdown()).unwrap();
    }
}

#[test]
fn owned_canceled_installation_is_fenced_until_reopen() {
    let (mut controller, io) = setup();
    let (mut voter, _) = selected(&mut controller, io.clone());
    let ticket = voter
        .driver
        .begin_install(None, JournalGeneration(101), |_, _| None)
        .unwrap();
    let held = {
        let mut future = std::pin::pin!(voter.journal.begin_installation(ticket, policy()));
        assert!(poll(future.as_mut()).is_pending());
        controller.jobs()[0].0
    };
    assert!(voter.journal.is_faulted());
    assert!(matches!(
        drive_except(
            &mut controller,
            voter.journal.abort_installation(ticket),
            Some(held),
            |_| Effect::Normal
        ),
        Err(JournalError::Faulted)
    ));
    drop(voter.journal);
    controller.execute(held, Effect::Normal).unwrap();
    controller.deliver(held).unwrap();
    let (journal, startup) = drive(
        &mut controller,
        OwnedJournal::open(voter.config, io, JournalGeneration(201)),
    )
    .unwrap();
    let recovered = startup.recovered().unwrap();
    assert_eq!(recovered.scope.view, 1);
    assert_eq!(recovered.log.accepted, voter.source.accepted);
    assert_eq!(recovered.log.last_normal_view, 0);
    assert!(journal.images().is_err());
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn owned_failed_selected_publication_never_exposes_canonical_images() {
    let (mut controller, io) = setup();
    let (mut voter, _) = selected(&mut controller, io.clone());
    let ticket = stage_local(&mut controller, &mut voter);
    let mut injected = false;
    let result = drive_except(
        &mut controller,
        voter.journal.finish_installation(ticket),
        None,
        |operation| {
            if matches!(operation, Operation::Rename { destination, .. } if destination.ends_with("CURRENT"))
            {
                injected = true;
                Effect::FailAfter(std::io::ErrorKind::Other)
            } else {
                Effect::Normal
            }
        },
    );
    assert!(injected);
    assert!(result.is_err());
    assert!(voter.journal.is_faulted());
    assert!(voter.journal.images().is_err());
    drop(voter.journal);
    let (journal, startup) = drive(
        &mut controller,
        OwnedJournal::open(voter.config, io, JournalGeneration(201)),
    )
    .unwrap();
    assert_eq!(startup.recovered().unwrap().log.accepted, ticket.accepted());
    assert!(journal.images().is_err());
    drive(&mut controller, journal.shutdown()).unwrap();
}

#[test]
fn owned_history_request_errors_preserve_source_and_bounded_leases() {
    let (mut controller, io) = setup();
    let mut voter = voter(&mut controller, io, 1, 3);
    let leased: Vec<_> = (0..voter.config.append_buffers)
        .map(|_| voter.journal.lease_append_buffer().unwrap())
        .collect();
    assert!(matches!(
        voter.journal.lease_append_buffer(),
        Err(SubmitError::Full)
    ));
    drop(leased);
    let mut fetch = FetchOps {
        scope: voter.journal.scope(),
        request_id: RequestId::from_bytes([71; 16]),
        source: voter.source,
        predecessor: Prefix::GENESIS,
        max_operations: 1,
        max_body_bytes: 1,
    };
    let buffer = voter.journal.lease_append_buffer().unwrap();
    let fetched = drive(&mut controller, voter.journal.fetch_history(fetch, buffer)).unwrap();
    assert!(fetched.minimum_body_bytes().is_some_and(|bytes| bytes > 1));
    assert_eq!(fetched.end(), Prefix::GENESIS);
    drop(fetched);
    assert!(!voter.journal.is_faulted());
    // A predecessor the source does not hold names its boundary to rescan from.
    fetch.max_body_bytes = 8192;
    fetch.predecessor.digest = Digest::from_bytes([99; 32]);
    let buffer = voter.journal.lease_append_buffer().unwrap();
    let fetched = drive(&mut controller, voter.journal.fetch_history(fetch, buffer)).unwrap();
    assert_eq!(fetched.retired_predecessor(), Some(Prefix::GENESIS));
    drop(fetched);
    assert!(!voter.journal.is_faulted());
    assert!(
        voter
            .journal
            .release_history(LogSource {
                generation: JournalGeneration(999),
                ..voter.source
            })
            .is_err()
    );
    let found = drive(
        &mut controller,
        voter
            .journal
            .history_position(voter.source, voter.source.accepted.op),
    )
    .unwrap();
    assert_eq!(found.position, Some(voter.source.accepted));
    drive(&mut controller, voter.journal.shutdown()).unwrap();
}

#[test]
fn owned_canceled_activation_does_not_grant_readiness_after_late_io() {
    let (mut controller, io) = setup();
    let (mut primary, backup) = installed_pair(&mut controller, io.clone());
    let ticket = primary.driver.begin_activation().unwrap();
    let held = {
        let mut future = std::pin::pin!(primary.journal.activate_installed(ticket));
        assert!(poll(future.as_mut()).is_pending());
        controller.jobs()[0].0
    };
    assert!(primary.journal.is_faulted());
    assert!(primary.journal.images().is_err());
    assert!(
        !primary
            .driver
            .normal()
            .unwrap()
            .snapshot()
            .ready_for_appends
    );
    drop(primary.journal);
    controller.execute(held, Effect::Normal).unwrap();
    controller.deliver(held).unwrap();
    let (journal, startup) = drive(
        &mut controller,
        OwnedJournal::open(primary.config, io, JournalGeneration(201)),
    )
    .unwrap();
    assert_eq!(startup.recovered().unwrap().log.accepted, ticket.through());
    assert!(journal.images().is_err());
    drive(&mut controller, journal.shutdown()).unwrap();
    drive(&mut controller, backup.journal.shutdown()).unwrap();
}

/// A primary whose whole log is confirmed, and its installation in a store
/// that keeps the segment size.
fn begin_kept(controller: &mut Controller, io: Local) -> (Voter, InstallTicket) {
    let (mut primary, _) = selected_from(controller, io, (1, 1));
    let ticket = primary
        .driver
        .begin_install(None, JournalGeneration(101), |_, _| None)
        .unwrap();
    assert_eq!(ticket.retained(), ticket.accepted());
    let config = kept_policy();
    drive(
        controller,
        primary.journal.begin_installation(ticket, config),
    )
    .unwrap()
    .unwrap();
    (primary, ticket)
}

fn segment_ids(voter: &Voter) -> Vec<u64> {
    let journal = voter.journal.journal.readable().unwrap();
    let segments = &journal.manifest().segments;
    segments.iter().map(|segment| segment.segment_id).collect()
}

#[test]
fn owned_installation_that_keeps_the_whole_log_keeps_its_segment() {
    let (mut controller, io) = setup();
    let (mut primary, ticket) = begin_kept(&mut controller, io);
    finish(&mut controller, &mut primary, &ticket);
    assert_eq!(segment_ids(&primary), [1]);
    let journal = primary.journal.journal.ready().unwrap();
    assert_eq!(journal.manifest().last_normal_view, ticket.scope().view);
    assert_eq!(
        journal.writer().durable_position().generation(),
        JournalGeneration(101)
    );
    assert_eq!(
        journal.accepted_position().unwrap(),
        crate::replica_journal::authority::position(ticket.accepted())
    );
}

#[test]
fn owned_aborted_kept_installation_leaves_the_old_writer() {
    let (mut controller, io) = setup();
    let (mut primary, ticket) = begin_kept(&mut controller, io);
    let buffer = primary.journal.lease_append_buffer().unwrap();
    // An empty chunk is refused, kept log or not.
    assert!(
        drive(
            &mut controller,
            primary.journal.install_chunk(ticket, buffer)
        )
        .is_err()
    );
    let (mut controller, io) = setup();
    let (mut primary, ticket) = begin_kept(&mut controller, io);
    drive(&mut controller, primary.journal.abort_installation(ticket)).unwrap();
    assert_eq!(segment_ids(&primary), [1]);
    let journal = primary.journal.journal.ready().unwrap();
    assert_eq!(
        journal.writer().durable_position().generation(),
        primary.source.generation
    );
}

#[test]
fn owned_installation_that_ends_at_the_own_log_keeps_an_unconfirmed_tail() {
    let (mut controller, io) = setup();
    let (mut primary, _) = selected_from(&mut controller, io, (3, 1));
    let config = kept_policy();
    // The tail after the retained prefix passes through the driver, and
    // the journal stages none of it.
    let ticket = stage_local_with(&mut controller, &mut primary, config);
    assert_ne!(ticket.retained(), ticket.accepted());
    finish(&mut controller, &mut primary, &ticket);
    assert_eq!(segment_ids(&primary), [1]);
    let journal = primary.journal.journal.ready().unwrap();
    assert_eq!(
        journal.accepted_position().unwrap(),
        crate::replica_journal::authority::position(ticket.accepted())
    );
    assert_eq!(
        journal.committed_position().unwrap(),
        crate::replica_journal::authority::position(ticket.committed())
    );
}
