//! A copy that fell behind the history its primary retains replaces its log
//! by that primary's checkpoint and log, inside its view.

use super::*;
use crate::replica_journal::{DelayLimits, InstalledJournal};
use dedup::{found, limits as dedup_limits};
use ozzy_core::state::CanonicalState;
use ozzy_proto::{CheckpointId, Offset, OperationId, PartitionIncarnation};
use ozzy_replication::{
    Commit, StartView, StartViewChange,
    recovery::{CheckpointAnchor, RecoveryLog, RecoveryResponse},
    wire::CheckpointRequest,
};
use proposal::{dedup::resolved, request as append};
use writeback::{
    Replica, admit_encoded, confirm, finish as finish_write, open_replica, prepare, replica_config,
    settle, synchronize, writer_bodies,
};

mod building;
mod crashes;
mod leaving;
mod no_room;
mod shard;

/// Operations the copy holds. All of them are gone from its primary.
const OWN: usize = 3;

const PARTITION: PartitionIncarnation = PartitionIncarnation::from_bytes([11; 16]);

type Body = (OperationKind, Vec<u8>);

/// What the partition keeps beside its records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Policy {
    Plain,
    Dedup,
    Delay,
}

impl Policy {
    fn configured(self, index: u8) -> OwnedConfig {
        let mut config = replica_config(index, 8192, 16);
        match self {
            Self::Plain => {}
            Self::Dedup => config.deduplication = Some(dedup_limits()),
            Self::Delay => config.delay = Some(DelayLimits::new(16)),
        }
        config
    }

    /// The `index`th operation with records, or a barrier.
    fn body(self, index: u64) -> Body {
        match self {
            Self::Plain => (OperationKind::Barrier, vec![index as u8 + 1; 16]),
            Self::Dedup => resolved(&append(12, index, 1), Offset::new(index), &[None], index),
            Self::Delay if index == 0 => (OperationKind::Barrier, vec![1; 16]),
            Self::Delay => schedule(index - 1),
        }
    }
}

fn schedule(sequence: u64) -> Body {
    use ozzy_journal::operation::{AppendBatch, OperationBody, Schedule, encode_operation_body};
    let request = append(12, sequence, 1);
    let body = OperationBody::Schedule(Schedule {
        batch: AppendBatch {
            partition: request.partition,
            owner_epoch: request.owner_epoch,
            producer_id: request.producer_id,
            producer_epoch: request.producer_epoch,
            first_sequence: request.first_sequence,
            first_offset: Offset::ZERO,
            append_timestamp_millis: 100,
            records: request
                .records
                .iter()
                .map(|record| ozzy_journal::operation::AppendRecord {
                    encoding: record.encoding,
                    message_id: record.message_id,
                    parts: record.parts.iter().map(|part| &part[..]).collect(),
                })
                .collect(),
        },
        first_schedule: sequence,
        due_millis: vec![5_000 - sequence],
    });
    let limits = ozzy_journal::operation::OperationLimits::default();
    (body.kind(), encode_operation_body(&body, limits).unwrap())
}

/// One operation of the group's history.
struct Stored {
    body: Body,
    previous: Prefix,
    end: Prefix,
}

impl Stored {
    fn operation(&self) -> CanonicalOperation<'_> {
        operation(&self.body, self.previous)
    }
}

/// An operation of view 0.
fn operation(body: &Body, previous: Prefix) -> CanonicalOperation<'_> {
    CanonicalOperation {
        group_id: GroupId::from_bytes([7; 16]),
        configuration_epoch: 1,
        original_view: 0,
        op_number: previous.op.0 + 1,
        previous_digest: previous.digest,
        kind: body.0,
        body: &body.1,
    }
}

/// Write `bodies` durably as one group.
fn store(controller: &mut Controller, replica: &mut Replica, bodies: &[Body]) {
    let (_, _, receipt) = admit_encoded(controller, replica, bodies.iter().cloned());
    let work = prepare(replica);
    finish_write(controller, replica, work);
    settle(replica, receipt);
    synchronize(controller, replica);
}

/// Tell the backup `replica` that its primary committed.
fn commit(replica: &mut Replica, committed: Prefix) {
    let scope = replica.driver.scope();
    let from = replica
        .config
        .configuration
        .configuration()
        .primary(scope.view);
    let commit = Control::Commit(Commit { scope, committed });
    replica
        .driver
        .receive(from, commit, Duration::ZERO)
        .unwrap();
    let ticket = replica.driver.begin_validation().unwrap();
    replica.journal.apply(ticket).unwrap();
    replica.driver.apply_through(ticket.committed()).unwrap();
}

/// What a running copy knows beside its log.
#[derive(Debug, PartialEq, Eq)]
struct Serving {
    /// The committed operation, and the accepted one.
    through: [u64; 2],
    /// Where the records of [`Policy::Dedup`] are.
    records: Vec<ozzy_core::dedup::Match>,
    /// How long the first delayed record waits.
    held: Option<u64>,
    reader: bool,
}

impl Serving {
    fn of(copy: &Replica) -> Self {
        let journal = &copy.journal;
        let images = journal.images().unwrap();
        Self {
            through: [
                images.committed().revision(),
                images.speculative().revision(),
            ],
            records: match copy.config.deduplication {
                Some(_) => (1..=4).filter_map(|id| found(copy, id)).collect(),
                None => Vec::new(),
            },
            held: journal.release_wait(|| 200.into()),
            reader: journal.reader.is_some(),
        }
    }
}

/// A primary that retired the start of its history, and what it offers.
struct Offer {
    policy: Policy,
    /// The whole history, retired operations included.
    log: Vec<Stored>,
    /// Its last operation is accepted only.
    committed: Prefix,
    anchor: CheckpointAnchor,
    image: Vec<u8>,
    /// Its state when `committed`, and when the last operation is too.
    states: [CanonicalState; 2],
    serving: Serving,
}

impl Offer {
    fn of(policy: Policy) -> Self {
        let (mut controller, io) = setup();
        let controller = &mut controller;
        let mut copies = [0, 1]
            .map(|index| open_replica(controller, io.clone(), index, policy.configured(index)));
        let mut log = Vec::new();
        let mut grow = |controller: &mut Controller, copies: &mut [Replica], bodies: Vec<Body>| {
            for copy in &mut *copies {
                store(controller, copy, &bodies);
            }
            for body in bodies {
                let previous = log.last().map_or(Prefix::GENESIS, |last: &Stored| last.end);
                let end = Prefix {
                    op: OpNumber(previous.op.0 + 1),
                    digest: logical_operation_digest(&operation(&body, previous)),
                };
                log.push(Stored {
                    body,
                    previous,
                    end,
                });
            }
            log.last().unwrap().end
        };
        let agree = |[primary, backup]: &mut [Replica; 2], end: Prefix| {
            confirm(primary, backup);
            commit(backup, end);
            assert_eq!(primary.driver.normal().unwrap().snapshot().committed, end);
        };

        let bodies = writer_bodies(&copies[0]);
        grow(controller, &mut copies, bodies);
        let end = grow(controller, &mut copies, vec![policy.body(0)]);
        agree(&mut copies, end);
        let roll = copies[0].journal.begin_roll(8).unwrap();
        let done = drive(controller, roll.publish());
        copies[0].journal.complete_roll(done).unwrap();
        // Everything before the active segment may go.
        let trim = copies[0].journal.retention_proposal(
            PARTITION,
            Offset::new(u64::from(policy == Policy::Dedup)),
            active_operation(&copies[0].journal),
            OperationId::from_bytes([81; 16]),
        );
        let trim = trim.unwrap().unwrap();
        let bodies = trim.bodies().map(|(kind, bytes)| (kind, bytes.to_vec()));
        let end = grow(controller, &mut copies, bodies.collect());
        agree(&mut copies, end);
        let end = grow(controller, &mut copies, vec![policy.body(1)]);
        agree(&mut copies, end);
        let ticket = copies[0].driver.begin_validation().unwrap();
        let budget = ozzy_journal_segment::RetirementBudget {
            max_segments: 1,
            max_read_bytes: 32768,
        };
        let id = CheckpointId::from_bytes([82; 16]);
        let retirement = copies[0]
            .journal
            .retire_confirmed_history(ticket, id, budget);
        let retired = drive(controller, retirement).unwrap();
        assert_eq!(retired.unreferenced_segment_ids, [1]);
        let checkpoint = end;
        let committed = grow(controller, &mut copies, vec![policy.body(2)]);
        agree(&mut copies, committed);
        let state = |copy: &Replica| copy.journal.images().unwrap().committed().clone();
        let before = state(&copies[0]);
        let end = grow(controller, &mut copies, vec![policy.body(3)]);

        let nonce = RequestId::from_bytes([9; 16]);
        let normal = copies[0].driver.normal().unwrap();
        let response = normal.recovery_response(nonce).unwrap();
        let requester = NodeId::from_bytes([3; 16]);
        let pin = copies[0].journal.pin_recovery(requester, response);
        let pin = drive(controller, pin).unwrap();
        let offered = pin.response().primary.unwrap();
        assert_eq!((offered.committed, offered.accepted), (committed, end));
        let anchor = offered.checkpoint.unwrap();
        assert_eq!(anchor.predecessor, log[OWN - 1].end);
        assert_eq!(anchor.position, checkpoint);
        let mut image = Vec::new();
        while (image.len() as u64) < anchor.state_bytes {
            let request = CheckpointRequest {
                scope: response.scope,
                request_id: RequestId::from_bytes([64; 16]),
                nonce,
                source: pin.source(),
                offset: image.len() as u64,
                max_bytes: 4096,
            };
            let work = copies[0].journal.prepare_checkpoint_read(pin, request);
            let done = drive(controller, work.unwrap().read());
            let chunk = copies[0].journal.complete_checkpoint_read(done).unwrap();
            image.extend_from_slice(&chunk.bytes);
        }
        agree(&mut copies, end);
        Self {
            policy,
            log,
            committed,
            anchor,
            image,
            states: [before, state(&copies[0])],
            serving: Serving::of(&copies[0]),
        }
    }

    fn end(&self) -> Prefix {
        self.log.last().unwrap().end
    }

    /// The operations after the checkpoint's predecessor, through `end`.
    fn retained(&self, end: Prefix) -> &[Stored] {
        &self.log[OWN..end.op.0 as usize]
    }

    /// The log through `accepted`, as the primary of `scope` offers it.
    fn response(&self, scope: Scope, accepted: Prefix) -> RecoveryResponse {
        let committed = if accepted.op < self.committed.op {
            accepted
        } else {
            self.committed
        };
        RecoveryResponse {
            scope,
            nonce: RequestId::from_bytes([9; 16]),
            primary: Some(RecoveryLog {
                generation: JournalGeneration(7),
                accepted,
                committed,
                checkpoint: Some(self.anchor),
            }),
        }
    }

    /// Let a core accept this from its primary, through `accepted`.
    fn accept(
        &self,
        driver: &mut ReplicaDriver,
        accepted: Prefix,
        generation: u128,
    ) -> InstallTicket {
        let scope = driver.scope();
        let ticket = driver
            .install_checkpoint(
                NodeId::from_bytes([(scope.view % 3) as u8 + 1; 16]),
                self.response(scope, accepted),
                JournalGeneration(generation),
                LAPSED,
            )
            .unwrap();
        assert_eq!(ticket.anchor(), Some(self.anchor));
        ticket
    }
}

/// How the copy learns that it fell behind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    /// It follows its primary in view 0.
    Normal,
    /// It restarted and installs view 1 from its new primary's log.
    Installing,
}

const ORIGINS: [Origin; 2] = [Origin::Normal, Origin::Installing];

/// What a store selects.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Selection {
    generation: JournalGeneration,
    segments: Vec<ozzy_journal_segment::SegmentReference>,
    checkpoint: Option<ozzy_journal_segment::CheckpointReference>,
    views: [u64; 2],
    accepted: Prefix,
}

fn selection(journal: &OwnedJournal) -> Selection {
    let journal = journal.journal.ready().unwrap();
    let manifest = journal.manifest();
    Selection {
        generation: journal.writer().durable_position().generation(),
        segments: manifest.segments.clone(),
        checkpoint: manifest.checkpoint,
        views: [manifest.last_normal_view, manifest.promised_view],
        accepted: prefix(journal.accepted_position().unwrap()),
    }
}

/// The policy of these copies: every staged operation needs a segment.
fn physical() -> InstallationConfig {
    InstallationConfig {
        segment_capacity: 8192,
        ..policy()
    }
}

/// The step at which an installation found no room.
type Refused = &'static str;

/// Stage everything `offer` holds for `ticket`.
async fn stage(
    journal: &mut OwnedJournal,
    driver: &mut ReplicaDriver,
    offer: &Offer,
    ticket: &InstallTicket,
) -> Result<Result<(), Refused>, JournalError> {
    let begun = Box::pin(journal.begin_installation(*ticket, physical()));
    if begun.await?.is_err() {
        return Ok(Err("begin"));
    }
    let mut through = 0;
    for bytes in offer.image.chunks(offer.image.len().div_ceil(3)) {
        match Box::pin(journal.install_range(*ticket, through, bytes)).await? {
            Ok(progress) => through = progress.through,
            Err(_) => return Ok(Err("range")),
        }
    }
    for stored in offer.retained(ticket.accepted()) {
        let mut buffer = journal.lease_append_buffer().unwrap();
        buffer.push(stored.operation()).unwrap();
        match Box::pin(journal.install_chunk(*ticket, buffer)).await? {
            Ok(chunk) => {
                assert_eq!(chunk.end(), stored.end);
                driver.validate_install_suffix(chunk.prepared()).unwrap();
            }
            Err(full) => {
                // The caller keeps the arena and what it holds.
                assert_eq!(full.left.operations().count(), 1);
                return Ok(Err("chunk"));
            }
        }
    }
    Ok(Ok(()))
}

/// Install everything `offer` holds for `ticket`, as an actor does.
async fn install(
    journal: &mut OwnedJournal,
    driver: &mut ReplicaDriver,
    offer: &Offer,
    ticket: &InstallTicket,
) -> Result<Result<InstalledJournal, Refused>, JournalError> {
    if let Err(step) = Box::pin(stage(journal, driver, offer, ticket)).await? {
        return Ok(Err(step));
    }
    let finished = Box::pin(journal.finish_installation(*ticket)).await?;
    Ok(finished.map_err(|_| "finish"))
}

/// A copy that fell behind, and the core that leads it.
struct Lagging {
    controller: Controller,
    io: Local,
    copy: Replica,
    memory: crate::memory::Owner,
    /// The last writer generation it was given.
    generation: u128,
    /// What it selected before it installs anything.
    old: Selection,
    /// The installation of its view that it staged after a restart.
    installing: Option<InstallTicket>,
}

impl Lagging {
    fn new(origin: Origin, offer: &Offer) -> Self {
        let (mut controller, io) = setup();
        let config = offer.policy.configured(2);
        let mut copy = open_replica(&mut controller, io.clone(), 2, config);
        let bodies: Vec<_> = offer.log.iter().map(|stored| stored.body.clone()).collect();
        store(&mut controller, &mut copy, &bodies[..OWN - 1]);
        store(&mut controller, &mut copy, &bodies[OWN - 1..OWN]);
        commit(&mut copy, offer.log[0].end);
        if origin == Origin::Installing {
            drive(&mut controller, copy.journal.shutdown()).unwrap();
            return Self::restart((controller, io), copy.config, offer, LAPSED);
        }
        Self::running(controller, io, copy)
    }

    fn running(controller: Controller, io: Local, copy: Replica) -> Self {
        Self {
            controller,
            io,
            memory: copy.journal.arenas.memory().unwrap().clone(),
            generation: 40,
            old: selection(&copy.journal),
            installing: None,
            copy,
        }
    }

    /// Open a stopped copy and let it install a view: the one it was in, or
    /// the next one when the time for that is over.
    fn restart(
        (mut controller, io): (Controller, Local),
        config: OwnedConfig,
        offer: &Offer,
        now: Duration,
    ) -> Self {
        let generation = JournalGeneration(41);
        let opened = OwnedJournal::open(config.clone(), io.clone(), generation);
        let (mut journal, startup) = drive(&mut controller, opened).unwrap();
        let memory = payload_owner(1024 * 1024);
        journal.bind_append_memory(&memory).unwrap();
        let accepted = startup.recovered().unwrap().log.accepted;
        let mut driver = startup
            .into_driver(Duration::ZERO, timing(), config.append_limits)
            .unwrap();
        if let Some(Action::PersistPromise(ticket)) = driver.poll(now).unwrap() {
            let promised = drive(&mut controller, journal.persist_promise(ticket)).unwrap();
            driver.complete_promise(promised).unwrap();
        }
        journal
            .capture_history(LogSource {
                voter: config.identity.replica_node_id,
                generation,
                accepted,
            })
            .unwrap();
        let old = selection(&journal);
        let next = JournalGeneration(42);
        let ticket = if driver.rejoin_pending() {
            driver.begin_rejoin_install(next).unwrap()
        } else {
            let scope = driver.scope();
            let from = config.configuration.configuration().primary(scope.view);
            let start = StartView {
                scope,
                generation: JournalGeneration(7),
                accepted: offer.end(),
                committed: offer.committed,
            };
            let message = Control::StartView(start);
            driver.receive(from, message, LAPSED).unwrap();
            driver
                .begin_install(Some(ReceivedStart { from, start }), next, |_, expected| {
                    let before = (expected.op.0 as usize).checked_sub(1)?;
                    Some(offer.log[before].end.digest)
                })
                .unwrap()
        };
        let begun = journal.begin_installation(ticket, policy());
        drive(&mut controller, begun).unwrap().unwrap();
        Self {
            controller,
            io,
            copy: Replica {
                journal,
                driver,
                config,
            },
            memory,
            generation: next.0,
            old,
            installing: Some(ticket),
        }
    }

    /// Let the core accept the offer through `accepted`.
    fn accept(&mut self, offer: &Offer, accepted: Prefix) -> InstallTicket {
        self.generation += 1;
        offer.accept(&mut self.copy.driver, accepted, self.generation)
    }

    /// Run a whole installation on a device that does `effect`.
    fn install(
        &mut self,
        offer: &Offer,
        ticket: &InstallTicket,
        effect: impl FnMut(&Operation) -> Effect,
    ) -> Result<Result<InstalledJournal, Refused>, JournalError> {
        let Replica {
            journal, driver, ..
        } = &mut self.copy;
        let installation = Box::pin(install(journal, driver, offer, ticket));
        drive_except(&mut self.controller, installation, None, effect)
    }

    /// Install the whole offer and take part in the view again.
    fn catch_up(&mut self, offer: &Offer) {
        let ticket = self.accept(offer, offer.end());
        let installed = self
            .install(offer, &ticket, |_| Effect::Normal)
            .unwrap()
            .expect("the device has room");
        self.activate(offer, &installed);
    }

    /// The new log is the offered one, and the copy is a voter of its view.
    fn activate(&mut self, offer: &Offer, installed: &InstalledJournal) {
        let ticket = installed.ticket();
        let journal = &mut self.copy.journal;
        assert_eq!(installed.applied(), offer.committed);
        assert!(journal.images().is_err());
        let rebuilt = journal.selected.as_ref().unwrap().committed_images();
        assert_eq!(*rebuilt.committed(), offer.states[0]);
        self.copy
            .driver
            .complete_installation(ticket, installed.applied(), LAPSED)
            .unwrap();
        let normal = self.copy.driver.normal().unwrap();
        assert_eq!(normal.snapshot().scope.view, self.old.views[1]);
        assert_eq!(normal.acknowledgment().unwrap().durable, offer.end());

        let scope = self.copy.driver.scope();
        let configuration = self.copy.config.configuration.configuration();
        let committed = Control::Commit(Commit {
            scope,
            committed: offer.end(),
        });
        let from = configuration.primary(scope.view);
        self.copy.driver.receive(from, committed, LAPSED).unwrap();
        let ticket = self.copy.driver.begin_activation().unwrap();
        let journal = &mut self.copy.journal;
        let activated = drive(&mut self.controller, journal.activate_installed(ticket)).unwrap();
        self.copy.driver.complete_activation(activated).unwrap();
        let journal = &self.copy.journal;
        assert_eq!(*journal.images().unwrap().committed(), offer.states[1]);
        assert_eq!(Serving::of(&self.copy), offer.serving);
        let new = selection(journal);
        assert_eq!(new.accepted, offer.end());
        assert_eq!(new.views, [scope.view; 2]);
        assert_eq!(new.views[1], self.old.views[1]);
        let checkpoint = new.checkpoint.unwrap().position;
        assert_eq!(prefix(checkpoint), offer.anchor.position);
    }

    /// Take one turn of retention, which may start a cleanup.
    fn turn(&mut self) {
        let ticket = self.copy.driver.begin_validation().unwrap();
        let seed = OperationId::from_bytes([94; 16]);
        let journal = &mut self.copy.journal;
        let turn = journal.retention_turn(ticket, 999.into(), seed, false);
        drive(&mut self.controller, turn).unwrap();
    }

    /// Remove what the manifest does not select.
    fn clean(&mut self) {
        for _ in 0..4 {
            self.turn();
            if let Some(work) = self.copy.journal.take_cleanup_work() {
                let done = drive(&mut self.controller, Box::pin(work.run()));
                self.copy.journal.complete_cleanup(done);
            }
        }
    }

    /// The names in `directory` of the store.
    fn names(&mut self, directory: &str) -> Vec<String> {
        let path = self.copy.config.root.join(directory);
        let list = self.io.execute(
            ozzy_io::Class::Data,
            Operation::ReadDirectory {
                path,
                max_entries: 128,
                max_name_bytes: 16384,
            },
        );
        let listed = drive(&mut self.controller, list).unwrap();
        let ozzy_io::Outcome::Directory(entries) = &*listed else {
            panic!("a listing")
        };
        entries
            .iter()
            .map(|entry| entry.name.to_str().unwrap().to_owned())
            .collect()
    }

    /// The old log is selected and healthy, and nothing is staged.
    fn assert_unchanged(&mut self) {
        assert!(!self.copy.journal.is_faulted());
        assert_eq!(selection(&self.copy.journal), self.old);
        assert_eq!(self.names("staging"), [""; 0]);
        assert_eq!(self.names("checkpoints"), [""; 0]);
        let mut segments = self.names("segments");
        segments.retain(|name| name != "spare.log");
        let selected = self.old.segments.iter();
        let selected = selected.map(|segment| match segment.file_generation {
            0 => format!("{}.log", segment.segment_id),
            generation => format!("{}.{generation}.log", segment.segment_id),
        });
        let selected: Vec<_> = selected.collect();
        assert_eq!(segments, selected);
    }
}

#[test]
fn a_copy_installs_its_primarys_checkpoint_inside_its_view() {
    for policy in [Policy::Plain, Policy::Dedup, Policy::Delay] {
        let offer = Offer::of(policy);
        let serving = &offer.serving;
        assert_eq!(serving.records.is_empty(), policy != Policy::Dedup);
        assert_eq!(serving.held.is_some(), policy == Policy::Delay);
        for origin in ORIGINS {
            let mut lagging = Lagging::new(origin, &offer);
            lagging.catch_up(&offer);
        }
    }
}

/// The primary may have accepted nothing since its checkpoint.
#[test]
fn a_copy_installs_a_log_that_ends_with_the_checkpoint() {
    for policy in [Policy::Plain, Policy::Dedup, Policy::Delay] {
        let offer = Offer::of(policy);
        let end = offer.anchor.position;
        let mut lagging = Lagging::new(Origin::Normal, &offer);
        let ticket = lagging.accept(&offer, end);
        let installed = lagging.install(&offer, &ticket, |_| Effect::Normal);
        let applied = installed.unwrap().unwrap().applied();
        assert_eq!(applied, end);
        let Lagging {
            controller,
            copy: Replica {
                journal, driver, ..
            },
            ..
        } = &mut lagging;
        driver
            .complete_installation(ticket, applied, LAPSED)
            .unwrap();
        let activation = driver.begin_activation().unwrap();
        let activated = drive(controller, journal.activate_installed(activation)).unwrap();
        driver.complete_activation(activated).unwrap();
        assert_eq!(Serving::of(&lagging.copy).through, [end.op.0; 2]);
        let new = selection(&lagging.copy.journal);
        assert_eq!(new.accepted, end);
        assert_eq!(prefix(new.checkpoint.unwrap().position), end);
    }
}
