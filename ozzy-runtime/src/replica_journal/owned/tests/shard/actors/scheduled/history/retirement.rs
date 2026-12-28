//! Elections of a copy whose commit the others retired while it was away.
//! They retired operations 1 to 5 and keep 6 and 7. The copy knows a commit
//! of 3 and holds operations past it that no quorum may have confirmed.

mod without_memory;
mod yielding;

use super::*;
use crate::replica_journal::owned::tests::{
    operation_floor_trim,
    replay::persist,
    writeback::{
        self, Replica, admit_encoded, confirm, finish, initialize_writer, prepare,
        raise_operation_floor, replica, synchronize,
    },
};
use ozzy_proto::CheckpointId;
use ozzy_replication::wire::Control;

/// The returning copy's position among the brokers. The first led the later
/// view's group, the last is its other follower.
const RETURNED: usize = 1;

/// A view whose successor the returning copy leads.
const REMOTE_SOURCE: u64 = 3;
/// A view whose successor the copy that retired history leads.
const LOCAL_SOURCE: u64 = 5;

/// Broker time an election gets.
const PATIENCE: Duration = Duration::from_secs(20);
/// Broker time in which two copies that can elect a leader always did.
const QUIET: Duration = Duration::from_secs(4);

/// The history of the returning copy after operation 2.
#[derive(Debug, Clone, Copy)]
struct Tail {
    /// Operations it shares with the others: 3 end at their boundary.
    shared: usize,
    /// Operations of its own after those, which no other copy has.
    own: u8,
}

/// What the copies hold when they stop.
#[derive(Debug, Clone, Copy)]
struct Logs {
    /// The view that the first and the last copy installed. The returning one
    /// is still in view zero.
    view: u64,
    tail: Tail,
    /// Segments that the last copy retired. The first retired all three.
    retired: usize,
    /// The copy whose log goes one operation further than the later view's.
    ahead: Option<usize>,
}

#[test]
fn election_bridges_retired_commit_with_a_remote_selected_source() {
    election_bridges_retired_commit(REMOTE_SOURCE, Tail { shared: 3, own: 0 });
}

#[test]
fn election_bridges_retired_commit_with_a_local_selected_source() {
    election_bridges_retired_commit(LOCAL_SOURCE, Tail { shared: 3, own: 0 });
}

/// The copy led the older view and sent operations that nobody confirmed.
/// They leave the lineage after the boundary, or end past the later log, but
/// the copy holds the boundary itself, and that proves its commit.
#[test]
fn election_bridges_retired_commit_of_a_copy_with_operations_of_its_own() {
    for view in [REMOTE_SOURCE, LOCAL_SOURCE] {
        for own in [1, 3] {
            election_bridges_retired_commit(view, Tail { shared: 3, own });
        }
    }
}

/// The leader retires again while a backup that comes back proves its commit
/// through its own log. The backup holds the later boundary as well, so it
/// installs the view.
#[test]
fn a_proof_goes_on_after_the_leader_retired_more() {
    let mut group = Retired::new(LOCAL_SOURCE, Tail { shared: 3, own: 0 });
    let mut actors: Vec<_> = (0..3).map(|index| group.open(index)).collect();
    let (accepted, end) = (group.accepted, group.now + PATIENCE);
    let mut earlier = Some(group.earlier);
    while group.now < end {
        group.now += Duration::from_millis(1);
        for (to, mut message) in collect(&mut actors, group.now, false) {
            let from = message.part_slice(0).unwrap()[0];
            // The other two elect a leader before this copy's votes arrive.
            if from == RETURNED as u8 + 1 && !serves(&actors[0], LOCAL_SOURCE, accepted) {
                continue;
            }
            // Its first answer dates from before the leader's last retirement.
            if (from, to) == (1, RETURNED)
                && opcode(&message) == ozzy_proto::Opcode::HistoryRetired
                && let Some(before) = earlier.take()
            {
                message = group.with_boundary(&message, before);
            }
            actors[to].receive(&message, group.now).unwrap();
        }
        settle(&mut group.controller, &[]);
        if serves(&actors[RETURNED], LOCAL_SOURCE, accepted) {
            break;
        }
    }
    assert!(earlier.is_none(), "nothing asked for retired history");
    assert!(
        serves(&actors[RETURNED], LOCAL_SOURCE, accepted),
        "{:?}",
        statuses(&actors)
    );
    group.close(actors);
}

/// The first copy retired what the others announce as committed: they
/// restarted with an older record of the commit and elected a leader without
/// it. Its own commit is later, and the leader's log holds that.
#[test]
fn a_backup_that_retired_the_announced_commit_installs_the_view() {
    let mut group = Retired::with_late_commits(REMOTE_SOURCE);
    let mut actors: Vec<_> = (0..3).map(|index| group.open(index)).collect();
    let accepted = group.accepted;
    group.cut = Some(0);
    let elected = group.run_until(PATIENCE, &mut actors, |actors| {
        actors[1..]
            .iter()
            .all(|actor| serves(actor, REMOTE_SOURCE, accepted))
    });
    assert!(elected, "{:?}", statuses(&actors));
    group.cut = None;
    let view = actors[1].status().scope.view;
    let installed = group.run_until(PATIENCE, &mut actors, |actors| {
        serves(&actors[0], REMOTE_SOURCE, accepted)
    });
    assert!(installed, "{:?}", statuses(&actors));
    assert_eq!(actors[0].status().scope.view, view);
    group.close(actors);
}

fn election_bridges_retired_commit(installed_view: u64, tail: Tail) {
    let mut group = Retired::new(installed_view, tail);
    let mut actors = vec![group.open(0), group.open(RETURNED)];
    let accepted = group.accepted;
    let activated = group.run_until(PATIENCE, &mut actors, |actors| {
        actors
            .iter()
            .all(|actor| serves(actor, installed_view, accepted))
    });
    assert!(
        activated,
        "retired ancestry stalled intact voters after view {installed_view} with {tail:?}: {:?}",
        statuses(&actors)
    );
    group.close(actors);
}

/// Whether `actor` serves everything through `accepted` in a view after
/// `installed_view`.
fn serves(actor: &Scheduled, installed_view: u64, accepted: Prefix) -> bool {
    let status = actor.status();
    status.scope.view > installed_view
        && status.application_ready
        && status
            .normal
            .is_some_and(|normal| normal.applied == accepted)
}

fn statuses(actors: &[Scheduled]) -> Vec<crate::replica_actor::ActorStatus> {
    actors.iter().map(Scheduled::status).collect()
}

/// Three stopped copies. Two installed a later view and retired history that
/// the third, still in view zero, may need.
struct Retired {
    controller: Controller,
    io: Local,
    configs: [OwnedConfig; 3],
    /// The end of the later view's log.
    accepted: Prefix,
    /// The operation before the retained boundary.
    earlier: Prefix,
    /// The end of the returning copy's log.
    returned: Prefix,
    /// The boundary that the first copy names once to the returning one, in
    /// place of its own.
    misnamed: Option<Prefix>,
    now: Duration,
    /// Actors started so far. Each has a journal generation of its own.
    opened: u64,
    /// The copy whose links are down.
    cut: Option<usize>,
    /// Messages of the last copy, whose link is the slowest.
    delayed: std::collections::VecDeque<(Duration, usize, Message)>,
}

impl Retired {
    fn new(view: u64, tail: Tail) -> Self {
        Self::with_logs(Logs {
            view,
            tail,
            retired: 3,
            ahead: None,
        })
    }

    fn with_logs(logs: Logs) -> Self {
        let (mut controller, io) = setup();
        let mut copies: [Replica; 3] =
            std::array::from_fn(|index| replica(&mut controller, io.clone(), index as u8, 8192));
        let tail = logs.tail;
        let earlier = write_history(&mut controller, &mut copies, tail);
        let [primary, _, witness] = &mut copies;
        let accepted = raise_operation_floor(&mut controller, primary, witness, 93);
        follow(primary, witness);
        for (copy, segments) in [(0, 3), (2, logs.retired)] {
            retire(&mut controller, &mut copies[copy], segments);
            if logs.ahead == Some(copy) {
                persist(&mut controller, &mut copies[copy]);
            }
            install_metadata(&mut controller, &mut copies[copy], |manifest| {
                manifest.promised_view = logs.view;
                manifest.last_normal_view = logs.view;
            });
        }
        let returned = copies[RETURNED].driver.normal().unwrap().snapshot();
        assert_eq!(returned.committed.op, OpNumber(3));
        assert_eq!(
            returned.accepted.op.0,
            2 + tail.shared as u64 + u64::from(tail.own)
        );
        record_snapshot(&mut controller, &mut copies[RETURNED]);
        Self::stopped(controller, io, copies, [earlier, accepted])
    }

    /// All copies installed `view`. The first knows the whole log as committed
    /// and retired operations 1 to 5. The others recorded commits up to 3.
    fn with_late_commits(view: u64) -> Self {
        let (mut controller, io) = setup();
        let mut copies: [Replica; 3] =
            std::array::from_fn(|index| replica(&mut controller, io.clone(), index as u8, 8192));
        let tail = Tail { shared: 3, own: 0 };
        let earlier = write_history(&mut controller, &mut copies, tail);
        let [primary, _, witness] = &mut copies;
        let accepted = raise_operation_floor(&mut controller, primary, witness, 93);
        retire(&mut controller, primary, 3);
        record_snapshot(&mut controller, &mut copies[RETURNED]);
        for copy in &mut copies {
            install_metadata(&mut controller, copy, |manifest| {
                manifest.promised_view = view;
                manifest.last_normal_view = view;
            });
        }
        Self::stopped(controller, io, copies, [earlier, accepted])
    }

    fn stopped(
        mut controller: Controller,
        io: Local,
        copies: [Replica; 3],
        [earlier, accepted]: [Prefix; 2],
    ) -> Self {
        let returned = copies[RETURNED].driver.normal().unwrap().snapshot();
        let configs = copies.map(|copy| {
            drive(&mut controller, copy.journal.shutdown()).unwrap();
            copy.config
        });
        Self {
            controller,
            io,
            configs,
            accepted,
            earlier,
            returned: returned.accepted,
            misnamed: None,
            now: Duration::ZERO,
            opened: 0,
            cut: None,
            delayed: std::collections::VecDeque::new(),
        }
    }

    /// Start the actor of copy `index`.
    fn open(&mut self, index: usize) -> Scheduled {
        self.opened += 1;
        let (mut owner, startup) = drive(
            &mut self.controller,
            OwnedJournal::open(
                self.configs[index].clone(),
                self.io.clone(),
                JournalGeneration(100 + u128::from(self.opened)),
            ),
        )
        .unwrap();
        if let Some(memory) = payload_memory(index as u8) {
            owner.bind_append_memory(&memory).unwrap();
        }
        let shard = ShardJournalConfig {
            turn_steps: 4,
            ..Default::default()
        };
        let ids = crate::replica_actor::ActorIds::deterministic(
            std::num::NonZeroU64::new(100 + self.opened).unwrap(),
            crate::replica_actor::ReceiptHandles::default(),
        );
        let journal = owner.into_shard_journal(shard, || 999).unwrap();
        let mut actor = ReplicaActor::new_with_ids(journal, startup, actor_config(), ids).unwrap();
        actor.enable_recovery();
        Scheduled::new(actor).unwrap()
    }

    /// Step until `done`, for at most `limit` of broker time. Restarted
    /// followers rejoin their views first. Their contact timeouts must pass
    /// before they leave them, so time moves a millisecond a step.
    fn run_until(
        &mut self,
        limit: Duration,
        actors: &mut [Scheduled],
        mut done: impl FnMut(&[Scheduled]) -> bool,
    ) -> bool {
        let end = self.now + limit;
        while self.now < end {
            self.now += Duration::from_millis(1);
            for (to, mut message) in collect(actors, self.now, false) {
                let from = message.part_slice(0).unwrap()[0];
                let cut = |at| self.cut == Some(at);
                if to >= actors.len() || cut(to) || cut(usize::from(from - 1)) {
                    continue;
                }
                if (from, to) == (1, RETURNED)
                    && opcode(&message) == ozzy_proto::Opcode::HistoryRetired
                    && let Some(before) = self.misnamed.take()
                {
                    message = self.with_boundary(&message, before);
                }
                if from == 3 {
                    let at = self.now + Duration::from_millis(5);
                    self.delayed.push_back((at, to, message));
                } else {
                    actors[to].receive(&message, self.now).unwrap();
                }
            }
            while let Some((_, to, message)) = self.delayed.pop_front_if(|late| late.0 <= self.now)
            {
                actors[to].receive(&message, self.now).unwrap();
            }
            settle(&mut self.controller, &[]);
            if done(actors) {
                return true;
            }
        }
        false
    }

    /// `notice` of the first broker, if it kept what follows `before`.
    fn with_boundary(&self, notice: &Message, before: Prefix) -> Message {
        let frames = std::array::from_fn::<_, 3, _>(|at| notice.part_slice(at + 1).unwrap_or(&[]));
        let (voter, session) = (NodeId::from_bytes([1; 16]), actor_config().sessions[2]);
        let configuration = self.configs[0].configuration.configuration();
        let binding = wire::PeerBinding::new(configuration, voter, session).unwrap();
        let limits = wire::WireLimits::default();
        let Ok(wire::ReplicaMessage::HistoryRetired(sent)) = wire::decode(&frames, binding, limits)
        else {
            panic!("no notice");
        };
        let notice = wire::HistoryRetired { before, ..sent };
        let mut metadata = [0; 1024];
        let encoded =
            wire::encode_history_retired(voter, session, notice, &mut metadata, limits).unwrap();
        Message::multipart([
            bytes::Bytes::from(vec![1; 16]),
            bytes::Bytes::copy_from_slice(&encoded.header),
            bytes::Bytes::copy_from_slice(&metadata[..encoded.metadata_bytes]),
            bytes::Bytes::new(),
        ])
    }

    fn close(mut self, actors: Vec<Scheduled>) {
        for actor in actors {
            close(&mut self.controller, actor);
        }
    }
}

/// Operations 1 to 6 on the first and last copy, each past the third in a
/// segment of its own, and `tail` on the returning copy. Returns the operation
/// before the boundary.
fn write_history(controller: &mut Controller, copies: &mut [Replica; 3], tail: Tail) -> Prefix {
    // A partition, so a trim can raise the operation floor for retirement.
    for copy in &mut *copies {
        let receipt = initialize_writer(controller, copy);
        let work = prepare(copy);
        finish(controller, copy, work);
        writeback::settle(copy, receipt);
        synchronize(controller, copy);
    }
    let [primary, returned, witness] = copies;
    confirm(primary, witness);
    let mut earlier = Prefix::GENESIS;
    for number in 1..=4 {
        persist(controller, primary);
        persist(controller, witness);
        confirm(primary, witness);
        if number <= tail.shared {
            persist(controller, returned);
        }
        if number == 1 {
            follow(primary, returned);
        }
        if number == 2 {
            earlier = primary.driver.normal().unwrap().snapshot().accepted;
        }
        for copy in [&mut *primary, &mut *witness] {
            if number < 4 {
                let work = copy.journal.begin_roll(8).unwrap();
                let done = drive(controller, work.publish());
                copy.journal.complete_roll(done).unwrap();
            }
        }
    }
    for own in 0..tail.own {
        let body = (
            ozzy_journal::operation::OperationKind::Barrier,
            vec![200 + own; 16],
        );
        let (_, _, receipt) = admit_encoded(controller, returned, [body]);
        let work = prepare(returned);
        finish(controller, returned, work);
        writeback::settle(returned, receipt);
        synchronize(controller, returned);
    }
    earlier
}

/// Write what `copy` accepted and knows as committed into its manifest.
fn record_snapshot(controller: &mut Controller, copy: &mut Replica) {
    let snapshot = copy.driver.normal().unwrap().snapshot();
    install_metadata(controller, copy, |manifest| {
        manifest.accepted = crate::replica_journal::authority::position(snapshot.accepted);
        manifest.committed = crate::replica_journal::authority::position(snapshot.committed);
    });
}

/// Tell `follower` everything `primary` committed, and apply it.
fn follow(primary: &Replica, follower: &mut Replica) {
    let commit = Control::Commit(ozzy_replication::Commit {
        scope: primary.driver.scope(),
        committed: primary.driver.normal().unwrap().snapshot().committed,
    });
    follower
        .driver
        .receive(
            primary.config.identity.replica_node_id,
            commit,
            Duration::ZERO,
        )
        .unwrap();
    let apply = follower.driver.begin_validation().unwrap();
    follower.journal.apply(apply).unwrap();
    follower.driver.apply_through(apply.committed()).unwrap();
}

/// Retire the first `segments` that `copy` sealed. All three hold operations
/// 1 to 5, the last of them one.
fn retire(controller: &mut Controller, copy: &mut Replica, segments: usize) {
    let retired = drive(
        controller,
        copy.journal.retire_confirmed_history(
            copy.driver.begin_validation().unwrap(),
            CheckpointId::from_bytes([94; 16]),
            ozzy_journal_segment::RetirementBudget {
                max_segments: segments,
                max_read_bytes: segments * 32768,
            },
        ),
    )
    .unwrap();
    assert_eq!(retired.unreferenced_segment_ids, [1, 2, 3][..segments]);
}

fn install_metadata(
    controller: &mut Controller,
    copy: &mut Replica,
    change: impl FnOnce(&mut ozzy_journal_segment::Manifest),
) {
    drive(controller, async {
        let stored = copy.journal.journal.ready_mut().unwrap();
        let mut manifest = stored.manifest().clone();
        manifest.parent_generation = manifest.generation;
        manifest.generation += 1;
        change(&mut manifest);
        stored.install_metadata(manifest).await.unwrap().unwrap();
    });
}
