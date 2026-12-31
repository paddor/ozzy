//! Copies stop, crash, lose links and messages, retire records, and change
//! views at random moments. A run follows from its seed alone. One that fails
//! prints it, with everything that happened.

use super::super::super::super::proposal::request;
use super::asking_voter::{BODY, FILL};
use super::donor_memory::{fill, shard_memory};
use super::retired_base::create;
use super::*;
use crate::memory::{Charge, Owner};
use crate::replica_actor::CheckpointWait;
use crate::replica_journal::AppendAdmissionError;
use std::collections::BTreeMap;

/// Steps in which the copies must get where they have to. Most take 2 ms.
const LIMIT: u32 = 60_000;

/// How often something may happen to two copies that have to serve.
const DISTURBANCES: u32 = 4;

/// Free bytes on a device that has room for the next segments, but not for
/// the reserve that a copy must leave when it takes a checkpoint.
const TIGHT: usize = 200_000;

/// The environment variable that names the seeds of the long tests: `17..18`.
const SEEDS: &str = "OZZY_COPY_CHAOS_SEEDS";

/// What a run does before everything works again.
#[derive(Debug, Clone, Copy)]
enum Plan {
    /// Random events.
    Loose,
    /// Random events, and then two copies must serve without the third.
    Pair,
    /// One copy falls behind what the others retired. Then one of those goes,
    /// and the two that are left must serve.
    Behind,
}

/// What happened in a run. A panic prints it.
struct Story {
    plan: Plan,
    seed: u64,
    events: Vec<String>,
}

impl Drop for Story {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let Self { plan, seed, events } = self;
            let again = format!("{SEEDS}={seed}..{} with chaos::stress", *seed + 1);
            eprintln!("{plan:?} failed with seed {seed} after {events:#?}\nrepeat: {again}");
        }
    }
}

/// Let every record age until it may go.
fn age() {
    CLOCK.with(|clock| clock.set(clock.get() + 10_000));
}

/// What the copies of a run went through.
#[derive(Debug, Clone, Copy, Default)]
struct Met {
    /// Views that ended before the copy elected for them led.
    given_up: u32,
    /// Checkpoint chunks sent to copies that fell behind.
    chunks: u32,
    /// Steps in which a copy had no room to take a checkpoint.
    short: u32,
    /// Steps in which a copy had no memory to take a checkpoint.
    starved: u32,
}

struct Chaos {
    story: Story,
    random: u64,
    cluster: Cluster,
    /// Links established so far.
    links: u64,
    /// The copy that the others have no link to.
    away: Option<usize>,
    /// The next record, and whether it is a large one once it was sent.
    sequence: u64,
    large: Option<bool>,
    /// The leader that has the next record, and its answer.
    pending: Option<(usize, std::pin::Pin<Box<PendingProposal>>)>,
    /// The last operation that a leader confirmed.
    confirmed: u64,
    /// Every position that a copy ever knew to be committed.
    known: BTreeMap<u64, Prefix>,
    statuses: Vec<ActorStatus>,
    /// Whether the device keeps no more than [`TIGHT`] bytes free.
    tight: bool,
    /// The payload memory of one copy, and all of it while it has none left.
    memory: Owner,
    held: Option<Vec<Charge>>,
    met: Met,
}

impl Chaos {
    fn new(plan: Plan, seed: u64) -> Self {
        CLOCK.with(|clock| clock.set(1_000));
        let memory = shard_memory();
        // It stays set, for the copy may start again.
        MEMORY.set(Some(((seed / 3 % 3) as u8, memory.clone())));
        let mut cluster = Cluster::new();
        cluster.submit(0, "create", create);
        cluster.transport.sent = Some(Vec::new());
        Self {
            story: Story {
                plan,
                seed,
                events: Vec::new(),
            },
            random: seed,
            statuses: cluster.statuses(),
            cluster,
            links: 0,
            away: None,
            sequence: 0,
            large: None,
            pending: None,
            confirmed: 0,
            known: BTreeMap::new(),
            tight: false,
            memory,
            held: None,
            met: Met::default(),
        }
    }

    /// A random number below `bound`, by splitmix64.
    fn below(&mut self, bound: u64) -> u64 {
        self.random = self.random.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.random;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % bound
    }

    fn coin(&mut self) -> bool {
        self.below(2) == 0
    }

    fn any(&mut self, copies: &[usize]) -> usize {
        copies[self.below(copies.len() as u64) as usize]
    }

    fn note(&mut self, event: &str) {
        let at = self.cluster.now;
        self.story.events.push(format!("{at:?} {event}"));
    }

    fn step(&mut self, coarse: bool) {
        if coarse {
            self.cluster.now += Duration::from_micros(1_900);
        }
        if self.tight {
            let used = self.cluster.controller.image().used_space();
            self.cluster.controller.limit_space(Some(used + TIGHT));
        }
        if let Some(held) = &mut self.held {
            held.extend(fill(&self.memory));
        }
        self.cluster.steps(1);
        self.cluster.controller.take_trace();
        let sent = self.cluster.transport.sent.as_mut().unwrap();
        let chunks = (sent.drain(..)).filter(|(_, kind)| *kind == Opcode::SnapshotChunk);
        self.met.chunks += chunks.count() as u32;
        let now = self.cluster.statuses();
        for (copy, (old, new)) in self.statuses.iter().zip(&now).enumerate() {
            let elected = old.normal.is_none() && old.scope.view % 3 == copy as u64;
            self.met.given_up += u32::from(elected && new.scope.view > old.scope.view);
            self.met.short += u32::from(new.checkpoint_wait == Some(CheckpointWait::Room));
            self.met.starved += u32::from(new.checkpoint_wait == Some(CheckpointWait::Memory));
        }
        for normal in now.iter().filter_map(|status| status.normal) {
            self.know(normal.committed);
            self.know(normal.applied);
        }
        self.statuses = now;
        if let Some((leader, pending)) = &mut self.pending
            && let Poll::Ready(reply) = poll(pending.as_mut())
        {
            let leader = *leader;
            self.pending = None;
            // A leader that ended says nothing.
            if let Ok(reply) = reply {
                self.answered(leader, reply.outcome);
            }
        }
    }

    fn steps(&mut self, count: u64, coarse: bool) {
        for _ in 0..count {
            self.step(coarse);
        }
    }

    /// No two copies ever know different histories up to one position.
    fn know(&mut self, at: Prefix) {
        let known = *self.known.entry(at.op.0).or_insert(at);
        assert_eq!(known, at, "{:#?}", self.cluster.statuses());
    }

    fn answered(&mut self, leader: usize, outcome: ProposalOutcome) {
        match outcome {
            ProposalOutcome::Committed { through, .. } => {
                self.know(through);
                self.confirmed = self.confirmed.max(through.op.0);
            }
            // It was confirmed, nobody heard, and it has gone since.
            ProposalOutcome::Invalid(JournalError::ProducerAppend(
                AppendAdmissionError::RetryHistoryExpired,
            )) => {}
            // A leader without links may not know that another one followed.
            ProposalOutcome::Invalid(JournalError::ProducerAppend(
                AppendAdmissionError::SequenceGap,
            )) if self.followed(leader) => return,
            ProposalOutcome::Invalid(JournalError::RollCapacity) => return age(),
            ProposalOutcome::Invalid(error) => panic!("record {}: {error}", self.sequence),
            ProposalOutcome::NotAdmitted | ProposalOutcome::Unknown => return,
        }
        self.sequence += 1;
        self.large = None;
    }

    /// Whether some copy is in a later view than `leader`.
    fn followed(&self, leader: usize) -> bool {
        let view = |status: &ActorStatus| status.scope.view;
        self.statuses.iter().map(view).max() > Some(view(&self.statuses[leader]))
    }

    /// Send the next record to the leader, unless it is on its way.
    fn propose(&mut self, large: bool) {
        let leader = self.cluster.leader();
        let Some(leader) = leader.filter(|leader| Some(*leader) != self.away) else {
            return;
        };
        if self.pending.is_some() {
            return;
        }
        let normal = self.cluster.normal(leader);
        let mut buffer = normal
            .lease_proposal_buffer_with_limits(pipeline())
            .unwrap();
        let mut request = request(12, self.sequence, 1);
        // A retry repeats the record.
        if *self.large.get_or_insert(large) {
            request.records[0].parts = vec![&BODY[..]].into();
        }
        match buffer.prepare_append(request) {
            Err(JournalError::WouldBlock) if self.held.is_some() => return,
            prepared => prepared.unwrap(),
        }
        let sent = self.cluster.lanes[leader].try_submit(buffer);
        self.pending = sent.ok().map(|pending| (leader, Box::pin(pending)));
    }

    /// Confirm a record through whoever leads.
    fn confirm(&mut self, large: bool) {
        let sequence = self.sequence;
        for step in 0..LIMIT {
            if self.sequence > sequence {
                return;
            }
            if step % 50 == 0 {
                self.propose(large);
            }
            self.step(self.pending.is_none());
        }
        panic!("nothing confirms: {:#?}", self.cluster.statuses());
    }

    fn session(&mut self) -> LinkSessionId {
        self.links += 1;
        LinkSessionId::from_bytes((u128::from(self.links) << 64).to_be_bytes())
    }

    /// Give `copy` new links to all that are not away.
    fn link(&mut self, copy: usize) {
        for peer in (0..3).filter(|peer| *peer != copy) {
            if ![Some(copy), Some(peer)].contains(&self.away) {
                let session = self.session();
                self.cluster.join(peer, copy, session);
            }
        }
    }

    fn restart(&mut self, copy: usize) {
        let crash = self.coin();
        self.note(&format!("{copy} restarts, crash={crash}"));
        self.pending = None;
        let session = self.session();
        if crash {
            self.cluster.crash(copy, session);
        } else {
            self.cluster.reopen(copy, session, |stop| stop);
        }
        if let Some(away) = self.away {
            self.cluster.disconnect(copy, away);
            self.cluster.disconnect(away, copy);
        }
    }

    /// `copy` stops where it is, and its links go.
    fn leave(&mut self, copy: usize) {
        self.note(&format!("{copy} goes"));
        self.cluster.stop(copy, Stop::Disconnected);
        self.away = Some(copy);
        self.pending = None;
    }

    fn come_back(&mut self) {
        if let Some(back) = self.away.take() {
            self.cluster.transport.stopped.clear();
            self.restart(back);
        }
    }

    /// The copies that are not away.
    fn here(&self) -> Vec<usize> {
        (0..3).filter(|copy| Some(*copy) != self.away).collect()
    }

    fn event(&mut self) {
        let copy = self.below(3) as usize;
        match self.below(23) {
            0..=1 => {
                self.note(&format!("{copy} loses its links"));
                self.cluster.cut(copy);
            }
            2..=4 => {
                self.note(&format!("{copy} gets new links"));
                self.link(copy);
            }
            5..=6 if self.away != Some(copy) => self.restart(copy),
            7 if self.away.is_none() => self.leave(copy),
            8..=9 => self.come_back(),
            10..=12 => {
                self.note("large records");
                for _ in 0..=FILL {
                    self.propose(true);
                    for _ in 0..300 {
                        self.step(false);
                        if self.pending.is_none() {
                            break;
                        }
                    }
                }
                if self.coin() {
                    age();
                }
            }
            13..=14 => {
                self.note("records age");
                age();
            }
            15 => {
                let after = self.below(30) as u32;
                self.note(&format!("a message gets lost after {after}"));
                self.cluster.transport.loses = Some(after);
            }
            16 => {
                let mute = self.coin().then_some(copy);
                self.note(&format!("nobody hears {mute:?}"));
                self.cluster.transport.mute = mute;
            }
            17 => {
                let repeats = !self.cluster.transport.repeats;
                self.note(&format!("messages arrive twice: {repeats}"));
                self.cluster.transport.repeats = repeats;
            }
            18 => self.pass(),
            19 => {
                let (slow, lost) = (self.coin().then_some(copy), self.coin());
                self.note(&format!("data of {slow:?} waits, lost={lost}"));
                self.cluster.transport.slow = slow.into_iter().collect();
                self.cluster.transport.lost = lost;
            }
            20 => {
                let tight = !self.tight;
                self.tighten(tight);
            }
            21 => {
                let starve = self.held.is_none();
                self.starve(starve);
            }
            _ => self.propose(false),
        }
    }

    /// Leave the copies no room to take a checkpoint, or give it back.
    fn tighten(&mut self, tight: bool) {
        if self.tight != tight {
            self.note(&format!("the device gets full: {tight}"));
        }
        self.tight = tight;
        self.cluster.controller.limit_space(None);
    }

    /// Take all payload memory from the copy that has a bound, or give it back.
    fn starve(&mut self, starve: bool) {
        if self.held.is_some() != starve {
            self.note(&format!("a copy has no memory: {starve}"));
        }
        self.held = starve.then(Vec::new);
    }

    /// Time in which nobody runs.
    fn pass(&mut self) {
        let millis = self.below(3_000);
        self.note(&format!("{millis} ms pass"));
        self.cluster.now += Duration::from_millis(millis);
    }

    fn random_events(&mut self) {
        for _ in 0..20 + self.below(60) {
            self.event();
            let coarse = self.below(3) == 0;
            let steps = self.below(400);
            self.steps(steps, coarse);
        }
    }

    /// One copy falls behind what the others retired, and then one of those
    /// goes. Both the copy and the one that is left may have operations that
    /// nobody else has.
    fn fall_behind(&mut self) {
        for _ in 0..self.below(4) {
            let large = self.coin();
            self.confirm(large);
        }
        for copy in 0..3 {
            self.cluster.wait_caught_up(copy, "before");
        }
        for _ in 0..self.below(3) {
            let leader = self.cluster.leader().unwrap();
            self.restart(leader);
            self.confirm(false);
        }
        let old = self.below(3) as usize;
        let (alone, stops) = (self.below(8) as u8, self.coin());
        self.note(&format!("{old} falls behind, alone={alone} stops={stops}"));
        self.cluster.cut(old);
        self.away = Some(old);
        self.take_alone(old, alone / 2);
        if stops {
            self.cluster.transport.stopped.push(old);
        }
        let others = self.here();
        for _ in 0..=self.below(3) {
            for _ in 0..=FILL {
                self.confirm(true);
            }
            age();
            self.steps(400, false);
            if self.below(4) == 0 {
                let copy = self.any(&others);
                self.restart(copy);
            }
        }
        for _ in 0..self.below(4) {
            self.confirm(false);
        }
        self.cluster.transport.stopped.clear();
        if self.coin() {
            self.tighten(true);
        }
        let gone = self.any(&others);
        self.leave(gone);
        if self.below(3) == 0 {
            let left = 3 - old - gone;
            self.note(&format!("{left} takes operations alone"));
            self.take_alone(left, 2);
        }
        if self.coin() {
            self.starve(true);
        }
        let count = self.below(3) * 10_000;
        self.steps(count, false);
    }

    /// Give `copy` operations that nobody confirms, if it leads.
    fn take_alone(&mut self, copy: usize, count: u8) {
        drop(self.cluster.take_alone(copy, count));
        self.steps(200, false);
    }

    /// End what disturbs messages.
    fn calm(&mut self) {
        let transport = &mut self.cluster.transport;
        transport.mute = None;
        transport.loses = None;
        transport.slow.clear();
        transport.lost = false;
    }

    /// Two copies that have each other serve, though more happens to them,
    /// above all once one of them gave a view up.
    fn pair_serves(&mut self) {
        if self.away.is_none() {
            let copy = self.below(3) as usize;
            self.leave(copy);
        }
        self.calm();
        let pair = self.here();
        for &copy in &pair {
            if self.below(4) == 0 {
                self.restart(copy);
            }
        }
        self.link(pair[0]);
        let (sequence, mut given_up) = (self.sequence, self.met.given_up);
        let (mut left, mut due, mut served) = (DISTURBANCES, None, 0);
        let room = self.below(4_000) as u32;
        for step in 0..LIMIT {
            if step == room {
                self.tighten(false);
                self.starve(false);
            }
            self.step(true);
            if self.met.given_up != given_up && left > 0 && due.is_none() {
                let spread = [1, 4, 40, 400][self.below(4) as usize];
                due = Some(self.below(spread));
            }
            given_up = self.met.given_up;
            due = match due {
                Some(0) => {
                    self.disturb();
                    left -= 1;
                    (left > 0 && self.coin()).then(|| self.below(60))
                }
                due => due.map(|due| due - 1),
            };
            served = if self.serves() { served + 1 } else { 0 };
            if served > 20 && self.sequence > sequence && due.is_none() {
                return;
            }
            if served > 5 && step % 7 == 0 {
                CLOCK.with(|clock| clock.set(clock.get() + 1_000));
                self.propose(false);
            }
        }
        panic!("the pair does not serve: {:#?}", self.cluster.statuses());
    }

    /// Whether a copy leads, and all that are not away have what it has.
    fn serves(&self) -> bool {
        let here = self.here();
        self.cluster
            .leader()
            .is_some_and(|leader| here.contains(&leader))
            && (here.iter()).all(|&copy| has_caught_up(&self.cluster.nodes, copy))
    }

    /// Something happens to the copies that have to serve. Two of them are
    /// always left.
    fn disturb(&mut self) {
        self.cluster.transport.loses = None;
        let here = self.here();
        let copy = self.any(&here);
        match self.below(8) {
            0..=2 => self.restart(copy),
            3 => {
                let after = self.below(12) as u32;
                self.note(&format!("a message gets lost after {after}"));
                self.cluster.transport.loses = Some(after);
            }
            4 => {
                self.note(&format!("{copy} gets new links"));
                self.link(copy);
            }
            5 => self.pass(),
            6 => self.come_back(),
            _ => {
                self.come_back();
                self.leave(copy);
            }
        }
    }

    /// Everything works again. All copies get the same log, in which nothing
    /// that was confirmed is missing.
    fn heal(mut self) {
        self.note("everything works again");
        self.calm();
        self.tighten(false);
        self.starve(false);
        self.come_back();
        for copy in 0..3 {
            self.link(copy);
        }
        for _ in 0..2 {
            let mut served = 0;
            for _ in 0..LIMIT {
                self.step(true);
                served = if self.serves() { served + 1 } else { 0 };
                if served > 20 {
                    break;
                }
            }
            assert!(served > 20, "{:#?}", self.cluster.statuses());
            let leader = self.cluster.leader().unwrap();
            let committed = self.cluster.status(leader).normal.unwrap().committed;
            assert!(committed.op.0 >= self.confirmed, "lost {}", self.confirmed);
            // The next record fits only behind all that came before it.
            self.confirm(false);
        }
        self.cluster.finish();
    }
}

fn run(plan: Plan, seed: u64) -> Met {
    let mut chaos = Chaos::new(plan, seed);
    match plan {
        Plan::Loose => chaos.random_events(),
        Plan::Pair => {
            chaos.random_events();
            chaos.pair_serves();
        }
        Plan::Behind => {
            chaos.fall_behind();
            chaos.pair_serves();
        }
    }
    let met = chaos.met;
    chaos.heal();
    met
}

/// A few seeds. In one of them at least a view was given up, and a copy had no
/// memory for a checkpoint. Unless the plan rarely leads there, one got a
/// checkpoint. A copy that fell behind on purpose also waited for room. Other
/// seeds may do when a change of the copies moves the events of these.
fn few(plan: Plan, first: u64) {
    let met: Vec<_> = (first..first + 3).map(|seed| run(plan, seed)).collect();
    let loose = matches!(plan, Plan::Loose);
    let behind = matches!(plan, Plan::Behind);
    assert!(
        met.iter().any(|met| met.given_up > 0)
            && met.iter().any(|met| met.starved > 0)
            && (loose || met.iter().any(|met| met.chunks > 0))
            && (!behind || met.iter().any(|met| met.short > 0)),
        "seeds from {first} met too little: {met:?}"
    );
}

#[test]
fn copies_agree_whatever_happens_to_them() {
    few(Plan::Loose, 29);
}

#[test]
fn two_copies_serve_whatever_happened_before() {
    few(Plan::Pair, 19);
}

#[test]
fn a_copy_that_fell_behind_serves_with_the_one_that_is_left() {
    few(Plan::Behind, 11);
}

mod stress {
    use super::{Plan, SEEDS, run};
    use std::panic::catch_unwind;

    /// The seeds that the environment names, or many.
    fn many(plan: Plan) {
        let seeds = std::env::var(SEEDS).map_or(0..200, |seeds| {
            let (first, end) = seeds.split_once("..").expect("two seeds");
            first.parse().expect("the first seed")..end.parse().expect("the seed after the last")
        });
        let failed: Vec<_> = seeds
            .filter(|&seed| catch_unwind(|| run(plan, seed)).is_err())
            .collect();
        assert!(failed.is_empty(), "{plan:?} failed with seeds {failed:?}");
    }

    #[test]
    fn copies_agree_whatever_happens_to_them() {
        many(Plan::Loose);
    }

    #[test]
    fn two_copies_serve_whatever_happened_before() {
        many(Plan::Pair);
    }

    #[test]
    fn a_copy_that_fell_behind_serves_with_the_one_that_is_left() {
        many(Plan::Behind);
    }
}
