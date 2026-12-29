//! Copies on one shard fall behind what their primaries retained. They catch
//! up a few at a time, beside the partitions that go on, and whatever their
//! brokers' beats stand in for.

use super::super::super::super::proposal::request;
use super::super::healthy_pair::Forgery;
use super::super::healthy_pair::donor_memory::{fill, shard_memory};
use super::super::healthy_pair::retired_base::create;
use super::super::healthy_pair::waiting_copy::{foreign_schema, forged};
use super::*;
use crate::frontend::{BeatTiming, Beats};
use crate::replica_actor::{ActorStatus, CheckpointWait, ProposalSubmitter, SessionReplacement};
use crate::replica_journal::ProposalBuffer;
use ozzy_proto::{GroupId, Opcode};
use std::collections::{BTreeSet, VecDeque};
use std::sync::atomic::AtomicU64;

mod slow_primary;

/// The broker whose copies fall behind.
const COPIES: usize = 2;

/// Copies of a shard that take a checkpoint at the same time.
const AT_ONCE: usize = 2;

/// Records that fill a segment.
const FILL: u64 = 6;
static BODY: [u8; 7_000] = [7; 7_000];

struct Group {
    id: GroupId,
    /// The broker that leads its first view.
    leader: usize,
    lane: ProposalSubmitter,
    buffer: Option<ProposalBuffer>,
    /// Records confirmed.
    records: u64,
}

/// Three brokers, each with its shard, its device, and a copy of every group.
struct Brokers {
    devices: Vec<(Controller, Local)>,
    /// One of each broker, and one more of [`COPIES`] if it has two.
    shards: Vec<PartitionActors>,
    /// Data on its way to each shard. One that a copy cannot take yet holds up
    /// those behind it.
    data: Vec<VecDeque<(GroupId, Message)>>,
    groups: Vec<Group>,
    /// Groups whose messages to and from [`COPIES`] get lost.
    lost: Vec<GroupId>,
    /// Groups whose offers of a checkpoint get lost.
    unanswered: Vec<GroupId>,
    /// Groups whose copy can never take what it is offered.
    unfit: Vec<GroupId>,
    /// How late every offer of a checkpoint is, and the ones on their way.
    delay: Duration,
    delayed: VecDeque<(Duration, usize, GroupId, Message)>,
    /// Groups whose copy asked for a checkpoint.
    asked: BTreeSet<GroupId>,
    /// Offers of a checkpoint so far.
    offers: usize,
    /// The device of [`COPIES`] does nothing.
    stalled: bool,
    /// How the device of broker 0 works, if it takes its time.
    slow: Option<slow_primary::Device>,
    /// How many parts of a checkpoint or log arrive before one gets lost.
    loses: Option<u32>,
    /// When a primary last said that it works on what a copy asked for.
    pending: Option<Duration>,
    /// Broker 1 is gone.
    pair: bool,
    /// The beats of each broker, on one clock.
    beats: Option<(Vec<Beats>, Arc<AtomicU64>)>,
    /// The session of [`COPIES`] with both others, unless its links are down.
    session: Option<LinkSessionId>,
    now: Duration,
}

impl Brokers {
    fn new(count: u8) -> Self {
        Self::across(count, 1)
    }

    /// As [`Self::new`], with the copies of [`COPIES`] in this many shards.
    fn across(count: u8, shards: usize) -> Self {
        CLOCK.with(|clock| clock.set(1_000));
        let mut devices: Vec<_> = (0..3).map(|_| setup()).collect();
        let mut assigned: Vec<_> = (0..COPIES + shards).map(|_| Vec::new()).collect();
        let mut groups = Vec::new();
        for group in 0..count {
            let leader = usize::from(group % 3);
            for (broker, (controller, io)) in devices.iter_mut().enumerate() {
                // The copies retire once a second, as the brokers do.
                let interval = if broker == COPIES { 60_000 } else { 1 };
                let settings = ActorSettings {
                    retention_interval: Some(Duration::from_millis(interval)),
                    segments: 64,
                    ..Default::default()
                };
                let mut actor = configured_actor(controller, io, group, broker as u8, settings);
                if broker == leader {
                    groups.push(Group {
                        id: actor.status().scope.group_id,
                        leader,
                        lane: actor.take_submitter().unwrap(),
                        buffer: Some(actor.lease_proposal_buffer().unwrap()),
                        records: 0,
                    });
                }
                let actor = Actor::new(actor);
                let shard = if broker == COPIES {
                    COPIES + usize::from(group) % shards
                } else {
                    broker
                };
                assigned[shard].push(PartitionActor::Replicated(actor));
            }
        }
        let count = usize::from(count);
        Self {
            devices,
            data: vec![VecDeque::new(); COPIES + shards],
            shards: (assigned.into_iter())
                .map(|actors| PartitionActors::new(actors, count, count).unwrap())
                .collect(),
            groups,
            lost: Vec::new(),
            unanswered: Vec::new(),
            unfit: Vec::new(),
            delay: Duration::ZERO,
            delayed: VecDeque::new(),
            asked: BTreeSet::new(),
            offers: 0,
            stalled: false,
            slow: None,
            loses: None,
            pending: None,
            pair: false,
            beats: None,
            session: Some(actor_config().sessions[0]),
            now: Duration::ZERO,
        }
    }

    /// Let idle groups rest on beats.
    fn with_beats(mut self) -> Self {
        let clock = Arc::new(AtomicU64::new(0));
        let timing = BeatTiming {
            interval: Duration::from_millis(1),
            timeout: Duration::from_secs(1),
        };
        let beats: Vec<_> = (0..3)
            .map(|broker| {
                let peers = (0..3).filter(|peer| *peer != broker).map(node);
                let clock = clock.clone();
                Beats::new([0], peers, timing, 1, move || {
                    Duration::from_nanos(clock.load(Ordering::Relaxed))
                })
            })
            .collect();
        self.shards = (self.shards.into_iter().zip(&beats))
            .map(|(shard, beats)| shard.with_beats(beats.clone(), 0))
            .collect();
        self.beats = Some((beats, clock));
        self
    }

    /// Visit only partitions that something woke for a whole second.
    fn without_sweeps(mut self) -> Self {
        let sweep = Duration::from_secs(1);
        self.shards = (self.shards.into_iter())
            .map(|shard| shard.with_safety_sweep(sweep))
            .collect();
        self
    }

    fn beat(&self) {
        let Some((beats, clock)) = &self.beats else {
            return;
        };
        clock.store(self.now.as_nanos() as u64, Ordering::Relaxed);
        for (from, sender) in beats.iter().enumerate() {
            let mut sources = Vec::new();
            sender.report(&mut sources);
            for (to, receiver) in beats.iter().enumerate().filter(|(to, _)| *to != from) {
                let session = if from == COPIES || to == COPIES {
                    self.session
                } else {
                    Some(actor_config().sessions[0])
                };
                if let Some(session) = session {
                    receiver.observe(node(from), session, sources.iter().copied());
                }
            }
        }
    }

    fn step(&mut self, time: Duration) {
        self.now += time;
        self.beat();
        let mut messages = Vec::new();
        for (at, shard) in self.shards.iter_mut().enumerate() {
            let from = at.min(COPIES);
            let mut cx = Context::from_waker(Waker::noop());
            let result = shard.poll_progress(&mut cx, self.now, |_, message| {
                let group = group_of(&message);
                let kind = opcode(&message);
                // The other two are well, so no copy has a reason to leave.
                assert!(from != COPIES || kind != Opcode::ExitView);
                if kind == Opcode::HistoryPending {
                    self.pending = Some(self.now);
                }
                if kind == Opcode::Recovery {
                    self.asked.insert(group);
                }
                let part = matches!(kind, Opcode::SnapshotChunk | Opcode::Ops);
                let unlucky = part && self.loses == Some(0);
                if part {
                    self.loses = self.loses.and_then(|parts| parts.checked_sub(1));
                }
                for (to, mut message) in route(from, message) {
                    let lost = self.pair && (from == 1 || to == 1)
                        || (from == COPIES || to == COPIES) && self.lost.contains(&group)
                        || kind == Opcode::RecoveryState && self.unanswered.contains(&group);
                    if lost || unlucky {
                        continue;
                    }
                    if kind == Opcode::RecoveryState {
                        self.offers += 1;
                        if self.unfit.contains(&group) {
                            let number = self.groups.iter().position(|known| known.id == group);
                            let forge: Forgery = Box::new(foreign_schema);
                            message = forged(&message, number.unwrap() as u8, from, &forge);
                        }
                        let at = self.now + self.delay;
                        self.delayed.push_back((at, to, group, message));
                    } else {
                        messages.push((to, group, message));
                    }
                }
                Ok(())
            });
            assert!(result.is_pending(), "scheduler stopped: {result:?}");
        }
        while let Some((_, to, group, message)) =
            self.delayed.pop_front_if(|(at, ..)| *at <= self.now)
        {
            messages.push((to, group, message));
        }
        for (to, group, message) in messages {
            let shard = self.shard(to, group);
            if is_data(&message) {
                self.data[shard].push_back((group, message));
            } else {
                assert!(deliver_to(
                    &mut self.shards[shard],
                    group,
                    &message,
                    self.now
                ));
            }
        }
        for (shard, data) in self.shards.iter_mut().zip(&mut self.data) {
            while let Some((group, message)) = data.front()
                && deliver_to(shard, *group, message, self.now)
            {
                data.pop_front();
            }
        }
        for (broker, (controller, _)) in self.devices.iter_mut().enumerate() {
            match &mut self.slow {
                Some(device) if broker == 0 => device.work(controller, self.now),
                _ if self.stalled && broker == COPIES => {}
                _ => settle(controller, &[]),
            }
            controller.take_trace();
        }
    }

    /// Step until `done`, for at most a second of broker time.
    fn run_until(&mut self, mut done: impl FnMut(&Self) -> bool) -> bool {
        for _ in 0..10_000 {
            if done(self) {
                return true;
            }
            self.step(Duration::from_micros(100));
        }
        false
    }

    /// As [`Self::run_until`] in larger steps, for at most 20 seconds.
    fn pass_until(&mut self, mut done: impl FnMut(&Self) -> bool) -> bool {
        for _ in 0..10_000 {
            if done(self) {
                return true;
            }
            self.step(Duration::from_millis(2));
        }
        false
    }

    /// The shard of `broker` that has the copy of `group`.
    fn shard(&self, broker: usize, group: GroupId) -> usize {
        let shards = broker..self.shards.len();
        let has = |shard: &usize| self.shards[*shard].status(group).is_some();
        shards.into_iter().find(has).expect("a copy on each broker")
    }

    fn status(&self, broker: usize, group: usize) -> ActorStatus {
        let id = self.groups[group].id;
        let shard = &self.shards[self.shard(broker, id)];
        let Some(PartitionStatus::Replicated(status)) = shard.status(id) else {
            panic!("group {group} on broker {broker}");
        };
        assert_eq!(status.scope.view, 0, "group {group} left its view");
        status
    }

    /// Whether the copy of `group` has everything its leader has.
    fn follows(&self, group: usize) -> bool {
        let applied = |broker| {
            let normal = self.status(broker, group).normal?;
            Some((normal.applied, normal.applied == normal.accepted))
        };
        let leader = applied(self.groups[group].leader);
        leader.is_some_and(|(_, all)| all) && applied(COPIES) == leader
    }

    /// Whether the copy of `group` left its role for a checkpoint.
    fn installs(&self, group: usize) -> bool {
        self.status(COPIES, group).normal.is_none()
    }

    /// Confirm what `fill` writes in each of `groups`.
    fn submit(&mut self, groups: &[usize], fill: impl Fn(&mut ProposalBuffer, &mut u64)) {
        let mut pending = Vec::new();
        for &index in groups {
            let group = &mut self.groups[index];
            let mut buffer = group.buffer.take().unwrap();
            buffer.clear();
            fill(&mut buffer, &mut group.records);
            let proposal = Box::pin(group.lane.try_submit(buffer).unwrap());
            pending.push((index, proposal));
        }
        for _ in 0..10_000 {
            pending.retain_mut(|(index, proposal)| {
                let Poll::Ready(reply) = poll(proposal.as_mut()) else {
                    return true;
                };
                let reply = reply.unwrap();
                let outcome = reply.outcome;
                assert!(
                    matches!(outcome, ProposalOutcome::Committed { .. }),
                    "{outcome:?}"
                );
                self.groups[*index].buffer = Some(reply.buffer);
                false
            });
            if pending.is_empty() {
                return;
            }
            self.step(Duration::from_micros(100));
        }
        panic!("nobody confirmed {} proposals", pending.len());
    }

    /// Confirm a record of `body` in each of `groups`.
    fn append(&mut self, groups: &[usize], body: &'static [u8]) {
        self.submit(groups, |buffer, sequence| {
            let mut append = request(12, *sequence, 1);
            append.records[0].parts = vec![body].into();
            buffer.prepare_append(append).unwrap();
            *sequence += 1;
        });
    }

    /// Confirm records that fill `segments` in each of `groups`.
    fn fill(&mut self, groups: &[usize], segments: u64) {
        for _ in 0..segments * FILL {
            self.append(groups, &BODY);
            // The leader allocates its next segment in the background.
            for _ in 0..20 {
                self.step(Duration::from_micros(100));
            }
        }
    }

    fn create(&mut self) {
        let all: Vec<_> = (0..self.groups.len()).collect();
        self.submit(&all, |buffer, _| create(buffer));
        assert!(self.run_until(|brokers| all.iter().all(|&group| brokers.follows(group))));
    }

    /// Have the leaders of `groups` retire all that their copies hold.
    fn retire(&mut self, groups: &[usize]) {
        for _ in 0..FILL {
            self.append(groups, &BODY);
        }
        let oldest = |brokers: &Self| -> Vec<_> {
            let oldest = |&group: &usize| brokers.oldest(brokers.groups[group].leader, group);
            groups.iter().map(oldest).collect()
        };
        let old = oldest(self);
        CLOCK.with(|clock| clock.set(clock.get() + 10_000));
        let retired = self.run_until(|brokers| {
            let mut segments = oldest(brokers).into_iter().zip(&old);
            segments.all(|(now, old)| now > *old)
        });
        assert!(retired);
    }

    /// The first segment that `broker` still has of `group`.
    fn oldest(&self, broker: usize, group: usize) -> Option<u64> {
        self.segments(broker, group).next()
    }

    /// The segments that `broker` has of `group`.
    fn segments(&self, broker: usize, group: usize) -> impl Iterator<Item = u64> {
        let image = self.devices[broker].0.image();
        (0..64).filter(move |id| {
            let path = format!("/g{group}-b{broker}/segments/{id}.log");
            image.exists(std::path::Path::new(&path), false)
        })
    }

    /// Have the copies of `behind` miss all that the others do now, up to the
    /// retirement of what those copies lack.
    fn leave_behind(&mut self, behind: &[usize]) {
        self.lost = behind.iter().map(|&at| self.groups[at].id).collect();
        self.retire(behind);
        self.lost.clear();
    }

    fn close(self) {
        CLOCK.with(|clock| clock.set(123));
        let mut shards = self.shards.into_iter();
        for (broker, (mut controller, _)) in self.devices.into_iter().enumerate() {
            let own = if broker == COPIES { usize::MAX } else { 1 };
            close_set(&mut controller, shards.by_ref().take(own));
        }
    }
}

fn node(broker: usize) -> NodeId {
    NodeId::from_bytes([broker as u8 + 1; 16])
}

/// The copies of `behind` catch up while `serving` confirms records.
fn catch_up_beside(count: u8, behind: &[usize], serving: usize) {
    let mut brokers = Brokers::new(count);
    brokers.create();
    brokers.leave_behind(behind);

    let mut most = 0;
    while !behind.iter().all(|&group| brokers.follows(group)) {
        let started = brokers.now;
        brokers.append(&[serving], b"served");
        let took = brokers.now.checked_sub(started).unwrap();
        assert!(took < Duration::from_millis(20), "{took:?}");
        // A copy that has to wait asks nobody, so nothing is pinned for it.
        let takes = |&&group: &&usize| {
            let normal = brokers.status(COPIES, group).normal;
            let lags = normal.is_none_or(|normal| normal.accepted.op.0 < FILL);
            lags && brokers.asked.contains(&brokers.groups[group].id)
        };
        assert!(behind.iter().filter(takes).count() <= AT_ONCE);
        let installing = behind.iter().filter(|&&group| brokers.installs(group));
        most = most.max(installing.count());
    }
    assert_eq!(most, AT_ONCE, "they take turns only when they must");
    brokers.append(behind, b"voted");
    brokers.close();
}

#[test]
fn two_partitions_of_a_shard_catch_up_while_a_third_one_serves() {
    catch_up_beside(3, &[0, 1], 2);
}

#[test]
fn more_partitions_than_may_catch_up_at_once_take_turns() {
    catch_up_beside(8, &[0, 1, 3, 4, 6, 7], 2);
}

/// Two copies in this many shards, on a device with room to replace the log of
/// one of them, but not of both at once. The new logs are no longer than the
/// old ones, so each could go on without the other.
fn share_a_device_that_is_almost_full(shards: usize) {
    for spare in [15, 18] {
        let mut brokers = Brokers::across(2, shards);
        brokers.create();
        brokers.fill(&[0, 1], 4);
        let follow = |brokers: &Brokers| brokers.follows(0) && brokers.follows(1);
        assert!(brokers.run_until(follow));
        brokers.lost = brokers.groups.iter().map(|group| group.id).collect();
        brokers.fill(&[0, 1], 2);
        brokers.retire(&[0, 1]);
        // The leaders go on and retire the rest.
        let retired = |brokers: &Brokers| {
            (brokers.groups.iter().enumerate())
                .all(|(at, group)| brokers.segments(group.leader, at).count() == 1)
        };
        assert!(brokers.run_until(retired), "{spare}");
        brokers.fill(&[0, 1], 3);

        let device = &mut brokers.devices[COPIES].0;
        let used = device.image().used_space();
        device.limit_space(Some(used + spare * 32_768));
        brokers.lost.clear();
        let lack_room = |brokers: &Brokers| {
            [0, 1].map(|group| brokers.status(COPIES, group).checkpoint_wait)
                == [Some(CheckpointWait::Room); 2]
        };
        assert!(brokers.run_until(lack_room), "{spare}");
        assert!(brokers.within(60, follow), "{spare}: {}", brokers.offers);
        brokers.append(&[0, 1], b"voted");
        brokers.close();
    }
}

#[test]
fn copies_of_a_shard_that_lack_room_together_go_on_one_after_the_other() {
    share_a_device_that_is_almost_full(1);
}

#[test]
fn copies_of_two_shards_that_lack_room_together_go_on_one_after_the_other() {
    share_a_device_that_is_almost_full(2);
}

/// The next copy in line needs no timer and no message to notice.
#[test]
fn a_turn_that_ends_wakes_the_copy_that_waits_for_it() {
    let mut brokers = Brokers::new(4).without_sweeps();
    brokers.create();
    let behind = [0, 1, 3];
    brokers.leave_behind(&behind);
    let installing = |brokers: &Brokers| {
        let all = behind.iter().filter(|&&group| brokers.installs(group));
        all.count()
    };
    assert!(brokers.run_until(|brokers| installing(brokers) == AT_ONCE));
    assert!(brokers.run_until(|brokers| installing(brokers) < AT_ONCE));
    assert_eq!(brokers.asked.len(), AT_ONCE);
    for _ in 0..100 {
        brokers.step(Duration::ZERO);
    }
    assert_eq!(brokers.asked.len(), behind.len());
    assert!(brokers.pass_until(|brokers| behind.iter().all(|&group| brokers.follows(group))));
    let missed = brokers.shards[COPIES].sweep_progress();
    assert_eq!(missed, 0);
    brokers.append(&behind, b"voted");
    brokers.close();
}

/// Groups 0 and 1, which `fail` keeps from catching up, get the first turns, and
/// 3 and 4 the next ones.
fn catch_up_after(fail: impl Fn(&mut Brokers, Vec<GroupId>)) -> Brokers {
    let mut brokers = Brokers::new(5);
    brokers.create();
    let behind = [0, 1, 3, 4];
    brokers.leave_behind(&behind);
    let ids = |brokers: &Brokers, groups: [usize; 2]| groups.map(|at| brokers.groups[at].id);
    let (first, next) = (ids(&brokers, [0, 1]), ids(&brokers, [3, 4]));
    brokers.lost = next.into();
    fail(&mut brokers, first.into());
    assert!(brokers.run_until(|brokers| brokers.asked.len() == 2));
    brokers.lost.clear();
    assert!(brokers.pass_until(|brokers| brokers.follows(3) && brokers.follows(4)));
    assert!(!brokers.follows(0) && !brokers.follows(1));
    brokers
}

/// Two copies that get no answer do not keep the turns that others wait for.
#[test]
fn a_copy_whose_primary_stays_silent_lets_the_others_go_first() {
    let mut brokers = catch_up_after(|brokers, first| brokers.unanswered = first);
    brokers.unanswered.clear();
    assert!(brokers.pass_until(|brokers| brokers.follows(0) && brokers.follows(1)));
    brokers.append(&[0, 1, 3, 4], b"voted");
    brokers.close();
}

/// Their turns are over only once what they staged is gone.
#[test]
fn a_copy_keeps_its_turn_until_nothing_is_staged_with_it() {
    let mut brokers = Brokers::new(5);
    brokers.create();
    brokers.leave_behind(&[0, 1, 3, 4]);
    let ids = |groups: [usize; 2]| groups.map(|at| brokers.groups[at].id);
    let (first, next) = (ids([0, 1]), ids([3, 4]));
    brokers.lost = next.into();
    assert!(brokers.run_until(|brokers| brokers.installs(0) && brokers.installs(1)));
    for _ in 0..20 {
        brokers.step(Duration::from_micros(100));
    }

    // Their primary falls silent, and then their own disk.
    brokers.lost = first.into();
    brokers.asked.clear();
    for _ in 0..200 {
        brokers.step(Duration::from_millis(1));
    }
    let working =
        |brokers: &Brokers| [0, 1].map(|group| brokers.status(COPIES, group).disk_pending);
    assert_eq!(working(&brokers), [false; 2]);
    brokers.stalled = true;
    assert!(brokers.pass_until(|brokers| working(brokers) == [true; 2]));
    for _ in 0..200 {
        brokers.step(Duration::from_millis(1));
    }
    assert!(brokers.asked.is_empty(), "{:?}", brokers.asked);

    brokers.stalled = false;
    assert!(brokers.run_until(|brokers| brokers.asked.is_superset(&next.into())));
    brokers.lost.clear();
    let all = [0, 1, 3, 4];
    assert!(brokers.pass_until(|brokers| all.iter().all(|&group| brokers.follows(group))));
    brokers.append(&all, b"voted");
    brokers.close();
}

/// Nor do two copies that have to wait for another checkpoint keep the turns.
#[test]
fn a_copy_that_has_to_wait_lets_the_others_go_first() {
    let mut brokers = catch_up_after(|brokers, first| brokers.unfit = first);
    brokers.append(&[0, 1, 3, 4], b"confirmed");
    brokers.close();
}

/// Each answer comes when the copy has given up what it answers, unless the
/// copy waits longer each time.
#[test]
fn a_slow_primary_gets_the_time_it_needs() {
    let mut brokers = Brokers::new(1);
    brokers.create();
    brokers.leave_behind(&[0]);
    brokers.delay = Duration::from_millis(1_500);
    assert!(brokers.pass_until(|brokers| brokers.follows(0)));
    brokers.append(&[0], b"voted");
    brokers.close();
}

/// The copy stops for an offer only when all that it wrote is on its disk, and
/// what it had yet to write goes with its old log.
#[test]
fn a_copy_finishes_its_writes_before_it_takes_an_offer() {
    let mut brokers = Brokers::new(1);
    brokers.create();
    let accepted = |brokers: &Brokers| {
        let normal = brokers.status(COPIES, 0).normal.unwrap();
        normal.accepted.op
    };
    let old = accepted(&brokers);
    brokers.stalled = true;
    // All that the copy accepts before it wrote any. One more would wait
    // outside it, and the copy would not ask for what follows that one.
    for _ in 0..9 {
        brokers.append(&[0], b"unfinished");
    }
    assert!(brokers.run_until(|brokers| accepted(brokers).0 == old.0 + 9));
    for _ in 0..20 {
        brokers.step(Duration::from_micros(100));
    }
    brokers.leave_behind(&[0]);
    assert!(brokers.run_until(|brokers| brokers.offers > 0));
    for _ in 0..500 {
        brokers.step(Duration::from_millis(1));
        assert!(!brokers.installs(0));
    }
    // It keeps the offer meanwhile, and says that it is behind.
    assert!(brokers.offers < 5, "{}", brokers.offers);
    let behind = |brokers: &Brokers| brokers.status(COPIES, 0).behind;
    let primary = behind(&brokers);
    assert!(primary.is_some_and(|primary| primary != node(COPIES)));
    brokers.stalled = false;
    assert!(brokers.run_until(|brokers| brokers.installs(0)));
    assert_eq!(behind(&brokers), primary);
    assert!(brokers.run_until(|brokers| brokers.follows(0)));
    assert_eq!(behind(&brokers), None);
    brokers.append(&[0], b"voted");
    brokers.close();
}

#[test]
fn a_shard_sleeps_while_its_disk_hangs() {
    let mut brokers = Brokers::new(1);
    brokers.create();
    brokers.leave_behind(&[0]);
    assert!(brokers.run_until(|brokers| brokers.installs(0)));
    while brokers.installs(0) {
        let count = Arc::new(Wakes(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        let mut turn = || {
            let before = count.0.load(Ordering::Relaxed);
            let shard = &mut brokers.shards[COPIES];
            let result =
                shard.poll_progress(&mut Context::from_waker(&waker), brokers.now, |_, _| Ok(()));
            assert!(result.is_pending(), "scheduler stopped: {result:?}");
            count.0.load(Ordering::Relaxed) != before
        };
        assert!((0..10).any(|_| !turn()), "the shard keeps turning");
        brokers.step(Duration::from_micros(100));
    }
    brokers.close();
}

/// Its disk may take longer than any timeout for each step.
#[test]
fn a_slow_disk_does_not_end_the_view_of_a_copy_that_catches_up() {
    for steps in (0..).step_by(7) {
        let mut brokers = Brokers::new(1);
        brokers.create();
        brokers.leave_behind(&[0]);
        assert!(brokers.run_until(|brokers| brokers.installs(0)));
        for _ in 0..steps {
            brokers.step(Duration::from_micros(100));
        }
        brokers.stalled = true;
        // The last step may be done, and only its outcome be missing.
        for _ in 0..5 {
            brokers.step(Duration::from_millis(10));
        }
        if !brokers.installs(0) {
            assert!(steps > 50, "{steps}");
            brokers.stalled = false;
            return brokers.close();
        }
        for _ in 0..500 {
            brokers.step(Duration::from_millis(10));
        }
        brokers.stalled = false;
        assert!(brokers.pass_until(|brokers| brokers.follows(0)));
        brokers.append(&[0], b"voted");
        brokers.close();
    }
}

/// A copy that ran out of memory on the way takes no room while it waits.
#[test]
fn a_copy_that_waits_has_nothing_staged() {
    let mut stored = 0;
    for steps in (0..).step_by(8) {
        let memory = shard_memory();
        MEMORY.set(Some((COPIES as u8, memory.clone())));
        let mut brokers = Brokers::new(1);
        MEMORY.set(None);
        brokers.create();
        brokers.lost = vec![brokers.groups[0].id];
        brokers.retire(&[0]);
        // The log after the checkpoint takes memory of its own.
        brokers.append(&[0], &BODY);
        brokers.lost.clear();
        let used = |brokers: &Brokers| brokers.devices[COPIES].0.image().used_space();
        let before = used(&brokers);
        assert!(brokers.run_until(|brokers| brokers.installs(0)));
        for _ in 0..steps {
            brokers.step(Duration::from_micros(100));
        }
        if !brokers.installs(0) {
            assert!(stored > 3, "{stored}");
            return brokers.close();
        }
        stored += u32::from(used(&brokers) > before);
        let held = fill(&memory);
        let waits = |brokers: &Brokers| brokers.status(COPIES, 0).checkpoint_wait;
        assert!(brokers.pass_until(|brokers| waits(brokers).is_some() || !brokers.installs(0)));
        if brokers.installs(0) {
            for _ in 0..50 {
                brokers.step(Duration::from_millis(2));
            }
            assert_eq!(waits(&brokers), Some(CheckpointWait::Memory));
            let now = used(&brokers);
            assert!(now <= before, "{steps}: {before} {now}");
        }
        drop(held);
        assert!(brokers.pass_until(|brokers| brokers.follows(0)));
        brokers.close();
    }
}

/// Nothing of the old log waits for the next retention turn.
#[test]
fn the_log_that_a_copy_replaced_goes_at_once() {
    let mut brokers = Brokers::new(1);
    brokers.create();
    brokers.leave_behind(&[0]);
    let old = brokers.oldest(COPIES, 0);
    assert!(brokers.run_until(|brokers| brokers.follows(0)));
    let end = brokers.now + Duration::from_millis(50);
    assert!(brokers.run_until(|brokers| brokers.oldest(COPIES, 0) > old));
    assert!(brokers.now < end, "{:?}", brokers.now);
    brokers.close();
}

/// Nothing keeps a primary awake that rests with its other backup. It hears
/// the copy that comes back all the same, and all three rest again.
#[test]
fn a_copy_of_a_resting_group_catches_up_and_rests() {
    let mut brokers = Brokers::new(1).with_beats();
    brokers.create();
    let group = brokers.groups[0].id;
    let rest = |brokers: &Brokers, voters: &[usize]| {
        (voters.iter()).all(|&broker| brokers.shards[broker].resting(group) == Some(true))
    };
    let source = |brokers: &Brokers| {
        let (beats, _) = brokers.beats.as_ref().unwrap();
        beats[COPIES].source(0, Beats::part(group)).unwrap()
    };
    assert!(brokers.run_until(|brokers| rest(brokers, &[0, 1, 2])));
    let said = source(&brokers);

    let old = brokers.session.take().unwrap();
    for (one, other) in [(COPIES, 0), (COPIES, 1), (0, COPIES), (1, COPIES)] {
        let now = brokers.now;
        let shard = &mut brokers.shards[one];
        shard
            .disconnect_session(group, node(other), old, now)
            .unwrap();
    }
    brokers.lost = vec![group];
    brokers.retire(&[0]);
    assert!(brokers.run_until(|brokers| rest(brokers, &[0, 1])));
    assert_eq!(source(&brokers), said);

    let fresh = LinkSessionId::from_bytes([170; 16]);
    brokers.session = Some(fresh);
    for (one, other) in [(COPIES, 0), (COPIES, 1), (0, COPIES), (1, COPIES)] {
        let now = brokers.now;
        let replacement = SessionReplacement {
            expected: LinkSessionId::from_bytes([0; 16]),
            replacement: fresh,
        };
        let shard = &mut brokers.shards[one];
        shard
            .replace_session(group, node(other), replacement, now)
            .unwrap();
    }
    brokers.lost.clear();
    assert!(brokers.run_until(|brokers| brokers.installs(0)));
    // It keeps its view, but not what it said as a backup of it.
    assert!(brokers.run_until(|brokers| source(brokers) != said));
    assert!(brokers.run_until(|brokers| brokers.follows(0) && rest(brokers, &[0, 1, 2])));
    brokers.append(&[0], b"voted");
    brokers.close();
}
