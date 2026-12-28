//! A copy recovers while its leader's shard, or its own, is out of payload
//! memory.

use super::asking_voter::FILL;
use super::retired_base::{create, oldest_segment, retired_cluster};
use super::*;
use crate::memory::{Charge, Domain, Limits, Owner};
use crate::replica_actor::CheckpointWait;

const BYTES: usize = 1 << 32;

const NO_MEMORY: &str = "no memory to take a checkpoint";
pub(super) const GOES_ON: &str = "no longer waits for a checkpoint";

/// How often this thread logged a line with `part` in it.
pub(super) fn logged(part: &str) -> usize {
    let own = std::thread::current();
    let logs = crate::profiling::recent_logs();
    let mine = logs.iter().filter(|log| Some(&*log.thread) == own.name());
    mine.filter(|log| log.message.contains(part)).count()
}

pub(in crate::replica_journal::owned::tests) fn shard_memory() -> Owner {
    let limits = Limits {
        bytes: BYTES,
        buffers: 4096,
        cache_bytes: BYTES,
    };
    Domain::new(None, BYTES).unwrap().owner(limits).unwrap()
}

/// Take all of `memory` that is left.
pub(in crate::replica_journal::owned::tests) fn fill(memory: &Owner) -> Vec<Charge> {
    memory.trim_cache();
    let mut held = Vec::new();
    let mut size = BYTES;
    while size > 0 {
        match memory.try_charge(size) {
            Ok(charge) => held.push(charge),
            Err(_) => size /= 2,
        }
    }
    held
}

/// The copy asks for the leader's checkpoint, and there is no room to read a
/// chunk of it. The leader sends nothing and goes on. The copy asks again and
/// recovers once there is room.
#[test]
fn a_leader_without_memory_for_a_checkpoint_goes_on() {
    let memory = shard_memory();
    MEMORY.set(Some((0, memory.clone())));
    let mut cluster = retired_cluster();
    MEMORY.set(None);

    let held = fill(&memory);
    cluster.quarantine(2);
    cluster.steps(5_000);
    assert_eq!(cluster.leader(), Some(0));
    assert!(matches!(cluster.nodes[2], Node::Recovering(_)));

    drop(held);
    let recovered = cluster.run_until(|nodes| matches!(nodes[2], Node::Normal(_)));
    assert!(recovered, "{:#?}", cluster.statuses());
    cluster.wait_caught_up(2, "the recovered copy");
    CLOCK.with(|clock| clock.set(123));
    cluster.close();
}

/// The copy says what its recovery waits for, once: before it has the
/// checkpoint's beginning, and after it asked for the first part.
#[test]
fn a_recovering_copy_without_memory_says_so_and_goes_on() {
    for (round, asked) in [false, true].into_iter().enumerate() {
        let memory = shard_memory();
        MEMORY.set(Some((2, memory.clone())));
        let mut cluster = retired_cluster();
        cluster.quarantine(2);
        MEMORY.set(None);

        if asked {
            cluster.transport.sent = Some(Vec::new());
            while !(cluster.transport.sent.as_ref().unwrap()).contains(&(2, Opcode::SnapshotBegin))
            {
                assert!(cluster.now < Duration::from_secs(10));
                cluster.steps(1);
            }
        }
        let held = fill(&memory);
        let wait = |nodes: &[Node]| nodes[2].status().checkpoint_wait;
        let waits = cluster.run_until(|nodes| wait(nodes).is_some());
        assert!(waits, "{:#?}", cluster.statuses());
        cluster.steps(5_000);
        assert_eq!(wait(&cluster.nodes), Some(CheckpointWait::Memory));
        assert_eq!((logged(NO_MEMORY), logged(GOES_ON)), (round + 1, round));

        drop(held);
        let recovered = cluster.run_until(|nodes| matches!(nodes[2], Node::Normal(_)));
        assert!(recovered, "{:#?}", cluster.statuses());
        cluster.wait_caught_up(2, "the recovered copy");
        assert_eq!(wait(&cluster.nodes), None);
        assert_eq!((logged(NO_MEMORY), logged(GOES_ON)), (round + 1, round + 1));
        CLOCK.with(|clock| clock.set(123));
        cluster.close();
    }
}

/// Three brokers, of which `broker` has the memory that comes with them.
/// Broker 2 misses twelve records, more than a leader keeps to send again.
fn lagging_copy(broker: u8) -> (Cluster, Owner) {
    let memory = shard_memory();
    MEMORY.set(Some((broker, memory.clone())));
    let mut cluster = Cluster::new();
    MEMORY.set(None);
    cluster.transport.slow = vec![2];
    cluster.transport.lost = true;
    for body in 1..=12 {
        cluster.propose(0, body, "without the copy");
    }
    cluster.transport.slow.clear();
    (cluster, memory)
}

/// Whether another leader took over from the first one.
fn replaced(nodes: &[Node]) -> bool {
    leader(nodes).is_some_and(|leader| nodes[leader].status().scope.view > 0)
}

fn session(number: u8) -> LinkSessionId {
    LinkSessionId::from_bytes([170 + number; 16])
}

impl Cluster {
    /// Stop `actor`, whose shard has no memory, as a broker does that stops.
    fn stop_cleanly(mut self, actor: usize) {
        let Node::Normal(stopped) = self.nodes.remove(actor) else {
            panic!("actor {actor} is recovering");
        };
        drive(&mut self.controller, stopped.stop()).unwrap();
        self.close();
    }
}

/// A new leader without memory cannot read the history that a copy needs. The
/// copy asks again until there is memory. Or it goes, and the old leader comes
/// back: they need the vote of the new one.
#[test]
fn a_broker_that_cannot_read_for_a_peer_votes() {
    for goes in [true, false] {
        let (mut cluster, memory) = lagging_copy(1);
        let held = fill(&memory);
        cluster.cut(0);
        cluster.now += Duration::from_secs(3);
        cluster.transport.sent = Some(Vec::new());
        while !(cluster.transport.sent.as_ref().unwrap()).contains(&(2, Opcode::FetchOps)) {
            assert!(cluster.now < Duration::from_secs(20));
            cluster.steps(1);
        }
        cluster.steps(200);
        assert!(!replaced(&cluster.nodes));
        if goes {
            cluster.cut(2);
            cluster.join(0, 1, session(0));
        } else {
            drop(held);
        }
        assert!(cluster.pass_until(replaced), "{:#?}", cluster.statuses());
        cluster.close();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Then {
    MemoryReturns,
    AnotherLeads,
    Stops,
}

/// A leader repairs a follower that lags from its log.
#[test]
fn a_leader_without_memory_for_a_repair_votes_and_stops() {
    for then in [Then::MemoryReturns, Then::AnotherLeads, Then::Stops] {
        let (mut cluster, memory) = lagging_copy(0);
        let held = fill(&memory);
        cluster.steps(5_000);
        assert_eq!(cluster.leader(), Some(0));
        assert!(!has_caught_up(&cluster.nodes, 2));
        if then == Then::Stops {
            cluster.stop_cleanly(0);
            continue;
        }
        if then == Then::AnotherLeads {
            cluster.cut(0);
            cluster.now += Duration::from_secs(3);
            assert!(cluster.pass_until(replaced), "{:#?}", cluster.statuses());
            cluster.join(0, 1, session(0));
            cluster.join(0, 2, session(0));
            let follows = cluster.pass_until(|nodes| nodes[0].status().scope.view > 0);
            assert!(follows, "{:#?}", cluster.statuses());
        }
        drop(held);
        let repaired = |nodes: &[Node]| has_caught_up(nodes, 0) && has_caught_up(nodes, 2);
        assert!(cluster.pass_until(repaired), "{:#?}", cluster.statuses());
        cluster.close();
    }
}

/// Its storage has nothing to do meanwhile, so it is no reason to leave.
#[test]
fn a_leader_without_memory_for_a_repair_keeps_its_view() {
    let (mut cluster, memory) = lagging_copy(0);
    let held = fill(&memory);
    let end = cluster.now + Duration::from_secs(20);
    while cluster.now < end {
        cluster.pass_until(|_| true);
        let views: Vec<_> = (cluster.statuses().iter())
            .map(|status| status.scope.view)
            .collect();
        assert_eq!(views, [0; 3], "at {:?}", cluster.now);
    }
    assert!(!has_caught_up(&cluster.nodes, 2));
    drop(held);
    let repaired = cluster.pass_until(|nodes| has_caught_up(nodes, 2));
    assert!(repaired, "{:#?}", cluster.statuses());
    cluster.close();
}

/// Old records stay until the leader has memory for the proposal that ends
/// them.
#[test]
fn a_leader_without_memory_for_retention_goes_on() {
    CLOCK.with(|clock| clock.set(1_000));
    let memory = shard_memory();
    MEMORY.set(Some((0, memory.clone())));
    let mut cluster = Cluster::new();
    MEMORY.set(None);
    cluster.submit(0, "create", create);
    for sequence in 0..FILL {
        cluster.append_large(0, sequence);
    }
    let first = oldest_segment(&cluster, 0);
    // Records take all buffers. Bytes are left, which suffice to find what is
    // old.
    let held: Vec<_> = std::iter::from_fn(|| memory.try_lease(1).ok()).collect();
    CLOCK.with(|clock| clock.set(20_000));
    cluster.steps(5_000);
    assert_eq!(cluster.leader(), Some(0));
    assert_eq!(oldest_segment(&cluster, 0), first);

    drop(held);
    assert!(cluster.run_until_oldest(0, |oldest| oldest > first));
    cluster.finish();
}
