//! A copy recovers while its leader's shard, or its own, is out of payload
//! memory.

use super::retired_base::retired_cluster;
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

pub(in super::super) fn shard_memory() -> Owner {
    let limits = Limits {
        bytes: BYTES,
        buffers: 4096,
        cache_bytes: BYTES,
    };
    Domain::new(None, BYTES).unwrap().owner(limits).unwrap()
}

/// Take all of `memory` that is left, down to less than a chunk needs.
pub(in super::super) fn fill(memory: &Owner) -> Vec<Charge> {
    memory.trim_cache();
    let mut held = Vec::new();
    let mut size = BYTES;
    while size >= 256 {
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
        MEMORY.set(None);

        cluster.quarantine(2);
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
