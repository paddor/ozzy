//! A copy recovers from a leader whose shard ran out of payload memory.

use super::retired_base::retired_cluster;
use super::*;
use crate::memory::{Charge, Domain, Limits, Owner};

const BYTES: usize = 1 << 32;

/// Take all of `memory` that is left, down to less than a chunk needs.
fn fill(memory: &Owner) -> Vec<Charge> {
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
    let limits = Limits {
        bytes: BYTES,
        buffers: 4096,
        cache_bytes: BYTES,
    };
    let memory = Domain::new(None, BYTES).unwrap().owner(limits).unwrap();
    MEMORY.set(Some(memory.clone()));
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
