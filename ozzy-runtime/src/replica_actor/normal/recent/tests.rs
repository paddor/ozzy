//! Cache accounting only. Actor tests populate it through real quorum application.

use super::*;
use ozzy_proto::GroupId;
use ozzy_replication::{Digest, OpNumber};

fn prefix(op: u8) -> Prefix {
    Prefix {
        op: OpNumber(u64::from(op)),
        digest: Digest::from_bytes([op; 32]),
    }
}

fn entry(first: u8, count: u8, bytes: usize) -> Entry {
    Entry {
        scope: Scope {
            group_id: GroupId::from_bytes([1; 16]),
            configuration_epoch: 1,
            configuration_digest: Digest::from_bytes([2; 32]),
            view: 0,
        },
        generation: JournalGeneration(1),
        predecessor: prefix(first - 1),
        end: prefix(first + count - 1),
        operations: usize::from(count),
        retained_bytes: bytes,
        control: false,
        packets: [None, None, None],
        kept: None,
    }
}

#[test]
fn control_retirement_releases_cached_arenas_without_another_data_append() {
    let owner = crate::memory::Domain::new(None, 32)
        .unwrap()
        .owner(crate::memory::Limits {
            bytes: 32,
            buffers: 1,
            cache_bytes: 32,
        })
        .unwrap();
    let mut cache = Recent::new(PipelineLimits {
        max_operations: 64,
        max_body_bytes: 4096,
    });
    for first in 1..=32 {
        let backing = bytes::Bytes::from_owner(owner.try_lease(32).unwrap());
        let mut packet = entry(first, 1, 32);
        packet.control = true;
        packet.packets[1] = Some(Message::multipart([backing]));
        cache.retain(packet, None);
        assert_eq!(cache.operations, 0);
        assert!(cache.entries.is_empty());
    }
    assert!(owner.allocated_bytes() <= 32);
}

#[test]
fn operation_bound_evicts_without_growing_or_waiting_for_peers() {
    let mut cache = Recent::new(PipelineLimits {
        max_operations: 4,
        max_body_bytes: 1024,
    });
    let mut capacity = None;
    for first in (1..=15).step_by(2) {
        cache.retain(entry(first, 2, 100), None);
        assert!(cache.operations <= 4);
        assert!(cache.entries.len() <= 2);
        assert_eq!(
            *capacity.get_or_insert(cache.entries.capacity()),
            cache.entries.capacity()
        );
    }
    let last = cache.entries.back().unwrap();
    assert_eq!(
        cache
            .after(last.scope, last.generation, prefix(12))
            .unwrap(),
        Some(0)
    );
    assert_eq!(
        cache
            .after(last.scope, last.generation, prefix(11))
            .unwrap(),
        None
    );
    // Interior operation has no retained packet boundary: exact disk lookup required.
    assert_eq!(
        cache
            .after(last.scope, last.generation, prefix(13))
            .unwrap(),
        None
    );
    let wrong = Prefix {
        digest: Digest::ZERO,
        ..prefix(14)
    };
    assert!(matches!(
        cache.after(last.scope, last.generation, wrong),
        Err(ActorError::History(ref failure)) if failure.reason() == crate::replica_actor::HistoryReason::Lookup
            && failure.site().file().ends_with("normal/recent.rs")
    ));
    cache.clear();
    assert_eq!((cache.operations, cache.retained_bytes), (0, 0));
    assert_eq!(
        *capacity.get_or_insert(cache.entries.capacity()),
        cache.entries.capacity()
    );
}

#[test]
fn body_bound_evicts_even_when_operation_slots_remain() {
    let mut cache = Recent::new(PipelineLimits {
        max_operations: 4,
        max_body_bytes: 100,
    });
    cache.retain(entry(1, 1, 40), None);
    cache.retain(entry(2, 1, 50), None);
    cache.retain(entry(3, 1, 60), None);
    assert_eq!(
        (cache.entries.len(), cache.operations, cache.retained_bytes),
        (1, 1, 60)
    );
    assert_eq!(cache.entries.front().unwrap().predecessor, prefix(2));
}

#[test]
fn view_generation_and_discontinuity_never_join_cached_lineages() {
    let mut cache = Recent::new(PipelineLimits {
        max_operations: 4,
        max_body_bytes: 1024,
    });
    cache.retain(entry(1, 1, 100), None);
    let old = &cache.entries[0];
    let (scope, generation) = (old.scope, old.generation);
    assert_eq!(
        cache
            .after(Scope { view: 1, ..scope }, generation, prefix(0))
            .unwrap(),
        None
    );
    assert_eq!(
        cache.after(scope, JournalGeneration(2), prefix(0)).unwrap(),
        None
    );
    let mut next = entry(2, 1, 100);
    next.scope.view = 1;
    cache.retain(next, None);
    assert_eq!(cache.entries.len(), 1);
    let mut next = entry(3, 1, 100);
    next.scope.view = 1;
    next.generation = JournalGeneration(2);
    cache.retain(next, None);
    assert_eq!(cache.entries.len(), 1);
    let mut next = entry(5, 1, 100); // Same scope/generation, missing op 4.
    next.scope.view = 1;
    next.generation = JournalGeneration(2);
    cache.retain(next, None);
    assert_eq!(cache.entries.len(), 1);
    assert_eq!(cache.entries[0].predecessor, prefix(4));
}

#[test]
fn oversized_backing_bypasses_cache_and_releases_old_packets() {
    let mut cache = Recent::new(PipelineLimits {
        max_operations: 4,
        max_body_bytes: 100,
    });
    cache.retain(entry(1, 1, 80), None);
    cache.retain(entry(2, 1, 101), None);
    assert!(cache.entries.is_empty());
    assert_eq!((cache.operations, cache.retained_bytes), (0, 0));
    cache.retain(entry(3, 1, 40), None);
    let last = cache.entries.back().unwrap();
    assert_eq!(
        cache.after(last.scope, last.generation, prefix(2)).unwrap(),
        Some(0)
    );
}

/// Two partitions of one shard. Together they keep an eighth of its buffers,
/// so a batch that comes later finds room, however many each could keep.
#[test]
fn caches_of_a_shard_leave_most_of_its_memory_to_new_batches() {
    let owner = crate::memory::Domain::new(None, 4096)
        .unwrap()
        .owner(crate::memory::Limits {
            bytes: 4096,
            buffers: 32,
            cache_bytes: 4096,
        })
        .unwrap();
    let memory = owner.allocator();
    let limits = PipelineLimits {
        max_operations: 64,
        max_body_bytes: 4096,
    };
    let (mut first, mut second) = (Recent::new(limits), Recent::new(limits));
    let batch = |op| {
        let mut batch = entry(op, 1, 32);
        let backing = bytes::Bytes::from_owner(owner.try_lease(32).unwrap());
        batch.packets[1] = Some(Message::multipart([backing]));
        batch
    };
    for op in 1..=40 {
        first.retain(batch(op), Some(&memory));
    }
    assert_eq!(first.entries.len(), 4);
    assert_eq!(first.entries.back().unwrap().end, prefix(40));
    // The first one has the whole share until it is at rest.
    second.retain(batch(1), Some(&memory));
    assert_eq!((second.entries.len(), second.operations), (0, 0));
    first.clear();
    for op in 1..=40 {
        second.retain(batch(op), Some(&memory));
    }
    assert_eq!(second.entries.len(), 4);
    // The bytes are bounded alike: 512 of 4096.
    let mut large = entry(41, 1, 500);
    large.packets[1] = None;
    second.retain(large, Some(&memory));
    assert_eq!((second.entries.len(), second.retained_bytes), (1, 500));
}
