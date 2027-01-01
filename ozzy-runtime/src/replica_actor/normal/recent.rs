//! Bounded applied-packet history. Eviction never waits for a peer or pins arenas.
//!
//! Each batch pins its buffer in the shard's memory, and new batches need
//! buffers of the same memory. So the caches of all partitions on a shard
//! share a small part of it. A copy that lacks more reads it from disk.

use super::{ActorError, JournalGeneration, Message, Prefix, ReplicaActor, Scope, VecDeque};
use crate::memory::{Allocator, Kept};
use crate::profiling::{Event, event};
use crate::replica_actor::HistoryReason;
use crate::replica_actor::require_normal;
use ozzy_replication::PipelineLimits;

#[cfg(test)]
mod tests;

/// One batch that was sent, with its packets, in case a backup asks again.
#[derive(Debug)]
pub(super) struct Entry {
    pub scope: Scope,
    pub generation: JournalGeneration,
    pub predecessor: Prefix,
    pub end: Prefix,
    pub operations: usize,
    pub retained_bytes: usize,
    pub control: bool,
    /// By voter slot, `None` for this copy's own.
    pub packets: [Option<Message>; 3],
    /// Its part of what the shard may keep.
    pub kept: Option<Kept>,
}

#[derive(Debug)]
pub(super) struct Recent {
    entries: VecDeque<Entry>,
    limits: PipelineLimits,
    operations: usize,
    retained_bytes: usize,
}

impl Recent {
    pub(super) fn shrink(&mut self) {
        self.entries.shrink_to_fit();
    }

    pub(super) fn new(limits: PipelineLimits) -> Self {
        Self {
            entries: VecDeque::new(),
            limits,
            operations: 0,
            retained_bytes: 0,
        }
    }

    pub(super) fn clear(&mut self) {
        self.entries.clear();
        self.operations = 0;
        self.retained_bytes = 0;
    }

    /// Forget the oldest batch. Whether there was one.
    fn evict(&mut self) -> bool {
        let Some(oldest) = self.entries.pop_front() else {
            return false;
        };
        event(Event::ReplayCacheCapacityEviction);
        self.operations -= oldest.operations;
        self.retained_bytes -= oldest.retained_bytes;
        true
    }

    /// Only the actor's same-image, applied live retirement may populate this
    /// cache. `memory` lent the buffer of `entry`, if it is charged.
    pub(super) fn retain(&mut self, mut entry: Entry, memory: Option<&Allocator>) {
        assert!(entry.operations > 0 && entry.operations <= self.limits.max_operations);
        // Transport slabs can exceed the visible payload. Cache admission must
        // charge the backing once, and let oversized packets fall back to disk.
        if entry.retained_bytes > self.limits.max_body_bytes {
            event(Event::ReplayCacheOversizedBypass);
            self.clear();
            return;
        }
        // Control arenas are independently bounded and shared by all shard
        // partitions. Control-bearing packets must not stay in this optional
        // cache, even when only one arena is configured. Clear the older prefix
        // as well: cached repair ranges must remain contiguous.
        if entry.control {
            event(Event::ReplayCacheControlBypass);
            self.clear();
            return;
        }
        if self.entries.back().is_some_and(|last| {
            last.scope != entry.scope
                || last.generation != entry.generation
                || last.end != entry.predecessor
        }) {
            event(Event::ReplayCacheReset);
            self.clear();
        }
        while (entry.operations > self.limits.max_operations - self.operations
            || entry.retained_bytes > self.limits.max_body_bytes - self.retained_bytes)
            && self.evict()
        {}
        if let Some(memory) = memory {
            entry.kept = memory.keep(entry.retained_bytes);
            while entry.kept.is_none() {
                if !self.evict() {
                    // The other partitions have the whole share.
                    return;
                }
                entry.kept = memory.keep(entry.retained_bytes);
            }
        }
        self.operations += entry.operations;
        self.retained_bytes += entry.retained_bytes;
        self.entries.push_back(entry);
    }

    fn after(
        &self,
        scope: Scope,
        generation: JournalGeneration,
        cursor: Prefix,
    ) -> Result<Option<usize>, ActorError> {
        if self
            .entries
            .back()
            .is_none_or(|last| last.scope != scope || last.generation != generation)
        {
            event(Event::ReplayCacheEmpty);
            return Ok(None);
        }
        // An old ACK is only a hint. Verify its exact boundary before releasing
        // that backup's window. Interior multi-op boundaries fall back to disk.
        for (index, entry) in self.entries.iter().enumerate() {
            if entry.predecessor.op == cursor.op {
                return if entry.predecessor == cursor {
                    Ok(Some(index))
                } else {
                    Err(ActorError::history(HistoryReason::Lookup))
                };
            }
            if entry.end.op == cursor.op && entry.end != cursor {
                return Err(ActorError::history(HistoryReason::Lookup));
            }
        }
        event(match (self.entries.front(), self.entries.back()) {
            (Some(oldest), _) if cursor.op < oldest.predecessor.op => Event::ReplayCacheEvicted,
            (_, Some(newest)) if cursor.op < newest.end.op => Event::ReplayCacheInterior,
            _ => Event::ReplayCacheAhead,
        });
        Ok(None)
    }
}

impl ReplicaActor {
    pub(super) fn replay_recent(
        &mut self,
        voter: usize,
        cursor: Prefix,
    ) -> Result<bool, ActorError> {
        let snapshot = require_normal(&self.driver)?.snapshot();
        let Some(first) =
            self.work
                .recent
                .after(snapshot.scope, snapshot.journal.generation, cursor)?
        else {
            return Ok(false);
        };
        // The cache bounds count/body work. New sends and repairs share
        // the same sender; refreshed piggyback commits release each bounded chunk.
        for index in first..self.work.recent.entries.len() {
            let entry = &mut self.work.recent.entries[index];
            let packet = entry.packets[voter]
                .take()
                .ok_or_else(super::flow::no_channel)?;
            let (predecessor, end) = (entry.predecessor, entry.end);
            let (sent, packet) = self.send_cached_packet(voter, packet, predecessor, end)?;
            self.work.recent.entries[index].packets[voter] = Some(packet);
            match sent {
                super::flow::PacketSend::Sent => {}
                super::flow::PacketSend::Wait => break,
                super::flow::PacketSend::Miss => {
                    event(Event::ReplayPacketMiss);
                    return Ok(false);
                }
            }
        }
        event(Event::ReplayCacheHit);
        Ok(true)
    }
}
