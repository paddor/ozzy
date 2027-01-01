//! Placement and lifecycle shared by topic adapters, without socket ownership.

use super::{
    Partition, PendingRecord, RecordInput, TopicSelection, TopicWriterError, WriterError,
    keyed_index,
};
use crate::replicated::writer::{Writer, buffer_pool::BufferPool, pending::PendingBudget};
use ozzy_proto::{MessageId, ProducerId};
use std::sync::Arc;

/// Keyless placement. Records stay on one partition until one batch target
/// of keyless bytes went there, then move to another partition chosen at
/// random. Load thus forms full APPENDs; rotating at every formed APPEND sends
/// one small APPEND per partition visit when many partitions have nothing in
/// flight. Each producer starts where its identity hashes, so producers that
/// start together do not load one consumer at a time. The random move keeps
/// producers that rotate at the same rate from holding fixed offsets, which
/// would put the same producers on one leader together for the whole run.
#[derive(Clone, Copy)]
struct Sticky {
    index: usize,
    bytes: usize,
    /// Pseudo-random state (`SplitMix64` steps) for the next move.
    state: u64,
}

impl Sticky {
    fn start(producer: ProducerId, seed: u64, partitions: usize) -> Self {
        let index = match partitions {
            0 => 0,
            count => keyed_index(producer.as_bytes(), seed, count),
        };
        let state = xxhash_rust::xxh3::xxh3_64_with_seed(producer.as_bytes(), !seed);
        Self {
            index,
            bytes: 0,
            state,
        }
    }

    /// The same partition with its own move sequence, so clones that send at
    /// the same rate do not move in step.
    fn fork(self) -> Self {
        let fresh = uuid::Uuid::now_v7().as_u128();
        Self {
            state: self.state ^ fresh as u64 ^ (fresh >> 64) as u64,
            ..self
        }
    }

    fn select(&mut self, partitions: usize, target_bytes: usize) -> usize {
        if self.bytes >= target_bytes {
            if partitions > 1 {
                let step = 1 + self.next() % (partitions as u64 - 1);
                self.index = (self.index + step as usize) % partitions;
            }
            self.bytes = 0;
        }
        self.index
    }

    fn routed(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

pub(super) struct Partitions {
    pub(super) entries: Vec<Partition>,
    seed: u64,
    sticky: Sticky,
    /// Admitted, unconfirmed bytes across these partitions, when bounded.
    pending: Option<Arc<PendingBudget>>,
    /// Reused buffers for this handle's copied payloads.
    buffers: BufferPool,
}

impl Partitions {
    pub(super) fn new(
        entries: Vec<Partition>,
        seed: u64,
        producer: ProducerId,
        pending_bytes: Option<usize>,
    ) -> Self {
        let mut partitions = Self {
            sticky: Sticky::start(producer, seed, entries.len()),
            entries,
            seed,
            pending: None,
            buffers: BufferPool::new(pending_bytes),
        };
        partitions.bound(pending_bytes);
        partitions
    }

    /// Give this handle its own pending budget across all its partitions.
    fn bound(&mut self, capacity: Option<usize>) {
        self.pending = capacity.map(|capacity| Arc::new(PendingBudget::new(capacity)));
        self.charge(0);
    }

    /// Charge the partitions from `first` on to this handle's pending budget.
    fn charge(&mut self, first: usize) {
        if let Some(budget) = &self.pending {
            for partition in &mut self.entries[first..] {
                partition.writer.charge(budget.clone());
            }
        }
    }

    /// Write to the partitions `added` to the topic too.
    pub(super) fn extend(&mut self, added: Vec<Partition>) {
        let first = self.entries.len();
        self.entries.extend(added);
        self.charge(first);
    }

    pub(super) fn try_clone(&self) -> Result<Self, TopicWriterError> {
        let entries = self
            .entries
            .iter()
            .map(Partition::try_clone)
            .collect::<Result<Vec<_>, TopicWriterError>>()?;
        // Each handle bounds its own records, like a separate producer.
        let capacity = self.pending.as_ref().map(|budget| budget.capacity());
        let mut partitions = Self {
            entries,
            seed: self.seed,
            sticky: self.sticky.fork(),
            pending: None,
            buffers: BufferPool::new(capacity),
        };
        partitions.bound(capacity);
        Ok(partitions)
    }

    /// Copy `bytes` into this handle's reused payload buffers.
    pub(super) fn copy_record(&mut self, message_id: MessageId, bytes: &[u8]) -> RecordInput {
        RecordInput::copy_pooled(message_id, bytes, &mut self.buffers)
    }

    /// Copy `parts` into this handle's reused payload buffers.
    pub(super) fn copy_parts(&mut self, message_id: MessageId, parts: &[&[u8]]) -> RecordInput {
        RecordInput::copy_parts_pooled(message_id, parts, &mut self.buffers)
    }

    fn select(&mut self, selection: TopicSelection<'_>) -> Result<usize, TopicWriterError> {
        Ok(match selection {
            TopicSelection::Key(key) => keyed_index(key, self.seed, self.entries.len()),
            TopicSelection::Keyless => {
                let target = self.entries[self.sticky.index].writer.batch_target_bytes();
                self.sticky.select(self.entries.len(), target)
            }
            TopicSelection::Partition(partition) => usize::try_from(partition)
                .ok()
                .filter(|&index| index < self.entries.len())
                .ok_or(TopicWriterError::UnknownPartition { partition })?,
        })
    }

    pub(super) async fn send(
        &mut self,
        record: &mut RecordInput,
        selection: TopicSelection<'_>,
    ) -> Result<(u32, PendingRecord), TopicWriterError> {
        let index = self.select(selection)?;
        let keyless = matches!(selection, TopicSelection::Keyless)
            .then(|| record.parts().map(<[u8]>::len).sum::<usize>());
        // Canceling or failing before admission drops the charge and returns it.
        // A full budget is the slow path: box its wait so every send future
        // stays small.
        let charge = match self.pending.as_deref() {
            Some(budget) => {
                let bytes = Writer::pending_bytes(record);
                Some(match budget.try_charge(bytes) {
                    Some(charge) => charge,
                    None => Box::pin(budget.acquire(bytes)).await,
                })
            }
            None => None,
        };
        let partition = &mut self.entries[index];
        let pending = partition
            .writer
            .send_input(record)
            .await
            .map_err(|source| TopicWriterError::Send {
                partition: partition.target,
                source,
            })?;
        if let Some(charge) = charge {
            charge.admitted();
        }
        let number = partition.number;
        if let Some(bytes) = keyless {
            self.sticky.routed(bytes);
        }
        Ok((number, pending))
    }

    pub(super) fn flush(
        &self,
    ) -> impl std::future::Future<Output = Result<(), WriterError>> + Send + 'static + use<> {
        let waits = self
            .entries
            .iter()
            .map(|partition| partition.writer.flush())
            .collect::<Vec<_>>();
        async move {
            for result in futures::future::join_all(waits).await {
                result?;
            }
            Ok(())
        }
    }

    pub(super) async fn close(self) -> Result<(), WriterError> {
        futures::future::join_all(
            self.entries
                .into_iter()
                .map(|partition| partition.writer.close()),
        )
        .await
        .into_iter()
        .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::{ProducerId, Sticky};

    #[test]
    fn keyless_records_move_after_one_batch_target_per_handle() {
        let mut first = Sticky::start(ProducerId::from_bytes([3; 16]), 7, 3);
        let start = first.index;
        assert_eq!(first.select(3, 10), start);
        first.routed(6);
        let mut second = first;
        assert_eq!(first.select(3, 10), start);
        first.routed(6);
        let moved = first.select(3, 10);
        assert_ne!(moved, start);
        // A copy counts its own records.
        assert_eq!(second.select(3, 10), start);
        second.routed(4);
        assert_ne!(second.select(3, 10), start);
        // A record above the target moves the next one on.
        first.routed(25);
        assert_ne!(first.select(3, 10), moved);
        // One partition never moves.
        let mut single = Sticky::start(ProducerId::from_bytes([3; 16]), 7, 1);
        single.routed(25);
        assert_eq!(single.select(1, 10), 0);
    }

    #[test]
    fn keyless_moves_cover_partitions_and_differ_by_producer_and_fork() {
        let visits = |mut sticky: Sticky| {
            (0..480)
                .map(|_| {
                    sticky.routed(10);
                    sticky.select(48, 10)
                })
                .collect::<Vec<_>>()
        };
        let first = Sticky::start(ProducerId::from_bytes([1; 16]), 7, 48);
        let path = visits(first);
        let mut counts = [0_usize; 48];
        for &index in &path {
            counts[index] += 1;
        }
        assert!(counts.iter().all(|&count| count > 0), "{counts:?}");
        assert!(path.windows(2).all(|pair| pair[0] != pair[1]));
        assert_eq!(path, visits(first));
        // Offsets between producers, or between a handle and its clone, change.
        let offsets = |other: &[usize]| {
            path.iter()
                .zip(other)
                .map(|(a, b)| (a + 48 - b) % 48)
                .collect::<std::collections::BTreeSet<_>>()
                .len()
        };
        let other = visits(Sticky::start(ProducerId::from_bytes([2; 16]), 7, 48));
        assert!(offsets(&other) > 24);
        let fork = visits(first.fork());
        assert!(offsets(&fork) > 24);
    }

    #[test]
    fn producers_start_keyless_rotation_where_their_identity_hashes() {
        // Producers opened together must not sweep the partitions in step.
        let starts: Vec<usize> = (1..=48_u128)
            .map(|n| {
                Sticky::start(ProducerId::from_bytes((n << 64 | n).to_be_bytes()), 7, 48).index
            })
            .collect();
        assert!(starts.iter().all(|&index| index < 48));
        let distinct = starts
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len();
        assert!(distinct >= 24, "{distinct} distinct starts");
        let producer = ProducerId::from_bytes([5; 16]);
        assert_eq!(
            Sticky::start(producer, 7, 48).index,
            Sticky::start(producer, 7, 48).index
        );
        assert_eq!(Sticky::start(producer, 7, 0).index, 0);
    }
}
