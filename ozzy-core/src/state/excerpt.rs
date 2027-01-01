//! The part of an image that preparing one group reads. A group is validated
//! against a private copy that its earlier operations changed. A partition
//! can hold thousands of producers, so only the named ones are copied.

use ahash::AHashMap as HashMap;
use ozzy_journal::operation::{AppendBatchSummary, OperationBody};
use ozzy_proto::{PartitionIncarnation, ProducerId};
use smallvec::SmallVec;

use super::{CanonicalPartition, CanonicalProducer, CanonicalState};

/// What the operations of one group read beyond partition positions.
#[derive(Debug, Default)]
pub(super) struct Reads {
    producers: SmallVec<[(PartitionIncarnation, ProducerId); 8]>,
    /// Retry spans the group can add to one producer, or `usize::MAX` once
    /// an operation reads a producer's whole history.
    spans: usize,
    /// Consumer progress, assignments, and groups.
    control: bool,
    /// Every producer of a partition.
    every_producer: bool,
}

impl Reads {
    /// An append whose outcome adds at most `spans` retry spans.
    pub(super) fn append(&mut self, batch: &AppendBatchSummary, spans: usize) {
        self.producer(batch.partition, batch.producer_id, spans);
    }

    /// Add what preparing or applying `body` reads. `excerpt` leaves out
    /// everything that is not named here.
    pub(super) fn operation(&mut self, body: &OperationBody<'_>) {
        match body {
            OperationBody::Append(value) => {
                for batch in &value.batches {
                    self.producer(batch.partition, batch.producer_id, 1);
                }
            }
            OperationBody::ResolvedAppend(value) => self.producer(
                value.batch.partition,
                value.batch.producer_id,
                value.results.attempts() as usize,
            ),
            OperationBody::Schedule(value) => {
                self.producer(value.batch.partition, value.batch.producer_id, 1);
            }
            OperationBody::OpenProducer(value) => {
                self.producer(value.partition, value.producer_id, usize::MAX);
            }
            OperationBody::ProducerResultFloor(value) => {
                self.producer(value.partition, value.producer_id, usize::MAX);
            }
            OperationBody::RetireProducer(value) => {
                self.producer(value.partition, value.producer_id, usize::MAX);
            }
            OperationBody::Trim(_) => self.every_producer = true,
            OperationBody::Progress(_)
            | OperationBody::Assign(_)
            | OperationBody::GroupPlan(_)
            | OperationBody::GroupDelete(_) => self.control = true,
            OperationBody::CreatePartition(_)
            | OperationBody::PartitionPolicy(_)
            | OperationBody::Barrier(_)
            | OperationBody::DedupWatermark(_)
            | OperationBody::Release(_)
            | OperationBody::Carry(_) => {}
        }
    }

    /// A copy that prepares and applies these operations exactly as
    /// `state` would. It is not an image to keep: it lacks everything the
    /// operations do not read.
    pub(super) fn excerpt(&self, state: &CanonicalState) -> CanonicalState {
        if self.every_producer {
            return state.clone();
        }
        let mut excerpt = CanonicalState {
            revision: state.revision,
            operation_floor: state.operation_floor,
            addresses: state.addresses.clone(),
            group_member_count: state.group_member_count,
            group_target_count: state.group_target_count,
            producer_count: state.producer_count,
            retry_span_count: state.retry_span_count,
            ..CanonicalState::new(state.limits)
        };
        if self.control {
            excerpt.progress.clone_from(&state.progress);
            excerpt.assignments.clone_from(&state.assignments);
            excerpt.groups.clone_from(&state.groups);
        }
        // An append reads the newest span and whether its producer holds its
        // limit. It gives up at most as many old spans as it adds, so with
        // this many the answers stay those of the whole history.
        let limit = state.limits.max_producer_retry_spans.max(1);
        let spans = self.spans.saturating_add(limit);
        for (id, partition) in &state.partitions {
            let named = self.producers.iter().filter(|(owner, _)| owner == id);
            let producers = named
                .filter_map(|(_, producer)| Some((*producer, partition.producer(*producer)?)))
                .map(|(id, producer)| (id, producer.recent(spans)))
                .collect();
            excerpt.partitions.insert(*id, partition.with(producers));
        }
        excerpt
    }

    fn producer(&mut self, partition: PartitionIncarnation, producer: ProducerId, spans: usize) {
        self.producers.push((partition, producer));
        self.spans = self.spans.saturating_add(spans);
    }
}

impl CanonicalPartition {
    /// This partition with other producers.
    fn with(&self, producers: HashMap<ProducerId, CanonicalProducer>) -> Self {
        Self {
            address: self.address.clone(),
            owner_epoch: self.owner_epoch,
            producers,
            next_offset: self.next_offset,
            retained_from: self.retained_from,
            policy_revision: self.policy_revision,
            retention: self.retention,
            dedup_window_millis: self.dedup_window_millis,
            dedup_time: self.dedup_time,
            retired_epoch: self.retired_epoch,
            delay: self.delay,
        }
    }
}

impl CanonicalProducer {
    /// This session with only its newest `spans` retry spans.
    fn recent(&self, spans: usize) -> Self {
        let older = self.results.len().saturating_sub(spans);
        Self {
            producer_epoch: self.producer_epoch,
            next_producer_sequence: self.next_producer_sequence,
            producer_result_floor: self.producer_result_floor,
            transition: self.transition,
            results: self.results.range(older..).copied().collect(),
            last_stored_end: self.last_stored_end,
        }
    }
}
