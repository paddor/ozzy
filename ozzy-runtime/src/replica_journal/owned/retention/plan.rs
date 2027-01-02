//! Retention planning from sealed-segment summaries, and the retry-floor and
//! trim proposal that advances the record and operation floors.

use super::super::room::excess_segments;
use super::super::{JournalError, OwnedJournal};
use super::Shortage;
use crate::replica_journal::{ProposalBuffer, RetentionBasis, RetentionNeeds, RetentionTurn};
use ozzy_core::retention::{Plan, Segment};
use ozzy_core::state::CanonicalProducer;
use ozzy_journal::operation::{OperationBody, ProducerResultFloor, Trim, encode_operation_body};
use ozzy_proto::{Offset, OperationId, PartitionIncarnation};
use ozzy_replication::driver::ValidationTicket;
use std::time::Duration;

/// The retained partition and the bounds its plan starts from.
struct Retained {
    partition: PartitionIncarnation,
    policy: ozzy_journal::operation::RetentionPolicy,
    floor: Offset,
    end: Offset,
    /// First operation of the oldest segment holding a record the last
    /// committed release and carry left.
    held: Option<u64>,
    /// The floor, when the partition has no policy and its owner trimmed
    /// it: segments wholly below it retire.
    trimmed: Option<Offset>,
}

/// What planning found.
#[derive(Debug)]
pub(in crate::replica_journal) enum Planned {
    /// Nothing limits the partition, and its owner trimmed nothing.
    Unlimited,
    /// What may retire, and the floors that must advance first.
    Plan(PartitionIncarnation, Plan),
    /// A job reads a segment first, whose records no summary tells yet.
    Reading,
}

impl OwnedJournal {
    /// Plan with at most the `maximum_segments` oldest segments; the capacities
    /// include unexamined and active space. Reads no file: a job captured here
    /// reads a segment without a summary, and a later turn plans with it.
    pub(in crate::replica_journal) fn plan_retention(
        &mut self,
        ticket: ValidationTicket,
        now_millis: Option<u64>,
        maximum_segments: usize,
    ) -> Result<Planned, JournalError> {
        self.healthy()?;
        self.validate_image(ticket)?;
        self.observe_held()?;
        let Some(retained) = self.retained_partition()? else {
            return Ok(Planned::Unlimited);
        };
        let journal = self.journal.ready()?;
        if let Some(segment) = self.retention.unsummarized(journal, maximum_segments) {
            let scratch = self.charge_retention()?;
            self.retention
                .summarize(journal, segment, retained.partition, scratch)?;
            return Ok(Planned::Reading);
        }
        let segments = self.retention_segments(ticket, &retained)?;
        let plan = Plan::select(
            &segments,
            retained.policy,
            now_millis,
            ozzy_core::retention::Kept {
                committed_operation: ticket.applied().op.0,
                held_operation: retained.held,
                trimmed: retained.trimmed,
            },
            maximum_segments,
        )?;
        Ok(Planned::Plan(retained.partition, plan))
    }

    /// The journal's only partition, when its policy limits retention or
    /// its owner trimmed it.
    fn retained_partition(&self) -> Result<Option<Retained>, JournalError> {
        let committed = self.images()?.committed();
        let mut partitions = committed.partitions();
        let Some((partition, state)) = partitions.next() else {
            return Ok(None);
        };
        if partitions.next().is_some() {
            return Err(JournalError::Configuration);
        }
        let policy = state.retention;
        let trimmed = owner_trimmed(state);
        if trimmed.is_none() && policy.max_age_millis.is_none() && policy.max_bytes.is_none() {
            return Ok(None);
        }
        Ok(Some(Retained {
            partition,
            policy,
            floor: state.retained_from,
            end: state.next_offset,
            trimmed,
            held: self.delayed.first_operation(committed)?,
        }))
    }

    /// What the committed policy and floor, and the segments this store has,
    /// ask of the retention turns.
    pub(in crate::replica_journal) fn retention_needs(&self) -> Option<RetentionNeeds> {
        let (_, state) = self.standing.images()?.committed().partitions().next()?;
        Some(RetentionNeeds {
            limited: limited(state.retention),
            trimmed: owner_trimmed(state),
            excess: excess_segments(self),
            basis: RetentionBasis {
                manifest: self.journal.readable().ok()?.manifest().generation,
                policy: state.retention,
            },
        })
    }

    /// Every selected segment, as its summary tells it, or else only by what
    /// the selection does.
    fn retention_segments(
        &mut self,
        ticket: ValidationTicket,
        retained: &Retained,
    ) -> Result<Vec<Segment>, JournalError> {
        let journal = self.journal.ready()?;
        let references = journal.manifest().segments.clone();
        self.retention
            .retain_segments(|id| references.iter().any(|entry| entry.segment_id == id));
        let active_time = self
            .standing
            .reader()
            .and_then(|reader| reader.newest_active_append_millis(retained.partition));
        let mut segments = Vec::with_capacity(references.len());
        let mut record_end = retained.floor;
        for (index, reference) in references.iter().enumerate() {
            let last_operation = references
                .get(index + 1)
                .map_or(ticket.accepted().op.0, |next| {
                    next.first_chain.next_op_number() - 1
                });
            let mut segment = self
                .retention
                .sealed
                .get(&reference.segment_id)
                .copied()
                .unwrap_or(Segment {
                    id: reference.segment_id,
                    capacity: reference.capacity,
                    sealed: reference.sealed.is_some(),
                    last_operation,
                    record_end,
                    newest_append_millis: active_time.filter(|_| reference.sealed.is_none()),
                });
            record_end = record_end.max(segment.record_end);
            segment.record_end = if segment.sealed {
                record_end
            } else {
                retained.end
            };
            segments.push(segment);
        }
        Ok(segments)
    }

    /// Expire bounded producer retry ranges before advancing the record and
    /// operation floors.
    /// The caller submits this through the ordinary mode's proposal/commit path.
    pub fn retention_proposal(
        &self,
        partition: PartitionIncarnation,
        floor: Offset,
        operation_floor: u64,
        seed: OperationId,
    ) -> Result<Option<ProposalBuffer>, JournalError> {
        let committed = self.images()?.committed();
        let state = committed
            .partition(partition)
            .ok_or(JournalError::Configuration)?;
        let floor = floor.max(state.retained_from);
        let operation_floor = operation_floor.max(committed.operation_floor());
        let mut buffer = self
            .lease_proposal_buffer()
            .map_err(|_| JournalError::AppendCapacity)?;
        let mut producers: Vec<_> = state
            .producers()
            .filter_map(|(id, producer)| {
                raised_retry_floor(producer, floor, operation_floor)
                    .map(|new_floor| (id, producer, new_floor))
            })
            .take(self.arenas.pool().limits().max_operations.saturating_add(1))
            .collect();
        producers.sort_unstable_by_key(|(id, _, _)| *id);
        let mut complete = true;
        for (producer_id, producer, new_floor) in producers {
            if buffer.len() == self.arenas.pool().limits().max_operations {
                complete = false;
                break;
            }
            let id = operation_id(seed, buffer.len());
            push(
                &mut buffer,
                &OperationBody::ProducerResultFloor(ProducerResultFloor {
                    partition,
                    producer_id,
                    producer_epoch: producer.producer_epoch,
                    expected_floor: producer.producer_result_floor,
                    new_floor,
                    operation_id: id,
                }),
                self.limits.operations,
            )?;
        }
        if complete
            && (floor > state.retained_from || operation_floor > committed.operation_floor())
            && buffer.len() < self.arenas.pool().limits().max_operations
        {
            let id = operation_id(seed, buffer.len());
            push(
                &mut buffer,
                &OperationBody::Trim(Trim {
                    partition,
                    expected_floor: state.retained_from,
                    new_floor: floor,
                    expected_operation_floor: committed.operation_floor(),
                    new_operation_floor: operation_floor,
                    operation_id: id,
                }),
                self.limits.operations,
            )?;
        }
        Ok((!buffer.is_empty()).then_some(buffer))
    }
}

/// Whether `policy` ever expires a record.
/// The turn that found nothing to do in `plan`, and how long no other can.
/// Held records and deduplication windows need their turns, as do files
/// that are left to clean and a device without room.
pub(super) fn rest(owner: &OwnedJournal, plan: &Plan) -> Result<RetentionTurn, JournalError> {
    let owed = owner.delayed.held().is_some()
        || owner.dedup.limits.is_some()
        || owner.retention.shortage != Shortage::None
        || owner.cleanup_pending()?;
    let time = plan.expires_in.map_or(Duration::MAX, Duration::from_millis);
    let basis = owner.retention_needs().map(|needs| needs.basis);
    Ok(RetentionTurn {
        rest: basis
            .filter(|_| !owed && !time.is_zero())
            .map(|basis| (basis, time)),
        ..RetentionTurn::idle(true)
    })
}

const fn limited(policy: ozzy_journal::operation::RetentionPolicy) -> bool {
    policy.max_age_millis.is_some() || policy.max_bytes.is_some()
}

/// The floor of a partition its one writer trimmed: it takes owner batches
/// (no delay, no deduplication), holds no producer session, has no
/// retention policy, and its floor moved. Only such a partition retires
/// segments by its floor alone.
fn owner_trimmed(state: &ozzy_core::state::CanonicalPartition) -> Option<Offset> {
    (!limited(state.retention)
        && state.delay.is_none()
        && state.dedup_window_millis.is_none()
        && state.producers().next().is_none()
        && state.retained_from > Offset::ZERO)
        .then_some(state.retained_from)
}

pub(super) fn push(
    buffer: &mut ProposalBuffer,
    body: &OperationBody<'_>,
    limits: ozzy_journal::operation::OperationLimits,
) -> Result<(), JournalError> {
    buffer.push(body.kind(), &encode_operation_body(body, limits)?)
}

fn operation_id(seed: OperationId, ordinal: usize) -> OperationId {
    let mut bytes = *seed.as_bytes();
    for (target, value) in bytes[8..].iter_mut().zip((ordinal as u64).to_be_bytes()) {
        *target ^= value;
    }
    OperationId::from_bytes(bytes)
}

/// The producer's retry-result floor after retention to `floor`, when that
/// raises it.
pub(super) fn raised_retry_floor(
    producer: &CanonicalProducer,
    floor: Offset,
    operation_floor: u64,
) -> Option<ozzy_proto::ProducerSequence> {
    let raised = producer.result_floor_for_retention(floor, operation_floor);
    (raised > producer.producer_result_floor).then_some(raised)
}
