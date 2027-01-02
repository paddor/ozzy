//! Due scheduled records leave their partition in a broker-built `Release`.
//! The owner picks the due prefix from its held index; a detached job reads
//! the `Schedule` or `Carry` operations holding it, beside writes, and builds
//! the proposal. Sources past the kept bodies are read where they were
//! written, or through an index snapshot when that place is not kept. When
//! no held record is loaded but sealed ones are, the job loads the next ones
//! instead. The same delay step carries held records forward when retention
//! would free their segment.

use super::held::{Due, ReleaseBounds};
use super::{JournalError, OwnedJournal};
use crate::replica_journal::{ClockReading, ProposalBuffer};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use ozzy_core::state::PendingSchedule;
use ozzy_journal::operation::{
    AppendBatch, AppendRecord, OperationBody, OperationKind, OperationLimits, RELEASE_FRAME_BYTES,
    Release, ReleaseKey, decode_operation_body, encode_operation_body, encoded_record_bytes,
};
use ozzy_journal_segment::{
    GroupJournal, JournalIndexError, JournalIndexSnapshot, OpenOperationRead, OperationRead,
};
use ozzy_proto::{Offset, ProducerEpoch, ProducerId, ProducerSequence};
use ozzy_replication::driver::ValidationTicket;
use std::rc::Rc;

mod carry;
mod memory;

pub use memory::MemoryWait;

/// Distinct `Schedule` or `Carry` operations one release may take records
/// from.
const MAX_SOURCES: usize = 1024;

/// Bytes of these operations that one release may read from storage.
const MAX_SOURCE_BYTES: u64 = 16 << 20;

/// Reads of one release or carry that run at the same time.
const MAX_READS: usize = 8;

/// Wait between release checks while the clocks disagree.
const PAUSED_WAIT_MILLIS: u64 = ozzy_replication::clock::SAMPLE_INTERVAL.as_millis() as u64;

/// One bounded delay step: a release or a carry.
#[derive(Debug, Default)]
pub struct ReleaseTurn {
    /// `Release` of due records or `Carry` of held ones, awaiting ordinary
    /// confirmation.
    pub proposal: Option<ProposalBuffer>,
    /// The step loaded held records or stopped carrying instead; the next
    /// one may start now.
    pub loaded: bool,
}

/// A delay step's result once the owner picked its records.
#[derive(Debug)]
pub(in crate::replica_journal) enum ReleaseStep {
    /// Nothing to release or carry now.
    Idle,
    /// Read the held records, or load more, beside writes.
    Read(ReleaseRead),
}

/// A delay step's detached work.
#[derive(Debug)]
pub(in crate::replica_journal) struct ReleaseRead {
    key: Rc<()>,
    memory: MemoryWait,
    work: Work,
}

#[derive(Debug)]
enum Work {
    Records(Box<Records>),
    Load(Box<super::held::Refill>),
    Carry(Box<carry::Carrying>),
}

/// Due held records and where their `Schedule` or `Carry` operations are.
#[derive(Debug)]
struct Records {
    due: Due,
    sources: Sources,
    /// Where `cold` sources are read, if there are any.
    stored: Option<JournalIndexSnapshot>,
    buffer: ProposalBuffer,
    limits: OperationLimits,
}

/// Where the operations are that hold due records, by operation number.
#[derive(Debug, Default)]
struct Sources {
    /// Kinds and bodies in memory: still in writeback, or kept.
    hot: Vec<(u64, OperationKind, Bytes)>,
    /// Reads of operations where they were written, one per segment.
    located: Vec<OperationRead>,
    /// Operations whose place is not kept.
    cold: Vec<u64>,
}

#[derive(Debug)]
pub(in crate::replica_journal) struct CompletedRelease {
    key: Rc<()>,
    result: Result<Built, JournalError>,
}

#[derive(Debug)]
enum Built {
    Release(Option<Box<ProposalBuffer>>),
    Load(super::held::Load),
    /// Stop carrying toward the segment ending at this operation.
    Stop(u64),
}

impl OwnedJournal {
    /// Release key millis of the earliest held record whose `Schedule` is
    /// committed, or zero while a carry is pending. Later records wait for
    /// it, since a release is a prefix.
    pub(in crate::replica_journal) fn next_release(&self) -> Option<u64> {
        if self.delayed.held()?.carrying().is_some() {
            return Some(0);
        }
        self.next_due()
    }

    /// Milliseconds until the next release step. A carry reads no clock, so it
    /// runs at once; a paused clock retries at the sample interval.
    pub(in crate::replica_journal) fn release_wait(
        &self,
        clock: impl FnOnce() -> ClockReading,
    ) -> Option<u64> {
        let due = self.next_release()?;
        Some(match clock().decision() {
            Some(now) => due.saturating_sub(now),
            None if due == 0 => 0,
            None => PAUSED_WAIT_MILLIS,
        })
    }

    fn next_due(&self) -> Option<u64> {
        let committed = self.images().ok()?.committed().revision();
        self.delayed.next_due(committed)
    }

    /// Run one release step on the owner, with its reads inline.
    #[cfg(test)]
    pub(in crate::replica_journal) async fn release_turn(
        &mut self,
        ticket: ValidationTicket,
        now_millis: u64,
    ) -> Result<ReleaseTurn, JournalError> {
        match self.prepare_release(ticket, Some(now_millis)).await? {
            ReleaseStep::Idle => Ok(ReleaseTurn::default()),
            ReleaseStep::Read(read) => {
                let completed = read.execute().await;
                self.complete_release(completed)
            }
        }
    }

    /// Pick the due prefix of committed held records on one partition,
    /// bounded by one proposal arena, or carry held records toward the
    /// retention target. Only the leader releases and carries. Without a
    /// trusted time nothing is due, and a pending carry still runs.
    pub(in crate::replica_journal) async fn prepare_release(
        &mut self,
        ticket: ValidationTicket,
        now_millis: Option<u64>,
    ) -> Result<ReleaseStep, JournalError> {
        self.healthy()?;
        self.validate_image(ticket)?;
        if self.configuration.primary(ticket.scope().view)
            != self.journal.readable()?.manifest().identity.replica_node_id
        {
            return Ok(ReleaseStep::Idle);
        }
        let now_due = now_millis.filter(|&now| self.next_due().is_some_and(|due| due <= now));
        let due = now_due.is_some();
        if let Some(target) = (self.delayed.held_mut()).and_then(|held| held.carry_turn(due)) {
            self.observe_held()?;
            return self.prepare_carry(target).await;
        }
        let Some(now_millis) = now_due else {
            return Ok(ReleaseStep::Idle);
        };
        self.observe_held()?;
        if let Some(load) = self.prepare_load().await? {
            return Ok(load);
        }
        let buffer = match self.lease_proposal_buffer() {
            Ok(buffer) => buffer,
            Err(crate::replica_journal::SubmitError::Full) => {
                return Ok(ReleaseStep::Idle);
            }
            Err(_) => return Err(JournalError::Stopped),
        };
        let limits = self.limits.operations;
        // Record bytes bound the payload too.
        let budget = buffer
            .limits()
            .max_body_bytes
            .min(limits.max_body_bytes)
            .saturating_sub(RELEASE_FRAME_BYTES)
            .min(limits.max_payload_bytes);
        let bounds = ReleaseBounds {
            records: limits.max_records,
            bytes: budget,
            sources: MAX_SOURCES,
            source_bytes: MAX_SOURCE_BYTES,
        };
        let Some(due) = self.delayed.due(self.images()?, now_millis, bounds)? else {
            return Ok(ReleaseStep::Idle);
        };
        let sources = self.sources(&due.entries)?;
        let stored = match sources.cold.last() {
            Some(&last) => Some(self.release_index(last).await?),
            None => None,
        };
        Ok(ReleaseStep::detached(
            &self.read_key,
            Work::Records(Box::new(Records {
                due,
                sources,
                stored,
                buffer,
                limits,
            })),
        ))
    }

    /// An index snapshot holding operations through `last`, for sources
    /// whose place is not kept, as after a restart. Building one holds the
    /// owner while it opens indexes and scans the active segment. Due
    /// records were scheduled about a delay ago, so one snapshot serves the
    /// releases of about that long. It pins its segments until a later build
    /// or storage cleanup drops it.
    async fn release_index(&mut self, last: u64) -> Result<JournalIndexSnapshot, JournalError> {
        if let Some(index) = &self.delayed.required()?.indexes.release
            && index.through().op_number >= last
        {
            return Ok(index.clone());
        }
        let index = self.journal.retry_snapshot(self.recovery.index).await?;
        if let Some(held) = self.delayed.held_mut() {
            held.indexes.release = Some(index.clone());
        }
        Ok(index)
    }

    /// Kinds and bodies of the entries' `Schedule` or `Carry` operations
    /// still in writeback or kept with the held rows, reads of those whose
    /// place is kept, and the numbers of the rest.
    fn sources(&self, entries: &[(ReleaseKey, PendingSchedule)]) -> Result<Sources, JournalError> {
        let held = self.delayed.held();
        let mut sources = Sources::default();
        let mut numbers = entries
            .iter()
            .map(|(_, pending)| pending.operation)
            .collect::<Vec<_>>();
        numbers.sort_unstable();
        numbers.dedup();
        for number in numbers {
            let kept = || held?.body(number);
            if let Some((kind, body)) = self.writeback.operation_bytes(number).or_else(kept) {
                sources.hot.push((number, kind, body));
                continue;
            }
            let read = match held.and_then(|held| held.location(number)) {
                Some(written) => {
                    let mut last = sources.located.last_mut();
                    if last.as_mut().is_some_and(|read| read.join(written)) {
                        continue;
                    }
                    self.journal.readable()?.prepare_operation_read(written)?
                }
                None => None,
            };
            match read {
                Some(read) => sources.located.push(read),
                None => sources.cold.push(number),
            }
        }
        Ok(sources)
    }

    /// Whether this copy wants a held-row load beside writes: at most half
    /// its window is loaded, more is sealed, and every sealed index is
    /// validated here.
    pub(in crate::replica_journal) fn wants_held_load(&self) -> bool {
        (self.delayed.held()).is_some_and(super::held::Held::wants_load)
            && self
                .journal
                .readable()
                .is_ok_and(GroupJournal::sealed_indexes_validated)
    }

    /// Load the next sealed held records beside writes when this copy, the
    /// leader or a follower, wants them. Release steps and follower checks
    /// then rarely wait for a load.
    pub(in crate::replica_journal) fn prepare_held_load(
        &mut self,
        ticket: ValidationTicket,
    ) -> Result<ReleaseStep, JournalError> {
        self.healthy()?;
        self.validate_image(ticket)?;
        self.observe_held()?;
        if !self.wants_held_load() {
            return Ok(ReleaseStep::Idle);
        }
        let Some(sealed) = self.validated_sealed_rows()? else {
            return Ok(ReleaseStep::Idle);
        };
        let sealed = super::held::SealedRows::Validated(sealed);
        let refill = self.delayed.required()?.top_up(sealed);
        Ok(ReleaseStep::detached(
            &self.read_key,
            Work::Load(Box::new(refill)),
        ))
    }

    /// Load the next sealed held records when none is loaded. Indexes this
    /// owner validated are read beside writes; a snapshot validates others.
    async fn prepare_load(&mut self) -> Result<Option<ReleaseStep>, JournalError> {
        if !(self.delayed.held()).is_some_and(super::held::Held::needs_refill) {
            return Ok(None);
        }
        let sealed = self.sealed_rows().await?;
        let refill = self.delayed.required()?.refill(sealed);
        Ok(Some(ReleaseStep::detached(
            &self.read_key,
            Work::Load(Box::new(refill)),
        )))
    }

    pub(in crate::replica_journal) fn complete_release(
        &mut self,
        completed: CompletedRelease,
    ) -> Result<ReleaseTurn, JournalError> {
        if !Rc::ptr_eq(&self.read_key, &completed.key) {
            return Err(crate::replica_journal::PartitionReadError::Fenced.into());
        }
        self.faulted |= completed
            .result
            .as_ref()
            .err()
            .is_some_and(crate::replica_journal::commands::read_fault);
        match completed.result? {
            Built::Release(proposal) => Ok(ReleaseTurn {
                proposal: proposal.map(|proposal| *proposal),
                loaded: false,
            }),
            Built::Load(load) => {
                if let Some(held) = self.delayed.held_mut() {
                    held.load(load);
                }
                self.delayed.check(self.standing.images())?;
                Ok(ReleaseTurn {
                    proposal: None,
                    loaded: true,
                })
            }
            Built::Stop(end) => {
                if let Some(held) = self.delayed.held_mut() {
                    held.drop_target(end);
                }
                Ok(ReleaseTurn {
                    proposal: None,
                    loaded: true,
                })
            }
        }
    }
}

impl ReleaseRead {
    pub(in crate::replica_journal) async fn execute(self) -> CompletedRelease {
        let result = match self.work {
            Work::Records(records) => records
                .build(&self.memory)
                .await
                .map(|proposal| Built::Release(proposal.map(Box::new))),
            Work::Load(refill) => refill.read().await.map(Built::Load),
            Work::Carry(carrying) => carrying.build(&self.memory).await,
        };
        CompletedRelease {
            key: self.key,
            result,
        }
    }
}

impl Records {
    /// Copy the held records in release order into one `Release` with no
    /// position yet. Validation places it at the partition's next offset.
    async fn build(self, memory: &MemoryWait) -> Result<Option<ProposalBuffer>, JournalError> {
        let Self {
            due,
            sources,
            stored,
            mut buffer,
            limits,
        } = self;
        let entries = due.entries;
        let bodies = read_sources(sources, stored.as_ref()).await?;
        let sources = batches(&bodies, limits)?;
        let room = buffer.limits().max_body_bytes.min(limits.max_body_bytes);
        let (records, _) =
            held_records(&sources, &entries, limits, room, (RELEASE_FRAME_BYTES, 0))?;
        let Some(through) = records.len().checked_sub(1).map(|last| entries[last].0) else {
            return Ok(None);
        };
        let body = OperationBody::Release(Release {
            batch: AppendBatch {
                partition: due.partition,
                owner_epoch: due.owner_epoch,
                producer_id: ProducerId::from_bytes([0; 16]),
                producer_epoch: ProducerEpoch::new(0),
                first_sequence: ProducerSequence::ZERO,
                first_offset: Offset::ZERO,
                append_timestamp_millis: 0,
                records: records.into(),
            },
            through,
        });
        let encoded = encode_operation_body(&body, limits)?;
        let encoded = (OperationKind::Release, encoded.as_ref());
        Ok(memory.push(&mut buffer, encoded).await?.then_some(buffer))
    }
}

/// Kinds and bodies of the source operations: `hot` ones, `located` ones,
/// then `cold` ones read from `stored`, by number.
async fn read_sources(
    sources: Sources,
    stored: Option<&JournalIndexSnapshot>,
) -> Result<Vec<(u64, OperationKind, Bytes)>, JournalError> {
    let Sources {
        mut hot,
        located,
        cold,
    } = sources;
    let located = located.into_iter().map(OperationRead::open);
    let located = futures::stream::iter(located).buffer_unordered(MAX_READS);
    let located = located.try_collect::<Vec<_>>().await?;
    let located = located.iter().flat_map(OpenOperationRead::reads);
    let mut reads = futures::stream::iter(located).buffer_unordered(MAX_READS);
    while let Some(operations) = reads.try_next().await? {
        for operation in operations {
            let body = Bytes::from(operation.body.into_owned());
            hot.push((operation.op_number, operation.kind, body));
        }
    }
    if let Some(stored) = stored {
        let cold = cold.into_iter().map(async |number| {
            let operation = stored.read_operation_number(number).await?;
            operation.ok_or(JournalIndexError::MissingOperationNumber(number))
        });
        let mut reads = futures::stream::iter(cold).buffer_unordered(MAX_READS);
        while let Some(operation) = reads.try_next().await? {
            let body = Bytes::from(operation.body.into_owned());
            hot.push((operation.op_number, operation.kind, body));
        }
    }
    hot.sort_unstable_by_key(|(number, _, _)| *number);
    Ok(hot)
}

/// The batch of each `Schedule` or `Carry` source, by number.
fn batches(
    bodies: &[(u64, OperationKind, Bytes)],
    limits: OperationLimits,
) -> Result<Vec<(u64, AppendBatch<'_>)>, JournalError> {
    bodies
        .iter()
        .map(
            |(number, kind, body)| match decode_operation_body(*kind, body, limits)? {
                OperationBody::Schedule(schedule) => Ok((*number, schedule.batch)),
                OperationBody::Carry(carry) => Ok((*number, carry.batch)),
                _ => Err(JournalError::AppendMismatch),
            },
        )
        .collect()
}

/// The first held records of `entries` that fit one operation of `room`
/// bytes, and that operation's size. `framing` is its bytes beyond the
/// records, and the bytes it adds per record.
fn held_records<'a>(
    sources: &'a [(u64, AppendBatch<'_>)],
    entries: &[(ReleaseKey, PendingSchedule)],
    limits: OperationLimits,
    room: usize,
    (frame, extra): (usize, usize),
) -> Result<(Vec<AppendRecord<'a>>, usize), JournalError> {
    let mut records = Vec::with_capacity(entries.len());
    let (mut bytes, mut payload, mut parts) = (frame, 0_usize, 0_usize);
    for (_, pending) in entries {
        let index = sources
            .binary_search_by_key(&pending.operation, |(number, _)| *number)
            .map_err(|_| JournalError::AppendMismatch)?;
        let record = sources[index]
            .1
            .records
            .get(pending.index as usize)
            .filter(|record| record.message_id == pending.message_id)
            .ok_or(JournalError::AppendMismatch)?;
        let size = record.parts.iter().map(<[u8]>::len).sum::<usize>();
        let count = record.parts.len();
        let total = bytes + encoded_record_bytes(record.parts.iter()) + extra;
        payload += size;
        parts += count;
        // The first record always fits a `Release`: its `Schedule` or
        // `Carry` was at least as large as a `Release` of it alone.
        if !records.is_empty()
            && (total > room || payload > limits.max_payload_bytes || parts > limits.max_parts)
        {
            break;
        }
        bytes = total;
        records.push(AppendRecord {
            message_id: record.message_id,
            parts: record.parts.iter().collect(),
        });
    }
    Ok((records, bytes))
}
