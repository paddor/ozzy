pub(super) use super::completion::Completion;
pub(super) use super::progress::Progress;
#[cfg(test)]
mod test_support;
use super::{PendingRecord, RecordInput, Writer, WriterConfig, WriterError};
use super::{WriterRuntime, pipe};
use super::{inbox::Inbox, payload::Body};
use crate::signal::{CloseSignal, DataSignal, StateSignal};
use omq_tokio::message::Payload;
use ozzy_proto::{
    MessageId,
    append::{AppendDisposition, AppendOutcome, OutcomeRun},
};
use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

#[derive(Debug)]
pub(super) struct Sender {
    pub(super) direct: pipe::Sender,
    resources: Option<crate::replicated::broker_links::append::Reservation>,
}

impl Sender {
    pub(super) fn charge(&mut self, budget: Arc<super::pending::PendingBudget>) {
        self.direct.charge(budget);
    }

    pub(super) fn try_clone(&self) -> Result<Self, WriterError> {
        Ok(Self {
            direct: self.direct.try_clone().ok_or(WriterError::Pipeline)?,
            resources: self.resources.clone(),
        })
    }

    pub(super) fn try_send(&mut self, record: Queued) -> Result<(), WriterError> {
        self.direct.try_send(record)
    }
}
/// Set in `next` once admission is sealed. One compare-and-swap then both
/// checks the seal and assigns a ticket, so a sealed writer never issues a
/// sequence that a flush captured before the seal could miss.
pub(super) const SEALED: u64 = 1 << 63;

/// What the handles of one writer and its driver share.
#[derive(Debug)]
pub(super) struct Shared {
    pub(super) config: WriterConfig,
    /// How long after its acceptance the topic lets a record be due, in
    /// milliseconds. `None` refuses every due time.
    max_delay_millis: Option<NonZeroU64>,
    _runtime: WriterRuntime,
    pub(super) progress: Arc<Progress>,
    pub(super) inbox: Inbox,
    pub(super) capacity: Arc<StateSignal>,
    pub(super) work: Arc<DataSignal>,
    pub(super) stop: CloseSignal,
    pub(super) finished: CloseSignal,
    /// Next producer sequence below `SEALED`; the `SEALED` bit closes admission.
    pub(super) next: AtomicU64,
    pub(super) flush_through: AtomicU64,
    pub(super) producers: AtomicUsize,
    pub(super) stats: super::stats::Counters,
    resources: Option<crate::replicated::broker_links::append::Reservation>,
}
/// Private to the network driver, including across reconnects.
#[derive(Debug)]
pub(super) struct Driver {
    pub(super) shared: Arc<Shared>,
    incoming: pipe::Receiver,
    /// Records received together, still to be put in order.
    incoming_batch: VecDeque<Queued>,
    /// Records that came before the one of `ready_next`: its place is the first.
    reorder: VecDeque<Option<Queued>>,
    ready_next: u64,
    /// Records before this sequence moved into request ownership.
    pub(super) staged: u64,
    /// Outcome of the newest confirmed record. A confirmation that repeats it
    /// has to agree.
    last_outcome: Option<AppendOutcome>,
    /// Newly stored records must get higher offsets than this.
    last_stored_offset: Option<u64>,
    pub(super) admission: Admission,
    pub(super) batches: super::batch::PayloadPool,
    _resources: Option<crate::replicated::broker_links::append::Reservation>,
    /// Declared last: fields drop in order, so `finished` closes only after
    /// this driver released `shared` and every other owned resource.
    _finished: Finished,
}

#[derive(Debug)]
struct Finished(CloseSignal);

impl Drop for Finished {
    fn drop(&mut self) {
        self.0.close();
    }
}

impl std::ops::Deref for Driver {
    type Target = Shared;
    fn deref(&self) -> &Shared {
        &self.shared
    }
}
#[derive(Debug)]
pub(super) struct Admission {
    pub(super) records: VecDeque<Queued>,
}
/// One admitted record on its way to the driver. Inline caller bytes remain
/// inline until grouped or sent alone; only multipart records need a length
/// table. Queue and table reservations cover the larger admission entry.
#[derive(Debug)]
pub(super) struct Queued {
    pub(super) encoding: ozzy_proto::data::Encoding,
    /// Absolute Unix due time of a scheduled record.
    pub(super) due_millis: Option<u64>,
    /// Admission time, retained only when stage profiling needs it.
    pub(super) admitted_at: Option<tokio::time::Instant>,
    pub(super) sequence: u64,
    pub(super) completion: Completion,
    /// Part lengths of a multipart record; `None` is one part of `body.len()`.
    pub(super) lengths: Option<Box<[u32]>>,
    pub(super) body: Body,
    /// Holds its admission bytes in the producer handle's pending budget
    /// until confirmation releases them; dropping it otherwise releases them.
    pub(super) charged: bool,
}

impl Drop for Queued {
    fn drop(&mut self) {
        if self.charged
            && let Some(budget) = self.completion.budget()
        {
            budget.release(self.admission_bytes());
        }
    }
}
pub(super) const QUEUED_SLOT_BYTES: usize = 256;
const _: () = assert!(size_of::<Queued>() <= QUEUED_SLOT_BYTES);

/// Owned record storage beyond the fixed queue entry. Validated multipart
/// lengths stay charged even when every payload part is empty.
pub(super) fn admission_bytes(payload_bytes: usize, parts: usize) -> usize {
    payload_bytes
        + if parts > 1 {
            parts * size_of::<u32>()
        } else {
            0
        }
}

impl Queued {
    pub(super) fn message_id(&self) -> MessageId {
        self.completion.message_id()
    }
    /// Number of parts, including empty parts.
    pub(super) fn parts(&self) -> usize {
        self.lengths.as_ref().map_or(1, |lengths| lengths.len())
    }

    fn admission_bytes(&self) -> usize {
        admission_bytes(self.body.len(), self.parts())
    }

    /// Part lengths in order.
    pub(super) fn lengths(&self) -> impl Iterator<Item = usize> + Clone + '_ {
        let single = self.lengths.is_none().then(|| self.body.len());
        let multipart = self.lengths.as_deref().unwrap_or(&[]);
        single
            .into_iter()
            .chain(multipart.iter().map(|&length| length as usize))
    }
}
/// Halve the room of a queue that got empty. Each partition has queues of its
/// own, and none keeps the room of its largest burst.
fn give_back<T>(queue: &mut VecDeque<T>) {
    const KEPT: usize = 64;
    if queue.is_empty() && queue.capacity() > KEPT {
        queue.shrink_to((queue.capacity() / 2).max(KEPT));
    }
}

impl Admission {
    /// Retire the first `count` records once the confirmed prefix covering
    /// them is public: wake claimed observers, then return pending charges
    /// with one release per producer handle.
    fn retire(&mut self, count: usize) {
        let mut releases = super::pending::Releases::default();
        for mut record in self.records.drain(..count) {
            record.completion.wake_watched();
            if std::mem::take(&mut record.charged)
                && let Some(budget) = record.completion.budget()
            {
                releases.add(budget, record.admission_bytes());
            }
        }
        give_back(&mut self.records);
    }

    pub(super) fn profile_queue(&self, records: std::ops::Range<usize>) {
        if crate::profiling::enabled() {
            for record in self.records.range(records) {
                crate::profiling::finish(
                    crate::profiling::Stage::SdkQueue,
                    record.admitted_at.map(tokio::time::Instant::into_std),
                );
            }
        }
    }
    pub(super) fn payload(&mut self, index: usize) -> Payload {
        let record = &mut self.records[index];
        record.body.payload()
    }
}
/// Wall-clock Unix time in milliseconds.
fn unix_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| {
            u64::try_from(time.as_millis()).unwrap_or(u64::MAX)
        })
}

impl Shared {
    pub(super) fn open_reserved(
        runtime: WriterRuntime,
        config: WriterConfig,
        max_delay_millis: Option<NonZeroU64>,
        lane_capacity: usize,
        resources: Option<crate::replicated::broker_links::append::Reservation>,
    ) -> (Writer, Driver) {
        let capacity = Arc::new(StateSignal::default());
        let work = Arc::new(DataSignal::default());
        // Validation bounds every lane's records times the producer count.
        let inbox_capacity = lane_capacity.saturating_mul(config.max_producers);
        let inbox_bytes = config.lane_bytes().saturating_mul(config.max_producers);
        let inbox = Inbox::new(inbox_capacity, inbox_bytes, capacity.clone());
        let (direct, incoming) = pipe::channel(inbox_capacity, work.clone());
        let batches = super::batch::PayloadPool::new(&config, &work);
        let next = config.next_sequence;
        let shared = Arc::new(Self {
            _runtime: runtime,
            progress: Arc::new(Progress::new(&config)),
            inbox,
            capacity,
            work,
            stop: CloseSignal::default(),
            finished: CloseSignal::default(),
            next: AtomicU64::new(next),
            flush_through: AtomicU64::new(next),
            producers: AtomicUsize::new(1),
            stats: super::stats::Counters::default(),
            config,
            max_delay_millis,
            resources: resources.clone(),
        });
        (
            Writer {
                shared: shared.clone(),
                sender: Sender {
                    direct,
                    resources: resources.clone(),
                },
            },
            Driver {
                _finished: Finished(shared.finished.clone()),
                shared,
                incoming,
                incoming_batch: VecDeque::new(),
                reorder: VecDeque::new(),
                ready_next: next,
                staged: next,
                last_outcome: None,
                last_stored_offset: None,
                admission: Admission {
                    records: VecDeque::new(),
                },
                batches,
                _resources: resources,
            },
        )
    }
    pub(super) fn validate(&self, record: &RecordInput) -> Result<usize, WriterError> {
        let limits = self.config.limits;
        let (parts, bytes) = record.shape();
        // A scheduled record also carries its due time.
        let due = if record.due_millis().is_some() { 8 } else { 0 };
        let metadata = parts
            .checked_mul(4)
            .and_then(|n| n.checked_add(ozzy_proto::append::IDENTITY_METADATA_BYTES + 30 + due));
        let Some(bytes) = bytes.filter(|&n| {
            n <= limits
                .envelope
                .max_payload_bytes
                .min(limits.max_record_bytes)
        }) else {
            return Err(WriterError::RecordLimits);
        };
        if record.message_id.as_bytes() == &[0; 16]
            || parts == 0
            || parts > limits.max_parts
            || metadata.is_none_or(|n| n > limits.envelope.max_metadata_bytes)
        {
            return Err(WriterError::RecordLimits);
        }
        if let Some(due) = record.due_millis() {
            let maximum = self.max_delay_millis.ok_or(WriterError::DueTime)?;
            // The leader decides by its own clock. It lets a record wait that
            // passes here because this clock is ahead.
            if due > unix_millis().saturating_add(maximum.get()) {
                return Err(WriterError::DueTime);
            }
        }
        Ok(bytes)
    }

    pub(super) fn sealed(&self) -> bool {
        self.next.load(Ordering::Acquire) & SEALED != 0
    }
    /// Sequences admitted so far, excluding the seal.
    pub(super) fn next_sequence(&self) -> u64 {
        self.next.load(Ordering::Acquire) & !SEALED
    }
    pub(super) fn seal(&self) {
        self.next.fetch_or(SEALED, Ordering::AcqRel);
        self.capacity.notify_changed();
        self.work.mark();
    }
    #[allow(
        deprecated,
        reason = "Atomic::try_update requires Rust 1.95; MSRV is 1.93"
    )]
    pub(super) fn admit(
        &self,
        sender: &mut Sender,
        record: &mut RecordInput,
        bytes: usize,
    ) -> Option<Result<PendingRecord, WriterError>> {
        if let Some(error) = self.progress.failure.get() {
            return Some(Err(error.clone()));
        }
        if self.sealed() {
            return Some(Err(WriterError::Closed));
        }
        let parts = record.parts().len();
        let reservation = self.inbox.reserve(admission_bytes(bytes, parts))?;
        // Normalize caller-owned slices before assigning a sequence. No await
        // or caller destructor interrupts the ticket-to-publication interval,
        // so a flush that captures `next` after the seal covers every ticket.
        let lengths = if parts > 1 {
            let lengths: Result<Box<[u32]>, _> = record
                .parts()
                .map(|part| u32::try_from(part.len()))
                .collect();
            let Ok(lengths) = lengths else {
                return Some(Err(WriterError::RecordLimits));
            };
            Some(lengths)
        } else {
            None
        };
        if self.resources.is_some() {
            record.detach_shared();
        }
        let body = Body::take(record, bytes);
        let admitted_at = crate::profiling::enabled().then(tokio::time::Instant::now);
        let Ok(sequence) = self
            .next
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |next| {
                (next & SEALED == 0 && next < SEALED - 1).then_some(next + 1)
            })
        else {
            return Some(Err(if self.sealed() {
                WriterError::Closed
            } else {
                WriterError::Configuration
            }));
        };
        let completion = sender.direct.completion(record.message_id);
        let queued = Queued {
            encoding: ozzy_proto::data::Encoding::Raw,
            due_millis: record.due_millis(),
            admitted_at,
            sequence,
            completion: completion.clone(),
            lengths,
            body,
            charged: sender.direct.charges(),
        };
        reservation.publish();
        if let Err(error) = sender.try_send(queued) {
            self.fail(error.clone());
            self.stop.close();
            return Some(Err(error));
        }
        self.work.mark_if(|| self.inbox.useful());
        Some(Ok(PendingRecord {
            progress: self.progress.clone(),
            completion,
            sequence,
        }))
    }
    pub(super) fn fail(&self, error: WriterError) {
        // Each step notifies its own waiters.
        self.progress.fail(error);
        self.seal();
    }
}
impl Driver {
    /// Restore sequence order after fair inproc fan-in. Preparation never
    /// changes tickets or releases aggregate admission capacity.
    pub(super) fn drain(&mut self) {
        self.inbox.collected();
        let limit = self.config.lane_records();
        let mut bytes = 0;
        for drained in 1..=limit {
            if self.incoming_batch.is_empty() {
                let mut batch = std::mem::take(&mut self.incoming_batch).into();
                match self.incoming.try_recv_batch_into(&mut batch, limit) {
                    Ok(_) | Err(fanring::mpsc::TryRecvError::Empty) => {}
                    Err(fanring::mpsc::TryRecvError::Disconnected) => {
                        self.incoming_batch = batch.into();
                        self.fail(WriterError::Pipeline);
                        self.stop.close();
                        break;
                    }
                }
                self.incoming_batch = batch.into();
            }
            let Some(record) = self.incoming_batch.pop_front() else {
                give_back(&mut self.incoming_batch);
                break;
            };
            bytes += record.body.len();
            self.accept(record);
            // Either bound leaves the rest for the next turn.
            if bytes >= self.config.batch_target_bytes || drained == limit {
                self.work.mark();
                break;
            }
        }
    }

    /// One turn of a driver with no record yet. A real drain retires the
    /// lanes of dropped handles, and takes a record that came meanwhile.
    /// False once the driver stopped, as when every handle is gone: the
    /// failed drain seals, and the seal marks work again.
    pub(super) fn idle_turn(&mut self) -> bool {
        let work = self.work.clone();
        work.drain(|| self.drain());
        !self.stop.is_closed()
    }

    /// Drop the records still in the lane once this driver stops, so their
    /// pending-budget charges return now: the producer handle that charged
    /// them may keep writing to other partitions. Admission is sealed, so
    /// only a push already past its ticket can land afterward.
    pub(super) fn discard_queued(&mut self) {
        self.seal();
        let mut batch = Vec::new();
        while self
            .incoming
            .try_recv_batch_into(&mut batch, 1024)
            .is_ok_and(|count| count != 0)
        {
            batch.clear();
        }
    }

    /// Take a record in sequence order, with those that waited for it.
    fn accept(&mut self, record: Queued) {
        // The inbox admits no more than its capacity past `ready_next`.
        let ahead = (record.sequence - self.ready_next) as usize;
        if ahead == 0 && self.reorder.is_empty() {
            self.ready_next += 1;
            self.admission.records.push_back(record);
            return;
        }
        if self.reorder.len() <= ahead {
            self.reorder.resize_with(ahead + 1, || None);
        }
        let place = self.reorder[ahead].replace(record);
        assert!(place.is_none(), "two records of one sequence");
        while let Some(record) = self.reorder.pop_front_if(|place| place.is_some()).flatten() {
            assert_eq!(record.sequence, self.ready_next);
            self.ready_next += 1;
            self.admission.records.push_back(record);
        }
        give_back(&mut self.reorder);
    }

    /// Transfer an admitted prefix into request ownership. Retries never return
    /// inbox capacity twice, including after reconnect with different grouping.
    pub(super) fn stage(&mut self, end: u64) {
        let previous = self.staged;
        if end <= previous {
            return;
        }
        self.staged = end;
        // Staged records stay admitted until confirmed, so the whole newly
        // staged range is still in the admission queue.
        let first = self
            .admission
            .records
            .front()
            .map_or(previous, |record| record.sequence);
        debug_assert!(first <= previous, "confirmation stages its records first");
        let range = previous.saturating_sub(first) as usize..end.saturating_sub(first) as usize;
        let bytes = self
            .admission
            .records
            .range(range)
            .map(Queued::admission_bytes)
            .sum();
        self.inbox.release((end - previous) as usize, bytes);
    }

    pub(super) fn confirm_outcomes(
        &mut self,
        first: u64,
        outcomes: OutcomeRun,
    ) -> Result<usize, WriterError> {
        let end = first
            .checked_add(u64::from(outcomes.records))
            .ok_or(super::Error::Response)?;
        let confirmed = self.shared.progress.confirmed();
        let last = outcomes
            .outcome(
                outcomes
                    .records
                    .checked_sub(1)
                    .ok_or(super::Error::Response)?,
            )
            .ok_or(super::Error::Response)?;
        if last.offset.get() == u64::MAX {
            return Err(super::Error::Response.into());
        }
        if first < confirmed {
            let boundary = confirmed
                .checked_sub(first + 1)
                .and_then(|delta| u32::try_from(delta).ok())
                .and_then(|delta| outcomes.outcome(delta));
            if boundary != self.last_outcome {
                return Err(super::Error::Response.into());
            }
        } else if outcomes.disposition == AppendDisposition::Stored
            && self
                .last_stored_offset
                .is_some_and(|last| outcomes.first_offset.get() <= last)
        {
            return Err(super::Error::Response.into());
        }
        // Confirmed records were sent, so they left the inbox; releasing here
        // keeps the byte count exact whatever order a caller uses.
        self.stage(end.min(self.ready_next));
        let progress = &self.shared.progress;
        let records = &mut self.admission.records;
        let (count, bytes) = progress.confirm(first, end, self.ready_next, |count| {
            let bytes = records
                .range(..count)
                .map(|record| {
                    record.completion.publish(
                        outcomes.first_offset.get() + (record.sequence - first),
                        outcomes.disposition,
                    );
                    record.body.len()
                })
                .sum();
            (count, bytes)
        })?;
        // Wake claimed observers only after the prefix covering them is public.
        super::completion::published();
        self.admission.retire(count);
        self.last_outcome = Some(last);
        if outcomes.disposition == AppendDisposition::Stored {
            self.last_stored_offset = Some(last.offset.get());
        }
        self.work.mark();
        Ok(bytes)
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        // Also runs if the spawned future is canceled before its first poll.
        self.shared.fail(WriterError::Closed);
        self.shared.stop.close();
        // `finished` closes when `_finished` drops, after `shared`.
    }
}
