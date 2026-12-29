//! Bounded typed command admission. Rejected payloads remain owned by the caller.

use super::ReadyJournalSync;
use super::execution::Execution;
use super::shard::{State, jobs, work};
use super::{
    AppendBuffer, ClockReading, JournalCompletion, JournalError, OwnedRecoveringJournal,
    OwnedSemaphorePermit, ReplicaJournal, SubmitError, ValidatedAppend, completion,
};
use super::{ProposalBuffer, ProposalValidation};
use ozzy_core::state::{CanonicalImagesError, IdentityIndexError, StateError};
use ozzy_replication::driver::ValidationTicket;
use ozzy_replication::{SyncTicket, WriteTicket};
use std::sync::Arc;
use tokio::sync::Semaphore;

/// An unsubmitted value returned intact for retry. No disk action was admitted.
#[derive(Debug)]
pub struct Rejected<T> {
    /// Backpressure or closed admission, never a persistence outcome.
    pub reason: SubmitError,
    /// Original payload/plan; retain it without rebuilding on queue backpressure.
    pub value: T,
}

pub(super) type Reply<T> = completion::Sender<Result<T, JournalError>>;

/// The reply to one admitted command and the command slot it holds. The slot
/// frees before the reply wakes the caller.
#[derive(Debug)]
pub(super) struct Done<R> {
    reply: Reply<R>,
    permit: OwnedSemaphorePermit,
}

impl<R> Done<R> {
    /// The reply handle for a command holding `permit`, and the completion
    /// its caller observes.
    fn bind(permit: OwnedSemaphorePermit) -> (Self, JournalCompletion<R>) {
        let (reply, receiver) = completion::channel();
        (Self { reply, permit }, JournalCompletion { receiver })
    }

    /// Reply. Any error fences the owner; returns whether one did.
    pub(super) fn finish(self, result: Result<R, JournalError>) -> bool {
        finish(self.reply, result, self.permit)
    }

    /// Reply. Any error fences the owner, but not `WouldBlock`, `NoRoom`, and
    /// `UnfitCheckpoint`, with which the command changed nothing. Returns
    /// whether one did.
    pub(super) fn finish_or_wait(self, result: Result<R, JournalError>) -> bool {
        if matches!(
            result,
            Err(JournalError::WouldBlock
                | JournalError::NoRoom(_)
                | JournalError::UnfitCheckpoint(_))
        ) {
            self.send(result);
            return false;
        }
        self.finish(result)
    }

    /// Reply. Only a storage fault fences the owner; returns whether one did.
    pub(super) fn finish_read(self, result: Result<R, JournalError>) -> bool {
        finish_read(self.reply, result, self.permit)
    }

    /// Reply without a fault decision.
    pub(super) fn send(self, result: Result<R, JournalError>) {
        drop(self.permit);
        // Caller cancellation does not cancel admitted effects or panic the owner.
        let _ = self.reply.send(result);
    }

    pub(super) fn into_parts(self) -> (Reply<R>, OwnedSemaphorePermit) {
        (self.reply, self.permit)
    }
}

/// How many commands may be outstanding, including the one that runs.
#[derive(Debug)]
pub(super) struct CommandSlots {
    free: Arc<Semaphore>,
    total: usize,
}

impl CommandSlots {
    pub(super) fn new(total: usize) -> Self {
        Self {
            free: Arc::new(Semaphore::new(total)),
            total,
        }
    }

    pub(super) const fn total(&self) -> usize {
        self.total
    }

    pub(super) fn free(&self) -> usize {
        self.free.available_permits()
    }

    /// A slot for one command on `execution`, unless that no longer takes any.
    fn take(&self, execution: &Execution) -> Result<OwnedSemaphorePermit, SubmitError> {
        if execution.is_closed() {
            return Err(SubmitError::Stopped);
        }
        self.free
            .clone()
            .try_acquire_owned()
            .map_err(|_| SubmitError::Full)
    }
}

/// What a command needs from the normal owner before it may start.
pub(super) enum Gate<'a> {
    /// Starts on any available owner.
    Free,
    /// Waits until every submitted write settled.
    Settled,
    /// Waits for settled writes when validating this suffix may read storage.
    Validate(&'a AppendBuffer),
    /// Waits for writeback room, unless every write settled.
    Admit(&'a mut ValidatedAppend),
    /// Combines the gates of a turn's parts.
    Turn(&'a mut super::Turn),
}

pub(super) fn finish_read<T>(
    done: completion::Sender<Result<T, JournalError>>,
    result: Result<T, JournalError>,
    permit: OwnedSemaphorePermit,
) -> bool {
    let faulted = result.as_ref().err().is_some_and(read_fault);
    if faulted && let Err(error) = &result {
        fault_log(error);
    }
    // Release command admission before waking the actor. Payload leases remain
    // charged until their completion/owner drops them.
    drop(permit);
    let _ = done.send(result);
    faulted
}

/// Name the error that fences this journal in the bounded diagnostic log,
/// so a faulted owner reports its cause and not only the fence.
pub(super) fn fault_log(error: &JournalError) {
    crate::profiling::log(
        crate::profiling::Level::Error,
        &format!("replica journal fault: {error}"),
    );
}

/// Log a failed result as the journal fault it causes. Returns whether it failed.
pub(super) fn logged_fault<T>(result: &Result<T, JournalError>) -> bool {
    if let Err(error) = result {
        fault_log(error);
    }
    result.is_err()
}

pub(super) fn read_fault(error: &JournalError) -> bool {
    use ozzy_journal_segment::HistoryError;
    matches!(
        error,
        JournalError::CheckpointBytes(_)
            | JournalError::Checkpoint(_)
            | JournalError::Directory(_)
            | JournalError::Index(_)
            | JournalError::IdentityHandoff(_)
            | JournalError::Faulted
            | JournalError::Images(CanonicalImagesError::State(StateError::IdentityIndex(
                IdentityIndexError::LookupUnavailable
            )))
            | JournalError::History(
                HistoryError::Io(_)
                    | HistoryError::Codec(_)
                    | HistoryError::Operation(_)
                    | HistoryError::Journal(_)
                    | HistoryError::Source
            )
    )
}

pub(super) fn finish<T>(
    done: completion::Sender<Result<T, JournalError>>,
    result: Result<T, JournalError>,
    permit: OwnedSemaphorePermit,
) -> bool {
    let faulted = logged_fault(&result);
    drop(permit);
    // Caller cancellation does not cancel admitted effects or panic the owner.
    let _ = done.send(result);
    faulted
}

impl ReplicaJournal {
    /// Install validated acceptance and queue its physical write on the dedicated
    /// writer. The returned write completion covers the exact write ticket; the
    /// group policy decides whether it counts before or after confirmation.
    #[expect(
        clippy::result_large_err,
        reason = "return the caller-owned arena on backpressure"
    )]
    pub fn admit_append(
        &mut self,
        ticket: WriteTicket,
        validated: ValidatedAppend,
    ) -> Result<JournalCompletion<super::AdmittedAppend>, Rejected<ValidatedAppend>> {
        self.submit(
            validated,
            |validated| Gate::Admit(validated),
            async move |state, (validated, done), _| {
                done.finish(state.owner.admit_append(ticket, validated))
            },
        )
    }

    /// Allocate a bounded body-only proposal arena from the same arena lease pool.
    /// Reserve during startup; rejected validation and completed writes allow reuse.
    pub fn lease_proposal_buffer(&self) -> Result<ProposalBuffer, SubmitError> {
        self.lease_append_buffer().map(ProposalBuffer)
    }

    /// Assign consensus coordinates and validate on the current primary's owner.
    /// No write or state mutation occurs. Original bodies survive rejection without
    /// releasing their arena. Native producer requests get owner-assigned offsets
    /// and timestamps, or exact retry resolution against complete written history.
    /// Body-only inputs retain their already assigned application coordinates.
    /// Recheck the returned validation ticket before admission or transmission.
    #[expect(
        clippy::result_large_err,
        reason = "return the reusable arena on backpressure"
    )]
    pub fn propose_append(
        &mut self,
        ticket: ValidationTicket,
        buffer: ProposalBuffer,
    ) -> Result<JournalCompletion<ProposalValidation>, Rejected<ProposalBuffer>> {
        self.submit(
            buffer,
            |buffer| Gate::Validate(&buffer.0),
            async move |state, (buffer, done), time| {
                let result = state.owner.propose_append(ticket, buffer, time).await;
                work::reply_proposal(result, done)
            },
        )
    }

    /// Allocate one bounded payload arena. Call during setup, then reuse completions.
    /// The lease remains charged through queued work and actor/network retention.
    pub fn lease_append_buffer(&self) -> Result<AppendBuffer, SubmitError> {
        self.lease_append_buffer_with_limits(self.arenas.limits())
    }

    // The actor validates public requests before reaching this internal allocator.
    // Narrower arenas still consume one permit from the same arena lease pool.
    pub(crate) fn lease_append_buffer_with_limits(
        &self,
        limits: ozzy_replication::PipelineLimits,
    ) -> Result<AppendBuffer, SubmitError> {
        assert!(
            limits.max_operations > 0
                && limits.max_operations <= self.arenas.limits().max_operations
        );
        assert!(
            limits.max_body_bytes > 0
                && limits.max_body_bytes <= self.arenas.limits().max_body_bytes
        );
        if self.execution.is_closed() {
            return Err(SubmitError::Stopped);
        }
        self.arenas.lease(limits, self.append_memory.clone())
    }

    /// Set `count` arenas of the pool aside. Each is made on demand.
    pub(crate) fn reserve_append_buffers(
        &self,
        count: usize,
    ) -> Result<super::ReservedArenas, SubmitError> {
        if self.execution.is_closed() {
            return Err(SubmitError::Stopped);
        }
        self.arenas.reserve(count, self.append_memory.clone())
    }

    /// Validate a fresh contiguous suffix against an exact driver image on the owner.
    /// No write or application mutation occurs. Recheck the returned ticket with
    /// `ReplicaDriver::prepare_validated` before sending PREPARE or submitting a write.
    /// Rejected validation drops its arena and releases its lease; queue rejection
    /// returns the arena unchanged. Decoding and hashing never run on this caller.
    #[expect(
        clippy::result_large_err,
        reason = "return arena ownership without allocating on backpressure"
    )]
    pub fn validate_append(
        &mut self,
        ticket: ValidationTicket,
        buffer: AppendBuffer,
    ) -> Result<JournalCompletion<ValidatedAppend>, Rejected<AppendBuffer>> {
        self.submit(
            buffer,
            |buffer| Gate::Validate(buffer),
            async move |state, (buffer, done), _| {
                done.finish_read(state.owner.validate_append(ticket, buffer).await)
            },
        )
    }

    /// Group barrier covering a core-captured written prefix. Later queued writes
    /// may also reach disk, but completion acknowledges only the supplied ticket.
    pub fn sync(
        &mut self,
        ticket: SyncTicket,
    ) -> Result<JournalCompletion<SyncTicket>, SubmitError> {
        self.command(Gate::Settled, async move |state, done, _| {
            done.finish(state.owner.sync(ticket).await)
        })
    }

    /// Publish one group's recovery evidence on the assigned disk executor.
    ///
    /// Segment writes already completed through `O_DSYNC`. Recovery evidence
    /// publication remains ordered on the journal owner. Call
    /// `finish_pipelined_sync` to consume the exact core ticket. Only one may
    /// remain outstanding; later writes cannot widen it. The command permit
    /// remains charged through publication. Abandoned notifications never
    /// cancel admitted physical work.
    pub fn begin_pipelined_sync(
        &mut self,
        ticket: SyncTicket,
    ) -> Result<JournalCompletion<ReadyJournalSync>, SubmitError> {
        self.command(Gate::Free, async move |state, done, _| {
            jobs::sync(state, ticket, done)
        })
    }

    /// Consume the owner's completed publication and report its captured ticket.
    ///
    /// Backpressure returns the opaque notification intact for retry. Installation
    /// never widens the ticket to later writes or roll barriers. A foreign/stale
    /// notification or failed publication fences the owner. Metadata/view
    /// changes and another sync require this completion first.
    pub fn finish_pipelined_sync(
        &mut self,
        ready: ReadyJournalSync,
    ) -> Result<JournalCompletion<SyncTicket>, Rejected<ReadyJournalSync>> {
        self.submit(
            ready,
            |_| Gate::Free,
            async move |state, (ready, done), _| done.finish(state.finish_pipelined_sync(&ready)),
        )
    }

    /// Apply through a driver-validated quorum commit, without a metadata barrier.
    /// Capture `begin_validation` after quorum advancement. Only after completion
    /// may the actor call `apply_through(ticket.committed())` on its still-live core.
    /// This does not prove an external consumer processed any record.
    pub fn apply_committed(
        &mut self,
        ticket: ValidationTicket,
    ) -> Result<JournalCompletion<ValidationTicket>, SubmitError> {
        self.command(Gate::Free, async move |state, done, _| {
            done.finish(state.owner.apply(ticket))
        })
    }

    /// Start `work` on the normal owner once `gate` allows it. Rejection
    /// returns `value` intact; `work` runs only for an admitted command.
    pub(super) fn submit<T: 'static, R: 'static, O: Into<work::Outcome>>(
        &mut self,
        mut value: T,
        gate: impl FnOnce(&mut T) -> Gate<'_>,
        work: impl AsyncFnOnce(&mut State, (T, Done<R>), ClockReading) -> O + 'static,
    ) -> Result<JournalCompletion<R>, Rejected<T>> {
        let permit = match self.slots.take(&self.execution) {
            Ok(permit) => permit,
            Err(reason) => return Err(Rejected { reason, value }),
        };
        match self.execution.admit(gate(&mut value)) {
            Ok(admitted) => {
                let (done, completion) = Done::bind(permit);
                admitted.start((value, done), work);
                Ok(completion)
            }
            Err(reason) => Err(Rejected { reason, value }),
        }
    }

    /// Start a command whose inputs need not survive rejection.
    pub(super) fn command<R: 'static, O: Into<work::Outcome>>(
        &mut self,
        gate: Gate<'static>,
        work: impl AsyncFnOnce(&mut State, Done<R>, ClockReading) -> O + 'static,
    ) -> Result<JournalCompletion<R>, SubmitError> {
        let permit = self.slots.take(&self.execution)?;
        let admitted = self.execution.admit(gate)?;
        let (done, completion) = Done::bind(permit);
        admitted.start(done, work);
        Ok(completion)
    }

    /// Start transfer work on a nonvoting recovery owner. Rejection returns
    /// `value` intact. `work` returns whether it fenced the owner.
    pub(super) fn submit_receive<T: 'static, R: 'static>(
        &mut self,
        value: T,
        work: impl AsyncFnOnce(&mut OwnedRecoveringJournal, (T, Done<R>)) -> bool + 'static,
    ) -> Result<JournalCompletion<R>, Rejected<T>> {
        let permit = match self.slots.take(&self.execution) {
            Ok(permit) => permit,
            Err(reason) => return Err(Rejected { reason, value }),
        };
        match self.execution.admit_receive() {
            Ok(admitted) => {
                let (done, completion) = Done::bind(permit);
                admitted.start((value, done), work);
                Ok(completion)
            }
            Err(reason) => Err(Rejected { reason, value }),
        }
    }

    /// Start transfer work whose inputs need not survive rejection.
    pub(super) fn receive<R: 'static>(
        &mut self,
        work: impl AsyncFnOnce(&mut OwnedRecoveringJournal, Done<R>) -> bool + 'static,
    ) -> Result<JournalCompletion<R>, SubmitError> {
        let permit = self.slots.take(&self.execution)?;
        let admitted = self.execution.admit_receive()?;
        let (done, completion) = Done::bind(permit);
        admitted.start(done, work);
        Ok(completion)
    }
}
