//! Replica journal admission, state, and execution adapters.
//!
//! `ShardJournal` runs beside its partition actor and sends filesystem work to
//! shared backend workers. Commands and completions are bounded.

mod append;
mod arenas;
mod authority;
mod canonical;
mod check;
pub use check::StorageCheck;
mod clock;
mod commands;
mod error;
mod execution;
pub use clock::ClockReading;
pub use error::{JournalError, SubmitError};
mod shard;
pub use owned::dedup::IdentityRetention;
pub use shard::{ShardJournal, ShardJournalConfig, ShardTurn};
mod history;
mod install;
mod owned;
pub use owned::{
    CleanedStorage as OwnedCleanedStorage, CompletedCheckpointRead as OwnedCompletedCheckpointRead,
    CompletedDelivery as OwnedCompletedDelivery, CompletedRead as OwnedCompletedRead,
    CompletedRecoveryRead as OwnedCompletedRecoveryRead, CompletedReplay as OwnedCompletedReplay,
    CompletedRoll as OwnedCompletedRoll, CompletedSync as OwnedCompletedSync,
    CompletedWrite as OwnedCompletedWrite, DedupLimits, DelayLimits, GroupSource, MemoryWait,
    OwnedConfig, OwnedJournal, PartitionDelivery as OwnedPartitionDelivery, PartitionFacts,
    PreparedCheckpointRead as OwnedPreparedCheckpointRead, PreparedRead as OwnedPreparedRead,
    PreparedRecoveryRead as OwnedPreparedRecoveryRead, PreparedReplay as OwnedPreparedReplay,
    PreparedRoll as OwnedPreparedRoll, PreparedSync as OwnedPreparedSync,
    PreparedWrite as OwnedPreparedWrite, RecoveringJournal as OwnedRecoveringJournal,
    RecoveryGenerations as OwnedRecoveryGenerations, RecoveryOpen as OwnedRecoveryOpen,
    ReleaseTurn, ReplayRequest as OwnedReplayRequest, StorageCleanup as OwnedStorageCleanup,
    WriteStep as OwnedWriteStep, WrittenRecords as OwnedWrittenRecords, dedup_limits,
    retry_span_snapshot_bytes,
};
mod assignment;
mod producer;
pub(crate) use arenas::ReservedArenas;
pub use assignment::{GroupAssignError, GroupAssignRequest, GroupAssignState};
mod progress;
pub use progress::{GroupAssignment, GroupProgressError, GroupProgressRequest, GroupProgressState};
mod proposal;
mod read;
mod receiving;
mod records;
mod recovery;
mod sync;
mod turn;

pub use append::{AdmittedAppend, AppendBuffer, MAX_APPEND_OPERATIONS, ValidatedAppend};
pub use commands::Rejected;
pub use history::{FetchedHistory, HistoryPosition, ReplicationPositions};
pub use install::{InstallationConfig, InstalledChunk, InstalledJournal};
pub use proposal::{
    AppendAdmissionError, OwnerAppendError, ProposalBuffer, ProposalDeferral, ProposalValidation,
};
pub(crate) use read::PartitionReadBuffer;
pub(crate) use read::delivery::ReadDelivery;
pub use read::{
    PartitionReadCursor, PartitionReadError, PartitionReadLease, PartitionReadLimits, ReadPartition,
};
pub use receiving::{
    CheckpointProgress, PublishedRecovery, ReceivedChunk, RecoveryPlan, RecoveryStartup,
    ShardRecoveringJournal,
};
pub use recovery::{PinnedRecovery, RecoveryCheckpointRead};
pub use sync::ReadyJournalSync;
pub use turn::{ReceivedValidation, Turn, TurnResult};

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use ozzy_journal::operation::OperationLimits;
use ozzy_proto::NodeId;
use ozzy_replication::driver::{DriverError, ReplicaDriver, Timing};
use ozzy_replication::{
    Configuration, JournalGeneration, NormalReplica, PipelineLimits, PromiseTicket, RecoveredState,
    ViewChange,
};
use tokio::sync::OwnedSemaphorePermit;

use crate::completion;

/// Storage-validated startup evidence. Consumed once to create the protocol driver.
///
/// Intact reopen always takes the higher-view recovery path, including empty logs.
/// This value neither authenticates peers nor establishes a live quorum.
#[derive(Debug)]
pub struct JournalStartup {
    configuration: Configuration,
    local: NodeId,
    generation: JournalGeneration,
    recovered: Option<RecoveredState>,
    /// The store was rebuilt from other copies: its copy asks for the next
    /// view and does not rejoin the one it recovered in.
    rebuilt: bool,
    /// The copy stopped cleanly as the primary of its installed view, with
    /// exactly the log found now: it may resume that view, with this much
    /// committed.
    resumes: Option<ozzy_replication::Prefix>,
    /// The copy is the source of an expansion and found its store in the
    /// expansion view: it resumes that view.
    expansion: bool,
}

impl JournalStartup {
    /// Configuration independently checked against the journal's durable bytes.
    pub const fn configuration(&self) -> Configuration {
        self.configuration
    }

    /// Persistent voter identity independently checked during journal startup.
    pub const fn local(&self) -> NodeId {
        self.local
    }

    /// Fresh writer incarnation for this start. Production uses UUIDs;
    /// controlled shard-local execution may inject deterministic generations.
    pub const fn generation(&self) -> JournalGeneration {
        self.generation
    }

    /// Mark a store that recovery rebuilt from other copies. Its driver
    /// enters the ordinary election and never rejoins the installed view.
    #[must_use]
    pub(crate) const fn rebuilt(mut self) -> Self {
        self.rebuilt = true;
        self.resumes = None;
        self.expansion = false;
        self
    }

    /// Supply the evidence this copy left at its last stop. If it stopped
    /// cleanly as the primary of its installed view with exactly the log
    /// recovered now, its driver resumes that view instead of leaving it.
    /// The caller must have durably removed the evidence first, so that a
    /// later crash cannot find it again.
    pub fn clean_stop(&mut self, stop: ozzy_replication::driver::CleanStop) {
        let resumes = !self.rebuilt
            && self.recovered.is_some_and(|recovered| {
                recovered.scope.view == stop.view
                    && recovered.log.last_normal_view == stop.view
                    && recovered.log.accepted == stop.accepted
            });
        self.resumes = resumes.then_some(stop.committed);
    }

    /// Resume the expansion view when this copy is the expansion's `source`
    /// and its store promised no later view: the view the source leads
    /// first, normal since `expand` converted the store.
    ///
    /// Any other copy found in that view published its recovery there and
    /// stopped before a later view was durable. Its first vote is in a
    /// later view, so it never rejoins this one: it asks for the next view
    /// again, as it did when its recovery ended.
    pub fn resume_expansion(&mut self, source: NodeId) {
        let view = self
            .configuration
            .voters()
            .iter()
            .position(|voter| *voter == source)
            .map(|index| index as u64);
        let found = self
            .recovered
            .filter(|recovered| Some(recovered.scope.view) == view);
        if self.local != source {
            if found.is_some() {
                self.rebuilt = true;
                self.resumes = None;
            }
            return;
        }
        self.expansion = !self.rebuilt
            && found
                .is_some_and(|recovered| recovered.log.last_normal_view == recovered.scope.view);
    }

    /// Stored intact history; `None` means successful explicit fresh format only.
    pub const fn recovered(&self) -> Option<RecoveredState> {
        self.recovered
    }

    /// Construct normal bootstrap or fenced intact restart, never old normal authority.
    /// An already promised but never installed election may resume its view.
    /// Supply process-relative time after startup, so disk recovery consumes no
    /// election deadline. Live pipeline allocation is independent of retained WAL size.
    pub fn into_driver(
        self,
        now: Duration,
        timing: Timing,
        limits: PipelineLimits,
    ) -> Result<ReplicaDriver, DriverError> {
        match self.recovered {
            None => ReplicaDriver::from_normal(
                NormalReplica::bootstrap(self.configuration, self.local, self.generation, limits)?,
                now,
                timing,
            ),
            Some(recovered) => {
                let mut changing = ViewChange::recover_intact(
                    self.configuration,
                    self.local,
                    self.generation,
                    recovered,
                    limits,
                )?;
                if self.rebuilt {
                    changing.decline_rejoin();
                } else if self.expansion {
                    changing.resume_expansion(self.generation, recovered);
                } else if let Some(committed) = self.resumes {
                    changing.resume_primary(self.generation, recovered, committed);
                }
                ReplicaDriver::from_view_change(changing, now, timing)
            }
        }
    }
}

/// An admitted disk action. Dropping its future does not cancel or undo disk I/O.
#[derive(Debug)]
pub struct JournalCompletion<T> {
    receiver: completion::Receiver<Result<T, JournalError>>,
}

impl<T> Future for JournalCompletion<T> {
    type Output = Result<T, JournalError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.receiver)
            .poll(cx)
            .map(|result| result.unwrap_or(Err(JournalError::Stopped)))
    }
}

/// Journal state and suspended physical work polled by the application owner.
/// Call `shutdown` before dropping the owning runtime or opening a successor.
/// Cancellation retains accepted work for a later shutdown call. Poll execution
/// alongside completion observers; drain it before releasing the shared backend.
#[derive(Debug)]
pub struct ReplicaJournal {
    backlog: PipelineLimits,
    unapplied: usize,
    dedup_window_millis: Option<u64>,
    slots: commands::CommandSlots,
    read_capacity: read::capacity::ReadCapacity,
    arenas: arenas::Arenas,
    append_memory: Option<crate::memory::Allocator>,
    operations: OperationLimits,
    /// The shard's storage lane, for its completed-job count.
    io: ozzy_io::Local,
    execution: execution::Execution,
}

impl ReplicaJournal {
    pub(crate) const fn deduplication_enabled(&self) -> bool {
        self.dedup_window_millis.is_some()
    }

    pub(crate) fn retention_interval(
        &self,
        configured: Option<std::time::Duration>,
    ) -> Option<std::time::Duration> {
        let identity = self
            .dedup_window_millis
            .map(|window| std::time::Duration::from_millis(window.min(1000)));
        match (configured, identity) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    pub(crate) const fn generation(&self) -> JournalGeneration {
        self.arenas.generation()
    }

    pub(crate) const fn backlog(&self) -> PipelineLimits {
        self.backlog
    }

    pub(crate) const fn operation_limits(&self) -> OperationLimits {
        self.operations
    }

    /// Bounds of one proposal arena leased from this journal.
    pub(crate) const fn append_limits(&self) -> PipelineLimits {
        self.arenas.limits()
    }

    pub(crate) fn available_command_slots(&self) -> usize {
        if self.execution.available() == 0 {
            0
        } else {
            self.slots.free()
        }
    }

    /// Physical jobs completed on this shard's storage lane. While a command
    /// runs, a moving count shows the device still completes its jobs.
    pub(crate) fn completed_jobs(&self) -> u64 {
        self.io.completed()
    }

    pub(crate) fn settled(&self) -> bool {
        self.execution.settled()
    }

    /// Whether a retirement's checkpoint write, prefix scan, or installation
    /// is still outstanding. Its writes continue; the next retention turn waits.
    pub(crate) fn retention_busy(&self) -> bool {
        self.execution.retention_busy()
    }

    /// File bytes that cleanup removed since the journal opened.
    pub(crate) fn reclaimed_bytes(&self) -> u64 {
        self.execution.reclaimed_bytes()
    }

    /// Whether a storage cleanup job runs beside writes. Installation and
    /// explicit cleanup wait for it.
    pub(crate) fn cleaning(&self) -> bool {
        self.execution.cleaning()
    }

    /// Whether this copy could ever take the checkpoint that `anchor`
    /// describes: its schema, and its size against this copy's limits. Ask a
    /// settled journal, and before the core accepts the offer: an image over a
    /// limit would fence the owner at `begin_installation`.
    pub fn admits_checkpoint(&self, anchor: &ozzy_replication::recovery::CheckpointAnchor) -> bool {
        self.execution.admits_checkpoint(anchor)
    }

    /// Whether `commands` may be outstanding, executing work included, while
    /// the canonical images and the dedup index hold `unapplied` operations
    /// accepted but not yet applied.
    pub(crate) const fn holds(&self, commands: usize, unapplied: usize) -> bool {
        self.slots.total() >= commands && self.unapplied >= unapplied
    }
}

impl ReplicaJournal {
    /// Submit an exact core-issued promise without waiting for the owner or disk.
    /// Only successful completion permits `ReplicaDriver::complete_promise`.
    /// Any action error fences the owner and closes every queued completion.
    pub fn persist_promise(
        &mut self,
        ticket: PromiseTicket,
    ) -> Result<JournalCompletion<PromiseTicket>, SubmitError> {
        self.command(commands::Gate::Settled, async move |state, done, _| {
            done.finish_or_wait(state.owner.persist_promise(ticket).await)
        })
    }

    fn begin_shutdown(&mut self) {
        self.read_capacity.close();
        self.execution.close();
    }
}

impl ReplicaJournal {
    pub(crate) fn validation_has_capacity(
        &self,
        buffer: &AppendBuffer,
        accepted: ozzy_replication::OpNumber,
    ) -> bool {
        let available = self.execution.control_capacity(accepted);
        // An exhausted overlay drains all intake so continuous APPEND traffic
        // cannot prevent the fully applied boundary needed by index refresh.
        if available == 0 {
            crate::profiling::event(crate::profiling::Event::ValidationIdentityWait);
            return false;
        }
        self.execution.validation_ready(buffer)
            && buffer
                .operations()
                .filter(|operation| operation.kind.has_operation_id())
                .count()
                <= available
    }

    /// Drain admitted commands without blocking the calling application thread.
    /// Safe to cancel and call again; admission remains closed once shutdown begins.
    pub async fn shutdown(&mut self) -> Result<(), JournalError> {
        self.begin_shutdown();
        if std::future::poll_fn(|cx| self.execution.poll_finished(cx)).await {
            Err(JournalError::Faulted)
        } else {
            Ok(())
        }
    }

    /// Observe terminal background failure even without an outstanding command.
    /// Canceling this wait neither closes admission nor cancels storage work.
    #[cfg(test)]
    pub(crate) async fn stopped(&mut self) -> JournalError {
        std::future::poll_fn(|cx| self.poll_stopped(cx)).await
    }

    /// Reevaluate completion guards when a suspended command returns its owner.
    pub(crate) async fn availability_changed(
        &mut self,
        available: bool,
    ) -> Result<(), JournalError> {
        std::future::poll_fn(|cx| {
            if let Poll::Ready(error) = self.poll_stopped(cx) {
                return Poll::Ready(Err(error));
            }
            if (self.available_command_slots() != 0) == available {
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        })
        .await
    }

    pub(crate) fn poll_stopped(&mut self, cx: &mut Context<'_>) -> Poll<JournalError> {
        self.execution.poll_finished(cx).map(|failed| {
            if failed {
                JournalError::Faulted
            } else {
                JournalError::Stopped
            }
        })
    }
}

impl Drop for ReplicaJournal {
    fn drop(&mut self) {
        self.begin_shutdown();
    }
}

/// What a partition's committed state and files ask of its retention turns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RetentionNeeds {
    /// The policy limits age or bytes.
    pub(crate) limited: bool,
    /// The record floor of a partition without a policy, once its owner
    /// trimmed it.
    pub(crate) trimmed: Option<ozzy_proto::Offset>,
    /// Segments beyond those that a leader fills.
    pub(crate) excess: u64,
    /// What record retention decides by, besides time.
    pub(crate) basis: RetentionBasis,
}

/// While this stays the same, only time changes what record retention finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionBasis {
    /// Generation of the manifest, which names the segments.
    pub(crate) manifest: u64,
    pub(crate) policy: ozzy_journal::operation::RetentionPolicy,
}

/// Bounded owner-local retention turn, using the mode's normal proposal path.
#[derive(Debug)]
pub struct RetentionTurn {
    /// Obsolete normal/election source released before checkpoint publication.
    pub released: Option<ozzy_replication::LogSource>,
    /// False means neither record nor identity retention needs periodic turns.
    pub enabled: bool,
    /// Confirmed identities physically released by this bounded turn.
    pub expired_identities: usize,
    /// Progress exposed another eligible step; continue after a foreground turn.
    pub more_work: bool,
    /// Retry-floor and trim operations awaiting ordinary confirmation.
    pub proposal: Option<ProposalBuffer>,
    /// How long no turn can find more than this one, which found nothing,
    /// while the basis stays. `None` if that is not known.
    pub rest: Option<(RetentionBasis, std::time::Duration)>,
}

impl ReplicaJournal {
    /// Expire confirmed identities between foreground turns. Unlike a
    /// retention turn, this waits for no settled accepted or committed work.
    pub fn retain_identities(
        &mut self,
        ticket: ozzy_replication::driver::ValidationTicket,
        leader: bool,
    ) -> Result<JournalCompletion<IdentityRetention>, SubmitError> {
        self.command(commands::Gate::Free, async move |state, done, time| {
            done.finish_read(
                state
                    .owner
                    .retain_identities_turn(ticket, leader, time.monotonic),
            )
        })
    }

    /// Pick due held records and build their `Release`, or carry held
    /// records forward toward the retention target. The source reads run
    /// beside writes; the proposal goes through ordinary validation.
    pub fn release_turn(
        &mut self,
        ticket: ozzy_replication::driver::ValidationTicket,
    ) -> Result<(JournalCompletion<ReleaseTurn>, MemoryWait), SubmitError> {
        let memory = MemoryWait::default();
        let told = memory.clone();
        let step = self.command(commands::Gate::Free, async move |state, done, time| {
            let step = state.owner.prepare_release(ticket, time.decision()).await;
            shard::work::detach_step(step.map(|step| step.telling(told)), done)
        })?;
        Ok((step, memory))
    }

    /// Load the next sealed held rows beside writes, on the leader or a
    /// follower, once few are loaded.
    pub fn load_held(
        &mut self,
        ticket: ozzy_replication::driver::ValidationTicket,
    ) -> Result<JournalCompletion<ReleaseTurn>, SubmitError> {
        self.command(commands::Gate::Free, async move |state, done, _| {
            shard::work::detach_step(state.owner.prepare_held_load(ticket), done)
        })
    }

    /// Whether the copy wants a held-row load. `false` while the owner runs
    /// a command.
    pub(crate) fn held_load_wanted(&self) -> bool {
        self.execution.held_load_wanted()
    }

    /// What decides when retention turns are due. `None` before the
    /// partition exists, and while the owner runs a command.
    pub(crate) fn retention_needs(&self) -> Option<RetentionNeeds> {
        self.execution.retention_needs()
    }

    /// Time until the earliest committed held record is due, by the journal
    /// clock, or zero while a carry is pending. `None` while nothing is held
    /// or the owner runs a command.
    pub(crate) fn release_wait(&self) -> Option<std::time::Duration> {
        self.execution
            .release_wait()
            .map(std::time::Duration::from_millis)
    }

    /// Plan one sealed segment or retire a previously confirmed prefix.
    pub fn retention_turn(
        &mut self,
        ticket: ozzy_replication::driver::ValidationTicket,
        seed: ozzy_proto::OperationId,
        leader: bool,
    ) -> Result<JournalCompletion<RetentionTurn>, SubmitError> {
        self.command(commands::Gate::Settled, async move |state, done, time| {
            let turn = state.owner.retention_turn(ticket, time, seed, leader);
            done.finish_read(Box::pin(turn).await)
        })
    }
}
