//! Recovery storage behind the nonvoting recovery actor: serial commands that
//! the actor polls.

use crate::replica_journal::ClockReading;
use crate::replica_journal::read::capacity::ReadCapacity;
use crate::replica_journal::{
    AppendBuffer, InstallationConfig, JournalCompletion, JournalError, JournalStartup, OwnedConfig,
    OwnedRecoveringJournal, OwnedRecoveryGenerations, OwnedRecoveryOpen, PublishedRecovery,
    ReceivedChunk, RecoveryPlan, RecoveryStartup, Rejected, ReplicaJournal, ShardJournalConfig,
    SubmitError,
};
use futures::{FutureExt, future::LocalBoxFuture};
use ozzy_replication::{
    JournalGeneration,
    recovery::{Recovery, RecoveryTicket},
};
use std::{
    rc::Rc,
    task::{Context, Poll},
};

#[expect(
    clippy::struct_excessive_bools,
    reason = "recovery retention and independent shutdown observations"
)]
pub(in crate::replica_journal) struct Execution {
    running: Option<LocalBoxFuture<'static, (Box<OwnedRecoveringJournal>, bool)>>,
    pub(in crate::replica_journal) retain: bool,
    pub(in crate::replica_journal) owner: Option<Box<OwnedRecoveringJournal>>,
    failed: bool,
    closing: bool,
    finished: bool,
    shutdown: Option<LocalBoxFuture<'static, Result<(), JournalError>>>,
    poller: crate::replica_journal::execution::PollWaker,
}
impl std::fmt::Debug for Execution {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardRecoveryOwner")
            .field("running", &self.running.is_some())
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}
impl Execution {
    pub(in crate::replica_journal) fn available(&self) -> usize {
        usize::from(!self.is_closed() && self.owner.is_some())
    }
    pub(in crate::replica_journal) fn is_closed(&self) -> bool {
        self.failed || self.closing || self.finished
    }
    pub(in crate::replica_journal) fn close(&mut self) {
        self.closing = true;
    }
    /// Take the owner for one transfer command when it is idle.
    pub(in crate::replica_journal) fn admit(&mut self) -> Option<Admitted<'_>> {
        if self.is_closed() {
            return None;
        }
        let owner = self.owner.take()?;
        Some(Admitted {
            execution: self,
            owner,
        })
    }
    fn poll_work(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if let Some(running) = &mut self.running {
            let (owner, failed) = std::task::ready!(running.as_mut().poll(cx));
            self.running = None;
            self.owner = Some(owner);
            self.failed |= failed;
        }
        Poll::Ready(())
    }
    pub(in crate::replica_journal) fn poll_finished(&mut self, cx: &mut Context<'_>) -> Poll<bool> {
        self.poller.observe(cx);
        if self.finished {
            return Poll::Ready(self.failed);
        }
        std::task::ready!(self.poll_work(cx));
        if !self.is_closed() {
            return Poll::Pending;
        }
        if self.retain && !self.failed {
            self.finished = true;
            return Poll::Ready(false);
        }
        if self.shutdown.is_none()
            && let Some(owner) = self.owner.take()
        {
            self.shutdown = Some(async move { owner.shutdown().await }.boxed_local());
        }
        // A command holding the owner returned it before the journal closed.
        if let Some(shutdown) = &mut self.shutdown {
            self.failed |= std::task::ready!(shutdown.as_mut().poll(cx)).is_err();
        }
        self.shutdown = None;
        self.finished = true;
        Poll::Ready(self.failed)
    }
}

/// The recovery owner taken for one admitted transfer command.
pub(in crate::replica_journal) struct Admitted<'a> {
    execution: &'a mut Execution,
    owner: Box<OwnedRecoveringJournal>,
}

impl Admitted<'_> {
    /// Run `work` on the owner. It returns whether it fenced the owner.
    pub(in crate::replica_journal) fn start<I: 'static>(
        self,
        input: I,
        work: impl AsyncFnOnce(&mut OwnedRecoveringJournal, I) -> bool + 'static,
    ) {
        let Self {
            execution,
            mut owner,
        } = self;
        execution.running = Some(
            async move {
                let failed = work(&mut owner, input).await || owner.is_faulted();
                (owner, failed)
            }
            .boxed_local(),
        );
        let waker = execution.poller.waker();
        let _ = execution.poll_work(&mut Context::from_waker(&waker));
    }
}

/// Recovery-only command handle whose execution stays inside its actor. Retry
/// and adoption retain the same shared backend and injected timestamp source.
pub struct ShardRecoveringJournal {
    journal: ReplicaJournal,
    config: OwnedConfig,
    io: ozzy_io::Local,
    memory: Option<crate::memory::Owner>,
    scheduler: ShardJournalConfig,
    timestamp: Rc<dyn Fn() -> ClockReading>,
}

impl std::fmt::Debug for ShardRecoveringJournal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardRecoveringJournal")
            .field("journal", &self.journal)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl ShardRecoveringJournal {
    /// Consume a freshly opened nonvoting owner. Outstanding transfer attempts
    /// must finish on their original owner; they cannot change execution mode.
    pub fn from_owned<T: Into<ClockReading>>(
        owner: OwnedRecoveringJournal,
        scheduler: ShardJournalConfig,
        timestamp: impl Fn() -> T + 'static,
    ) -> Result<Self, JournalError> {
        Self::build(owner, scheduler, Rc::new(move || timestamp().into()))
    }

    fn build(
        owner: OwnedRecoveringJournal,
        scheduler: ShardJournalConfig,
        timestamp: Rc<dyn Fn() -> ClockReading>,
    ) -> Result<Self, JournalError> {
        if scheduler.commands < 2
            || scheduler.commands > 65536
            || scheduler.write_depth == 0
            || scheduler.write_depth > 64
            || scheduler.turn_steps == 0
            || scheduler.turn_steps > 1024
            || scheduler.roll_probes == 0
        {
            return Err(JournalError::Configuration);
        }
        let (config, io, arenas) = owner.shard_parts()?;
        let memory = owner.arenas.memory().cloned();
        let journal = ReplicaJournal {
            backlog: config.writeback,
            unapplied: config.deduplication.map_or(
                config.recovery.accepted_transitions,
                |limits| {
                    limits
                        .pending_operations
                        .min(config.recovery.accepted_transitions)
                },
            ),
            dedup_window_millis: config.deduplication.map(|limits| limits.window_millis),
            slots: crate::replica_journal::commands::CommandSlots::new(scheduler.commands),
            read_capacity: ReadCapacity::none(),
            arenas,
            append_memory: memory.as_ref().map(crate::memory::Owner::allocator),
            operations: config.limits.operations,
            io: io.clone(),
            execution: crate::replica_journal::execution::Execution::Recovery(Execution {
                running: None,
                retain: false,
                owner: Some(Box::new(owner)),
                failed: false,
                closing: false,
                finished: false,
                shutdown: None,
                poller: crate::replica_journal::execution::PollWaker::new(),
            }),
        };
        Ok(Self {
            journal,
            config,
            io,
            memory,
            scheduler,
            timestamp,
        })
    }

    async fn take_owner(&mut self) -> Result<OwnedRecoveringJournal, JournalError> {
        self.journal
            .execution
            .recovery()
            .ok_or(JournalError::Faulted)?
            .retain = true;
        self.journal.shutdown().await?;
        self.journal
            .execution
            .recovery()
            .and_then(|execution| execution.owner.take())
            .map(|owner| *owner)
            .ok_or(JournalError::Faulted)
    }
}

/// Bounded nonvoting storage. Only publication adoption may produce a normal
/// journal, and that journal still requires election/activation.
impl ShardRecoveringJournal {
    /// Lease a bounded transfer arena from this exact incarnation.
    pub fn lease_append_buffer(&self) -> Result<AppendBuffer, SubmitError> {
        self.journal.lease_append_buffer()
    }
    /// Queue one authorized transfer attempt. It completes with `WouldBlock`
    /// when there is no memory for it now: nothing changed, queue it again.
    /// After `NoRoom`, from this or a later step, only an abort is left.
    pub fn begin_recovery(
        &mut self,
        ticket: RecoveryTicket,
        config: InstallationConfig,
    ) -> Result<JournalCompletion<RecoveryPlan>, SubmitError> {
        self.journal.receive(async move |owner, done| {
            done.finish_or_wait(owner.begin_recovery(ticket, config).await)
        })
    }
    /// Queue a correlated bounded chunk, retaining its arena on backpressure.
    #[expect(
        clippy::result_large_err,
        reason = "return bounded transfer arena intact"
    )]
    pub fn receive_chunk(
        &mut self,
        ticket: RecoveryTicket,
        buffer: AppendBuffer,
    ) -> Result<JournalCompletion<ReceivedChunk>, Rejected<AppendBuffer>> {
        self.journal
            .submit_receive(buffer, async move |owner, (buffer, done)| {
                done.finish_or_wait(owner.receive_chunk(ticket, buffer).await)
            })
    }
    /// Copy and validate a bounded checkpoint range on the nonvoting owner.
    /// It completes with `WouldBlock` when there is no memory for the image
    /// now: nothing changed, bring the range again.
    pub fn receive_checkpoint(
        &mut self,
        ticket: RecoveryTicket,
        offset: u64,
        bytes: bytes::Bytes,
    ) -> Result<JournalCompletion<crate::replica_journal::CheckpointProgress>, SubmitError> {
        // Release transport backing before dequeue capacity can be reused.
        // Cooperative validation may retain this command across many turns.
        let bytes = if let Some(memory) = &self.memory {
            let mut copy = memory
                .try_lease(bytes.len())
                .map_err(|_| SubmitError::Full)?;
            copy.copy_from_slice(&bytes);
            copy.freeze()
        } else {
            bytes
        };
        self.journal.receive(async move |owner, done| {
            done.finish_or_wait(owner.receive_checkpoint(ticket, offset, &bytes).await)
        })
    }
    /// Validate and publish the complete selected history.
    pub fn finish_recovery(
        &mut self,
        ticket: RecoveryTicket,
    ) -> Result<JournalCompletion<PublishedRecovery>, SubmitError> {
        self.journal.receive(async move |owner, done| {
            done.finish_or_wait(Box::pin(owner.finish_recovery(ticket)).await)
        })
    }
    /// Remove only this attempt's unpublished staging.
    pub fn abort_recovery(
        &mut self,
        ticket: RecoveryTicket,
    ) -> Result<JournalCompletion<RecoveryTicket>, SubmitError> {
        self.journal
            .receive(async move |owner, done| done.finish(owner.abort_recovery(ticket).await))
    }
    /// Poll execution beside transport/timers. No blocking file work is allowed.
    pub fn poll_stopped(&mut self, cx: &mut Context<'_>) -> Poll<JournalError> {
        self.journal.poll_stopped(cx)
    }
    /// Close admission and drain. Canceling this wait retains execution state.
    pub async fn shutdown(&mut self) -> Result<(), JournalError> {
        self.journal.shutdown().await
    }
    /// Reopen a marker-backed attempt with new identities on the same backend.
    pub async fn restart(
        mut self,
        full: bool,
        generations: OwnedRecoveryGenerations,
    ) -> Result<(Self, RecoveryStartup), JournalError> {
        let lacked = (self.journal.execution.recovery())
            .and_then(|execution| execution.owner.as_ref())
            .and_then(|owner| owner.lacked);
        self.journal.shutdown().await?;
        let mode = if full {
            OwnedRecoveryOpen::ResumeFull
        } else {
            OwnedRecoveryOpen::Resume
        };
        let (mut owner, startup) =
            OwnedRecoveringJournal::start(self.config, self.io, generations, mode).await?;
        owner.lacked = lacked;
        if let Some(memory) = self.memory {
            owner.bind_append_source(memory)?;
        }
        Ok((Self::build(owner, self.scheduler, self.timestamp)?, startup))
    }
    /// Adopt exact publication or, after newer authority, reopen intact without
    /// completing the stale recovery core. Never return same-view voting state.
    pub async fn adopt(
        mut self,
        recovery: &mut Recovery,
        publication: PublishedRecovery,
        abandoned: bool,
        generation: JournalGeneration,
    ) -> Result<(ReplicaJournal, JournalStartup), JournalError> {
        let owner = self.take_owner().await?;
        let (owner, startup) = if abandoned {
            Box::pin(owner.reopen_publication(&publication, generation)).await?
        } else {
            owner
                .into_journal(recovery, publication, generation)
                .await?
        };
        let timestamp = self.timestamp;
        Ok((
            owner.into_shard_journal(self.scheduler, move || timestamp())?,
            startup,
        ))
    }
}
