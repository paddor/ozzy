//! Nonvoting full-WAL recovery on a shared application shard.

use crate::replica_actor::HistoryReason;
mod deadline;
mod receive;
mod requests;
mod scheduled;
pub use scheduled::ScheduledRecovery;

use super::fetching::{CheckpointFetch, Repeated};
use super::seat::Seat;
use super::{
    ActorConfig, ActorError, ActorIds, ActorStatus, AppendBuffer, CheckpointWait, Duration, NodeId,
    Prefix, ReplicaActor, Scope, SharedStatus,
};
use crate::replica_journal::{
    JournalCompletion, JournalError, OwnedRecoveryGenerations, PublishedRecovery, ReceivedChunk,
    RecoveryPlan, RecoveryStartup, ShardRecoveringJournal,
};
use ozzy_replication::recovery::{Recovery, RecoveryError, RecoveryTicket};
use ozzy_replication::wire::{FetchOps, RecoveryRequest};
use std::cell::Cell;

/// Recovery request pacing, independent of normal PREPARE/receipt timers.
#[derive(Debug, Clone, Copy)]
pub struct RecoveryTiming {
    /// Initial retry interval for one unanswered metadata or chunk request.
    pub initial: Duration,
    /// Exponential retry ceiling. Completed chunks reset their own backoff.
    pub maximum: Duration,
    /// Abandon the attempt when the donors bring it no further for this long.
    /// Time in which the copy's own storage works does not count.
    pub stalled: Duration,
}

impl Default for RecoveryTiming {
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(100),
            maximum: Duration::from_secs(1),
            stalled: Duration::from_secs(10),
        }
    }
}

impl RecoveryTiming {
    /// Retries back off from a nonzero start and give up only after their
    /// ceiling.
    fn validate(self) -> Result<Self, ActorError> {
        if self.initial.is_zero() || self.maximum < self.initial || self.stalled <= self.maximum {
            return Err(ActorError::Limits);
        }
        Ok(self)
    }
}

#[derive(Debug)]
enum Pending {
    Checkpoint(JournalCompletion<crate::replica_journal::CheckpointProgress>),
    Begin(JournalCompletion<RecoveryPlan>),
    Chunk(JournalCompletion<ReceivedChunk>),
    Finish(JournalCompletion<PublishedRecovery>),
    Abort(JournalCompletion<RecoveryTicket>),
}

#[derive(Debug)]
enum Completed {
    Checkpoint(crate::replica_journal::CheckpointProgress),
    Begin(RecoveryPlan),
    Chunk(Box<ReceivedChunk>),
    Finish(Box<PublishedRecovery>),
    Abort,
    /// The journal cannot do it now, or ever, and kept nothing of it.
    Refused(CheckpointWait),
}

impl Completed {
    fn refused(error: JournalError) -> Result<Self, ActorError> {
        match error {
            JournalError::WouldBlock => Ok(Self::Refused(CheckpointWait::Memory)),
            JournalError::NoRoom(_) => Ok(Self::Refused(CheckpointWait::Room)),
            JournalError::UnfitCheckpoint(_) => Ok(Self::Refused(CheckpointWait::Unfit)),
            error => Err(error.into()),
        }
    }
}

impl Pending {
    async fn wait(&mut self) -> Result<Completed, ActorError> {
        Ok(match self {
            Self::Checkpoint(future) => match future.await {
                Ok(progress) => Completed::Checkpoint(progress),
                Err(error) => Completed::refused(error)?,
            },
            Self::Begin(future) => match future.await {
                Ok(plan) => Completed::Begin(plan),
                Err(error) => Completed::refused(error)?,
            },
            Self::Chunk(future) => match future.await {
                Ok(chunk) => Completed::Chunk(Box::new(chunk)),
                Err(error) => Completed::refused(error)?,
            },
            Self::Finish(future) => match future.await {
                Ok(published) => Completed::Finish(Box::new(published)),
                Err(error) => Completed::refused(error)?,
            },
            Self::Abort(future) => {
                future.await?;
                Completed::Abort
            }
        })
    }
}

#[expect(
    clippy::large_enum_variant,
    reason = "one bounded publication per cold recovery attempt"
)]
#[derive(Debug)]
enum Outcome {
    Published(PublishedRecovery),
    Restart,
}

enum Transition {
    Retry(Box<RecoveryActor>),
    Normal(Box<ReplicaActor>),
}

/// Explicit replacement-voter role. Owns no normal core or producer admission.
///
/// Peers must opt into `ReplicaActor::enable_recovery` and use independently
/// authenticated bindings. The caller explicitly creates/opens the replacement;
/// this actor never formats a missing path or overwrites an existing voter.
#[derive(Debug)]
pub struct RecoveryActor {
    seat: Seat,
    config: ActorConfig,
    timing: RecoveryTiming,
    journal: ShardRecoveringJournal,
    ids: ActorIds,
    recovery: Recovery,
    /// The latest view heard of. Donors answer only requests of their view.
    scope: Scope,
    /// Who showed `scope`, if it is not the configured one. The next attempt
    /// starts with it.
    observed: Option<(NodeId, Scope)>,
    /// The question to each donor what it has, by voter slot.
    requests: [Repeated<RecoveryRequest>; 3],
    /// The view of each donor's last answer.
    replies: [Option<u64>; 3],
    /// The attempt, which the journal begins when it has memory for it.
    ticket: Option<Repeated<RecoveryTicket>>,
    /// How much of the donor's log the journal staged. `None` until it began
    /// the attempt.
    staged: Option<Prefix>,
    /// Whether all history comes from a donor, or only what is damaged here.
    plan: RecoveryPlan,
    fetch: Option<Repeated<FetchOps>>,
    /// The checkpoint the ticket names, until the journal has all of it.
    checkpoint: Option<CheckpointFetch>,
    pending: Option<Pending>,
    /// The attempt ends as soon as the journal gave up what it staged. The
    /// next one has a fresh nonce and writer.
    abandoning: bool,
    /// The next attempt fetches all history, as no donor had the damaged part.
    full_retry: bool,
    /// The last progress. An attempt whose history does not fit ends then.
    progress_at: Duration,
    buffer: Option<AppendBuffer>,
    link: super::link::Link,
    status: SharedStatus,
}

impl RecoveryActor {
    /// Reserve bounded transfer resources and generate a fresh recovery nonce.
    /// The actor's transfer bounds must fit the worker's leased arena.
    pub fn new(
        journal: ShardRecoveringJournal,
        startup: RecoveryStartup,
        config: ActorConfig,
        timing: RecoveryTiming,
    ) -> Result<Self, ActorError> {
        Self::new_with_ids(journal, startup, config, timing, ActorIds::random())
    }

    /// Use explicit IDs for recovery attempts, requests, and later journal
    /// generations. Retry and normal handoff retain this same source.
    pub fn new_with_ids(
        journal: ShardRecoveringJournal,
        startup: RecoveryStartup,
        config: ActorConfig,
        timing: RecoveryTiming,
        mut ids: ActorIds,
    ) -> Result<Self, ActorError> {
        let timing = timing.validate()?;
        let configuration = startup.configuration();
        let local = startup.local();
        let scope = configuration.scope();
        let buffer = journal.lease_append_buffer()?;
        let buffer =
            super::construct::checked_arena(buffer, startup.generation(), config.transfer)?;
        let wire_limits = config.wire_limits()?;
        let nonce = ids.request()?;
        let newcomer = startup.newcomer();
        let recovery = startup.into_recovery(nonce, config.transfer)?;
        let link = super::link::Link::new(configuration, local, &config, None, wire_limits)?;
        let status = SharedStatus::new(Cell::new(ActorStatus::initial(scope)));
        let requests = [ids.request()?, ids.request()?, ids.request()?].map(|request_id| {
            let request = RecoveryRequest {
                scope,
                request_id,
                nonce,
                nonvoting: true,
                newcomer,
            };
            Repeated::new(request, timing)
        });
        Ok(Self {
            seat: Seat::new(configuration, local),
            config,
            timing,
            journal,
            ids,
            recovery,
            scope,
            observed: None,
            requests,
            replies: [None; 3],
            ticket: None,
            staged: None,
            plan: RecoveryPlan::Full,
            fetch: None,
            checkpoint: None,
            pending: None,
            abandoning: false,
            full_retry: false,
            progress_at: Duration::ZERO,
            buffer: Some(buffer),
            link,
            status,
        })
    }

    /// Latest observation. No observation grants authority; normal and ready
    /// stay absent throughout transfer.
    pub fn status(&self) -> ActorStatus {
        self.status.get()
    }

    // The OMQ loop and controlled event driver use exactly the same lifecycle.
    // Owning self keeps cancellation from leaving a resumable half-handoff.
    async fn transition(mut self, outcome: Outcome) -> Result<Transition, ActorError> {
        let journal = self.journal;
        self.buffer = None;
        match outcome {
            Outcome::Published(publication) => {
                let generation = self.ids.generation()?;
                let (journal, startup) = journal
                    .adopt(&mut self.recovery, publication, self.abandoning, generation)
                    .await?;
                let mut actor =
                    ReplicaActor::new_with_ids(journal, startup, self.config, self.ids)?;
                actor.enable_recovery();
                actor.status = self.status;
                Ok(Transition::Normal(Box::new(actor)))
            }
            Outcome::Restart => {
                let generations = OwnedRecoveryGenerations {
                    attempt: self.ids.generation()?,
                    temporary: self.ids.generation()?,
                };
                let (journal, mut startup) = journal.restart(self.full_retry, generations).await?;
                if let Some(view) = self.recovery.expansion() {
                    startup.join_expansion(view);
                }
                let mut next =
                    Self::new_with_ids(journal, startup, self.config, self.timing, self.ids)?;
                if let Some((from, scope)) = self.observed {
                    next.observe(from, scope)?;
                }
                next.status = self.status;
                Ok(Transition::Retry(Box::new(next)))
            }
        }
    }

    async fn shutdown(mut self) -> Result<(), ActorError> {
        self.publish(false);
        self.buffer = None;
        self.journal.shutdown().await?;
        Ok(())
    }

    fn publish(&self, running: bool) {
        let next = ActorStatus {
            scope: self.scope,
            normal: None,
            disk_pending: self.pending.is_some(),
            behind: None,
            checkpoint_wait: self.status.get().checkpoint_wait,
            application_ready: false,
            running,
        };
        let mut next = next;
        // Recovery requests may start with a lower view hint. Routing must
        // keep its last observed fence while this copy remains nonvoting.
        let old = self.status.get();
        if old.scope.view > next.scope.view {
            next.scope = old.scope;
        }
        self.status.set(next);
    }

    fn observe(&mut self, from: NodeId, scope: Scope) -> Result<(), ActorError> {
        self.recovery.observe_view(from, scope)?;
        if scope.view > self.scope.view {
            self.scope = scope;
            self.observed = Some((from, scope));
            for request in &mut self.requests {
                let moved = RecoveryRequest {
                    scope,
                    ..request.request()
                };
                *request = Repeated::new(moved, self.timing);
            }
            if self
                .ticket
                .is_some_and(|ticket| ticket.request().scope().view < scope.view)
            {
                self.abandoning = true;
                self.fetch = None;
            }
        }
        Ok(())
    }

    fn advance(&mut self, now: Duration) -> Result<Option<Outcome>, ActorError> {
        // An attempt waits for its donors. Its own storage may take any time:
        // another attempt would find the same disk.
        if self.pending.is_some() {
            return Ok(None);
        }
        if now.saturating_sub(self.progress_at) >= self.timing.stalled {
            self.abandoning = true;
            self.fetch = None;
            // A damaged sealed range can belong to an abandoned, uncommitted
            // branch that the current donor cannot serve. Retry the existing
            // full recovery protocol with fresh authority, never loop forever
            // insisting on that old range.
            self.full_retry |= matches!(self.plan, RecoveryPlan::Repair(_));
        }
        if self.abandoning {
            // The device gets back what the attempt staged before any pause.
            if let Some(ticket) = self.ticket.filter(|_| self.staged.is_some()) {
                let ticket = ticket.request();
                self.pending = Some(Pending::Abort(self.journal.abort_recovery(ticket)?));
                return Ok(None);
            }
            return Ok((now >= self.progress_at).then_some(Outcome::Restart));
        }
        if self.ticket.is_none() {
            match self.recovery.begin_transfer() {
                Ok(ticket) => {
                    self.ticket = Some(Repeated::new(ticket, self.timing));
                    self.checkpoint = ticket.checkpoint().map(|anchor| {
                        CheckpointFetch::new(
                            ticket.scope(),
                            ticket.nonce(),
                            ticket.source(),
                            anchor,
                            self.config.transfer.max_body_bytes,
                        )
                    });
                }
                Err(RecoveryError::QuorumMissing | RecoveryError::PrimaryMissing) => {}
                Err(error) => return Err(error.into()),
            }
        }
        match (&mut self.ticket, self.staged) {
            (None, _) => self.request_quorum(now)?,
            (Some(ticket), None) => {
                if let Some(ticket) = ticket.due(now, self.timing) {
                    self.pending = Some(Pending::Begin(
                        self.journal
                            .begin_recovery(ticket, self.config.installation)?,
                    ));
                }
            }
            (Some(ticket), Some(staged)) => {
                let ticket = ticket.request();
                self.transfer(&ticket, staged, now)?;
            }
        }
        Ok(None)
    }

    /// Take in what the journal finished. Returns how the attempt ended, if it
    /// did. Everything but giving up what was staged counts as progress.
    fn complete(
        &mut self,
        completed: Completed,
        now: Duration,
    ) -> Result<Option<Outcome>, ActorError> {
        let pause_ends = std::mem::replace(&mut self.progress_at, now);
        match completed {
            Completed::Checkpoint(progress) => {
                let missing = || ActorError::history(HistoryReason::Recovery);
                let ticket = self.ticket.ok_or_else(missing)?.request();
                if let Some(checkpoint) = &mut self.checkpoint {
                    checkpoint.stored(progress.through);
                }
                if !self.abandoning
                    && let Some(revision) = progress.revision
                {
                    let anchor = ticket.checkpoint().ok_or_else(missing)?;
                    self.recovery
                        .complete_checkpoint(ticket, anchor, revision)?;
                    self.checkpoint = None;
                    super::status::wait_for(&self.status, None);
                }
            }
            Completed::Begin(plan) => {
                self.plan = plan;
                let retained = self
                    .ticket
                    .and_then(|ticket| ticket.request().checkpoint())
                    .map_or(Prefix::GENESIS, |anchor| anchor.predecessor);
                self.staged = Some(plan.predecessor(retained));
                if self.checkpoint.is_none() {
                    super::status::wait_for(&self.status, None);
                }
            }
            Completed::Chunk(chunk) => {
                let chunk = *chunk;
                if !self.abandoning && self.plan == RecoveryPlan::Full {
                    self.recovery
                        .validate_chunk(chunk.ticket(), chunk.prepared())?;
                }
                self.plan = chunk.plan();
                if self.plan == RecoveryPlan::RetryFull {
                    self.abandoning = true;
                    self.full_retry = true;
                }
                self.staged = Some(self.plan.predecessor(chunk.end()));
                let mut buffer = chunk.into_buffer();
                buffer.clear();
                self.buffer = Some(buffer);
            }
            Completed::Finish(publication) => return Ok(Some(Outcome::Published(*publication))),
            Completed::Abort => {
                self.staged = None;
                self.progress_at = pause_ends;
                return Ok((now >= pause_ends).then_some(Outcome::Restart));
            }
            Completed::Refused(wait) => {
                super::status::wait_for(&self.status, Some(wait));
                if let Some(pause) = pause(wait, self.timing.stalled, self.scope.group_id) {
                    self.abandoning = true;
                    self.progress_at = now.saturating_add(pause);
                }
            }
        }
        Ok(None)
    }
}

/// How long a copy of `group` keeps still before its next attempt, for lack of
/// what `wait` names. Without memory this attempt goes on: the ticket or the
/// range is due again after its wait.
fn pause(wait: CheckpointWait, stalled: Duration, group: ozzy_proto::GroupId) -> Option<Duration> {
    match wait {
        CheckpointWait::Memory => None,
        CheckpointWait::Room => Some(super::status::apart(stalled, group)),
        CheckpointWait::Unfit => Some(stalled.saturating_mul(8)),
    }
}
