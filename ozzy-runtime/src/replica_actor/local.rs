//! Single-broker scheduling over the shared shard-owned journal executor.
//! Transport and shared broker dispatch remain outside partition authority.

mod progress;
use super::release_turns::Releases;
use super::retention_turns::{RetentionDue, RetentionStep};
use super::{
    ActorError, ProposalOutcome, ProposalSubmitter,
    ingress::{Ingress, NextProposal, ProposalWait, Proposals, Reply, Submission},
    io::PendingSync,
};
use crate::replica_journal::{
    AdmittedAppend, AppendBuffer, JournalCompletion, OwnedJournal, ProposalBuffer,
    ProposalValidation, ReplicaJournal, ShardJournalConfig, SubmitError, ValidatedAppend,
};
use ozzy_replication::{
    Prefix, WriteTicket,
    driver::ValidationTicket,
    local::{Driver, Snapshot},
};
use std::{
    collections::VecDeque,
    task::{Context, Poll},
    time::Instant,
};

/// Per-actor scheduling bounds. Device workers and admission remain shared.
#[derive(Debug, Clone, Copy)]
pub struct LocalActorConfig {
    /// Time between bounded retention turns, at most a second while a policy
    /// limits age or bytes. Absent for none.
    pub retention_interval: Option<std::time::Duration>,
    /// Bounded commands and physical write progress on this shard.
    pub journal: ShardJournalConfig,
    /// Startup-registered submission lanes sharing one request budget.
    pub proposal_lanes: usize,
    /// Outstanding proposals through reply publication. Arenas stay charged
    /// separately until their final owner releases them.
    pub proposal_capacity: usize,
    /// Ready actor steps before yielding to other partition actors.
    pub turn_steps: usize,
    /// Publish `DURABLE` once no write is in flight and none completed for this
    /// long. Half a window of unpublished writes, due retention, or close
    /// publishes sooner. Zero publishes as soon as no write is in flight.
    pub evidence_quiet: std::time::Duration,
}

impl Default for LocalActorConfig {
    fn default() -> Self {
        Self {
            retention_interval: None,
            journal: ShardJournalConfig::default(),
            proposal_lanes: 1,
            proposal_capacity: 64,
            turn_steps: 16,
            evidence_quiet: std::time::Duration::ZERO,
        }
    }
}

#[derive(Debug)]
enum Pending {
    Ready(Box<(WriteTicket, ValidatedAppend)>),
    Propose(JournalCompletion<ProposalValidation>),
    Admit(JournalCompletion<AdmittedAppend>),
    Apply(JournalCompletion<ValidationTicket>),
    Retention(JournalCompletion<crate::replica_journal::RetentionTurn>),
    IdentityRetention(JournalCompletion<crate::replica_journal::IdentityRetention>),
}

#[derive(Debug)]
struct Live {
    through: Prefix,
    reply: Reply,
    buffer: Option<AppendBuffer>,
}

/// Start times of the profiled stages in flight, set only while profiling.
#[derive(Debug, Default)]
struct StageStarts {
    propose: Option<Instant>,
    admit: Option<Instant>,
    apply: Option<Instant>,
    sync: Option<Instant>,
    sync_install: Option<Instant>,
}

/// Writes in flight and the durable evidence that follows them.
#[derive(Debug)]
struct Durability {
    /// Writes in flight, oldest first, with when each started.
    writes: VecDeque<(JournalCompletion<WriteTicket>, Option<Instant>)>,
    /// The durable evidence barrier or install sync in flight.
    sync: Option<PendingSync>,
    /// Durable prefix the last durable evidence publication captured.
    evidence_through: ozzy_replication::OpNumber,
    /// When the last write completed.
    last_persisted: Option<std::time::Duration>,
}

impl Durability {
    /// No write or sync is in flight.
    fn idle(&self) -> bool {
        self.writes.is_empty() && self.sync.is_none()
    }
}

/// One local-durable partition actor. It polls storage futures on its application
/// shard and creates no thread or task. Callers poll actors independently so one
/// partition's pending I/O never blocks another. Intake is count/byte bounded.
#[derive(Debug)]
pub struct LocalActor {
    journal: ReplicaJournal,
    /// Time of the current round, which the caller gives.
    now: std::time::Duration,
    retention: RetentionDue,
    releases: Releases,
    /// A maintenance step just finished; the next command goes to writers.
    foreground_turn_due: bool,
    driver: Driver,
    config: LocalActorConfig,
    ingress: Ingress,
    submitters: Vec<ProposalSubmitter>,
    proposals: Proposals,
    /// Admitted proposals that wait for their reply, in log order.
    live: VecDeque<Live>,
    /// The one command that uses the journal as a whole.
    pending: Option<Pending>,
    /// Writes and their sync, which go on beside it.
    durability: Durability,
    /// When each profiled stage in flight started.
    started: StageStarts,
    closing: bool,
    faulted: bool,
}

impl LocalActor {
    pub(super) fn read_access(&mut self) -> (Option<ValidationTicket>, &mut ReplicaJournal) {
        let ticket = (!self.closing && !self.faulted)
            .then(|| self.driver.begin_validation().ok())
            .flatten();
        (ticket, &mut self.journal)
    }

    /// The journal, for diagnostics.
    pub(crate) fn journal(&self) -> &crate::replica_journal::ReplicaJournal {
        &self.journal
    }

    /// Immutable partition group. This observation grants no write authority.
    pub fn group(&self) -> ozzy_proto::GroupId {
        self.driver.configuration().scope().group_id
    }

    /// Current local routing observation. This establishes no confirmation.
    pub fn authority_hint(&self) -> ozzy_proto::nack::AuthorityHint {
        let configuration = self.driver.configuration();
        let scope = configuration.scope();
        ozzy_proto::nack::AuthorityHint {
            authority: super::response::authority(scope),
            primary: configuration.broker(),
        }
    }

    pub(super) fn route_state(
        &self,
        partition: ozzy_proto::PartitionIncarnation,
    ) -> ozzy_proto::directory::RouteState {
        let hint = self.authority_hint();
        ozzy_proto::directory::RouteState {
            group: hint.authority.group_id,
            config_epoch: hint.authority.config_epoch,
            partition,
            members: [hint.primary].into(),
            view: 0,
            leader: (!self.closing && !self.faulted).then_some(hint.primary),
        }
    }

    pub(super) fn observe_route(&self, route: &mut ozzy_proto::directory::RouteState) -> bool {
        let hint = self.authority_hint();
        if route.group != hint.authority.group_id
            || route.config_epoch != hint.authority.config_epoch
            || route.members.as_ref() != [hint.primary]
        {
            return false;
        }
        route.view = 0;
        route.leader = (!self.closing && !self.faulted).then_some(hint.primary);
        true
    }

    /// Take matching local storage and driver authority after format/recovery.
    /// The timestamp source is injected; simulations need no wall-clock input.
    pub fn new<T: Into<crate::replica_journal::ClockReading>>(
        owner: OwnedJournal,
        driver: Driver,
        mut config: LocalActorConfig,
        timestamp: impl Fn() -> T + 'static,
    ) -> Result<Self, ActorError> {
        owner.check_local_driver(&driver)?;
        if config
            .retention_interval
            .is_some_and(|interval| interval.is_zero())
            || config.proposal_lanes == 0
            || config.proposal_lanes > 65536
            || config.proposal_capacity == 0
            || config.proposal_capacity > 65536
            || config.turn_steps == 0
            || config.turn_steps > 1024
            || config.journal.commands < 3
        {
            return Err(ActorError::Limits);
        }
        let journal = owner.into_shard_journal(config.journal, timestamp)?;
        config.retention_interval = journal.retention_interval(config.retention_interval);
        let limits = driver.limits();
        let evidence_through = driver.snapshot().journal.durable;
        let backlog = journal.backlog();
        if limits.max_operations > backlog.max_operations
            || limits.max_body_bytes > backlog.max_body_bytes
        {
            return Err(ActorError::Limits);
        }
        let (ingress, submitters) = Ingress::new(
            config.proposal_lanes,
            config.proposal_capacity,
            driver.snapshot().journal.generation,
            limits,
        );
        Ok(Self {
            journal,
            now: std::time::Duration::ZERO,
            retention: RetentionDue::new(config.retention_interval),
            releases: Releases::default(),
            foreground_turn_due: false,
            driver,
            config,
            ingress,
            submitters,
            proposals: Proposals::default(),
            live: VecDeque::new(),
            pending: None,
            durability: Durability {
                writes: VecDeque::new(),
                sync: None,
                evidence_through,
                last_persisted: None,
            },
            started: StageStarts::default(),
            closing: false,
            faulted: false,
        })
    }

    /// Take one startup-registered lane before running the actor.
    pub fn take_submitter(&mut self) -> Option<ProposalSubmitter> {
        self.submitters.pop()
    }

    /// Lease a bounded arena for reuse through proposal completions.
    pub fn lease_proposal_buffer(&self) -> Result<ProposalBuffer, SubmitError> {
        self.journal.lease_proposal_buffer()
    }

    /// Lease a smaller startup arena against this partition's existing pool.
    /// Allocation limits remain fixed through reuse and proposal completion.
    pub fn lease_proposal_buffer_with_limits(
        &self,
        limits: ozzy_replication::PipelineLimits,
    ) -> Result<ProposalBuffer, ActorError> {
        super::lease_bounded_proposal_buffer(&self.journal, limits, self.driver.limits())
    }

    /// Set `count` proposal arenas aside, each made by its first use. They
    /// have the bounds of [`Self::lease_proposal_buffer_with_limits`].
    pub fn reserve_proposal_arenas(
        &self,
        count: usize,
    ) -> Result<super::ProposalArenas, ActorError> {
        super::ProposalArenas::reserve(&self.journal, count, self.driver.limits())
    }

    /// Inspect acceptance, local durability, application, and live capacity.
    pub fn snapshot(&self) -> Snapshot {
        self.driver.snapshot()
    }

    /// Poll a bounded round. Healthy actors remain pending, with wakeups from
    /// ingress and file completions. Shutdown returns only after admitted work
    /// is durable and applied. A terminal error closes admission and authority.
    pub fn poll_progress(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ActorError>> {
        if self.faulted {
            return Poll::Ready(Err(crate::replica_journal::JournalError::Faulted.into()));
        }
        for _ in 0..self.config.turn_steps {
            match self.progress(cx) {
                Err(error) => {
                    self.faulted = true;
                    self.ingress.close();
                    let _ = self.driver.fail(self.driver.snapshot().journal.generation);
                    return Poll::Ready(Err(error));
                }
                Ok(false) => {
                    return if self.closing && self.settled() {
                        Poll::Ready(Ok(()))
                    } else {
                        Poll::Pending
                    };
                }
                Ok(true) => {}
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    /// Drive alongside other partition futures on the same current-thread runtime.
    pub async fn stopped(&mut self) -> Result<(), ActorError> {
        std::future::poll_fn(|cx| self.poll_progress(cx)).await
    }

    /// Close unadmitted requests, drain admitted writes/barriers, then close the
    /// journal through its backend. Dropping this future cannot cancel file jobs.
    pub async fn shutdown(mut self) -> Result<(), ActorError> {
        self.closing = true;
        self.ingress.close();
        self.submitters.clear();
        self.releases.give_up();
        let progress = if self.faulted {
            Ok(())
        } else {
            std::future::poll_fn(|cx| self.poll_progress(cx)).await
        };
        let closed = self.journal.shutdown().await;
        progress?;
        closed?;
        Ok(())
    }

    /// No admitted write, barrier, live reply, or unapplied suffix remains.
    /// Shutdown completes and maintenance may rewrite settled state.
    fn settled(&self) -> bool {
        let state = self.driver.snapshot();
        self.pending.is_none()
            && !self.releases.running()
            && self.durability.idle()
            && state.journal.durable == self.durability.evidence_through
            && self.live.is_empty()
            && state.accepted == state.applied
    }

    /// No write or durable evidence is outstanding.
    #[cfg(test)]
    pub(crate) fn storage_idle(&self) -> bool {
        self.durability.idle()
            && self.driver.snapshot().journal.durable == self.durability.evidence_through
    }

    fn schedule(&mut self) -> Result<bool, ActorError> {
        if self.journal.available_command_slots() == 0 {
            return Ok(false);
        }
        // Durable evidence is never a confirmation, so it waits for a quiet
        // moment, half a window of writes, due retention, or close. It starts
        // in the turn that made it due.
        let state = self.driver.snapshot();
        let mut changed = false;
        let lag = state.journal.durable.0 - self.durability.evidence_through.0;
        let half_window = self.driver.limits().max_operations.div_ceil(2) as u64;
        let idle = self.durability.writes.is_empty();
        if self.durability.sync.is_none()
            && lag > 0
            && (self.evidence_deadline().is_some_and(|at| self.now >= at)
                || lag >= half_window
                || (idle && self.retention.due(self.now))
                || self.closing)
        {
            let ticket = self.driver.begin_sync()?;
            self.durability.evidence_through = ticket.through();
            self.durability.sync = Some(PendingSync::Barrier(
                self.journal.begin_pipelined_sync(ticket)?,
            ));
            self.started.sync = crate::profiling::start();
            changed = true;
        }
        // A validated write waiting for writeback room has moved the
        // driver's image past the owner's, so a load waits for its admission.
        if let Some(Pending::Ready(_)) = self.pending
            && let Some(Pending::Ready(ready)) = self.pending.take()
        {
            let (ticket, validated) = *ready;
            return Ok(self.admit_ready(ticket, validated)? | changed);
        }
        changed |= self.start_held_load()?;
        if self.pending.is_some() || self.journal.available_command_slots() == 0 {
            return Ok(changed);
        }
        if state.applied != state.committed {
            self.pending = Some(Pending::Apply(
                self.journal
                    .apply_committed(self.driver.begin_validation()?)?,
            ));
            self.started.apply = crate::profiling::start();
            return Ok(true);
        }
        if self.closing {
            return Ok(self.reject_unadmitted() || changed);
        }
        let foreground_turn = std::mem::take(&mut self.foreground_turn_due);
        if !foreground_turn
            && self.retention.due(self.now)
            && !self.proposals.blocks_maintenance()
            && !self.proposals.holds_maintenance()
            && !self.releases.running()
            && !self.journal.retention_busy()
        {
            let Some(step) = self.retention.start(self.now, self.settled(), true) else {
                return Ok(changed);
            };
            self.start_retention(step)?;
            return Ok(true);
        }
        Ok(self.schedule_proposal()? | changed)
    }

    /// Start a due release step. Its reads run beside writes. `true` when
    /// it started.
    fn start_release(&mut self) -> Result<bool, ActorError> {
        let committing = self.live.iter().any(|live| live.reply.is_maintenance());
        if !self
            .releases
            .due(&self.journal, &self.proposals, committing, self.now)
        {
            return Ok(false);
        }
        let ticket = self.driver.begin_validation()?;
        self.releases.start(self.journal.release_turn(ticket)?);
        Ok(true)
    }

    /// Start a held-row load beside writes. `true` when it started.
    fn start_held_load(&mut self) -> Result<bool, ActorError> {
        if self.journal.available_command_slots() == 0
            || !self.releases.loads.due(&self.journal, self.now)
        {
            return Ok(false);
        }
        let ticket = self.driver.begin_validation()?;
        self.releases.loads.start(self.journal.load_held(ticket)?);
        Ok(true)
    }

    /// Refuse one unadmitted proposal while closing. `true` when one was.
    fn reject_unadmitted(&mut self) -> bool {
        if self.proposals.reject_all() != 0 {
            return true;
        }
        let Some(waiting) = self.ingress.pop() else {
            return false;
        };
        waiting
            .reply
            .finish(waiting.buffer, ProposalOutcome::NotAdmitted);
        true
    }

    fn start_retention(&mut self, step: RetentionStep) -> Result<(), ActorError> {
        self.pending = Some(match step {
            // Identity expiry owed by the last turn runs now instead of
            // waiting for the journal to drain for a full turn.
            RetentionStep::Identities => {
                self.foreground_turn_due = true;
                crate::profiling::event(crate::profiling::Event::IdentityRetention);
                let ticket = self.driver.begin_validation()?;
                Pending::IdentityRetention(self.journal.retain_identities(ticket, true)?)
            }
            RetentionStep::Turn => {
                crate::profiling::event(crate::profiling::Event::RetentionTurn);
                let seed =
                    ozzy_proto::OperationId::from_bytes(*ozzy_proto::RequestId::new().as_bytes());
                let ticket = self.driver.begin_validation()?;
                Pending::Retention(self.journal.retention_turn(ticket, seed, true)?)
            }
        });
        Ok(())
    }

    fn schedule_proposal(&mut self) -> Result<bool, ActorError> {
        if self.start_release()? {
            return Ok(true);
        }
        let state = self.driver.snapshot();
        // Maintenance waits for room like any proposal, ahead of queued ones.
        if self
            .proposals
            .maintenance()
            .is_some_and(|buffer| !has_room(&self.driver, &self.journal, buffer, &state))
        {
            return Ok(false);
        }
        if let Some(buffer) = self.proposals.start_maintenance() {
            self.pending = Some(Pending::Propose(
                self.journal
                    .propose_append(self.driver.begin_validation()?, buffer)
                    .map_err(|rejected| rejected.reason)?,
            ));
            return Ok(true);
        }
        let driver = &self.driver;
        let waiting = match self
            .proposals
            .next(&mut self.ingress, || driver.begin_validation())?
        {
            NextProposal::Idle | NextProposal::Blocked => return Ok(false),
            NextProposal::Finished => return Ok(true),
            NextProposal::Ready(waiting) => waiting,
        };
        if !has_room(driver, &self.journal, &waiting.buffer, &state) {
            return Ok(false);
        }
        let Some(buffer) = self.proposals.start() else {
            return Ok(false);
        };
        self.pending = Some(Pending::Propose(
            self.journal
                .propose_append(self.driver.begin_validation()?, buffer)
                .map_err(|rejected| rejected.reason)?,
        ));
        self.started.propose = crate::profiling::start();
        Ok(true)
    }
}

/// Whether `buffer` fits the pipeline beside the operations `state` holds,
/// so its admission cannot fail for capacity.
fn has_room(
    driver: &Driver,
    journal: &ReplicaJournal,
    buffer: &ProposalBuffer,
    state: &Snapshot,
) -> bool {
    let limits = driver.limits();
    buffer.len() <= limits.max_operations - state.pending_operations
        && buffer.admitted_body_bytes() <= limits.max_body_bytes - state.pending_body_bytes
        && buffer.can_validate(journal, state.accepted.op)
}

impl LocalActor {
    pub(super) fn observe_time(&mut self, now: std::time::Duration) {
        self.now = now;
        self.retention.observe(self.journal.retention_needs(), now);
    }

    /// The next retention turn, release, or durable evidence publication.
    pub(crate) fn next_deadline(&self, now: std::time::Duration) -> Option<std::time::Duration> {
        super::deadline::Earliest::after(now)
            .at(self.retention.at())
            .at(self.releases.at(&self.journal, now))
            .at(self.releases.loads.at(&self.journal, now))
            .at(self.evidence_deadline())
            .get()
    }

    /// When unpublished durable evidence comes due with no write in flight.
    fn evidence_deadline(&self) -> Option<std::time::Duration> {
        let behind = self.driver.snapshot().journal.durable > self.durability.evidence_through;
        (behind && self.durability.idle()).then(|| {
            self.durability
                .last_persisted
                .map_or(std::time::Duration::ZERO, |at| {
                    at.saturating_add(self.config.evidence_quiet)
                })
        })
    }
}
