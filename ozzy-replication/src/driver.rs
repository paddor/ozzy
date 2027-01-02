//! Deterministic normal-to-election scheduling with explicit durable completions.
//!
//! The adapter supplies monotonic process-relative time and authenticated,
//! wire-validated controls. One poll emits at most one action; broadcast has
//! exactly two destinations. Keep outbound work bounded and independently retry
//! sends without blocking receive, timers, or disk completion. Poll again after
//! each action/completion, subject to the adapter's count/byte scheduling budget.
//! Selection and pinned history lookup remain explicit adapter work. The driver
//! owns in-flight installation while the adapter stages and publishes on its disk
//! worker. This driver does not itself enable networked process failover.

mod deadline;
mod exit_view;
mod installation;
mod poll;
mod receive;
mod rest;
mod step_down;
mod storage;
mod timers;
mod validation;

pub use exit_view::Suspicion;
pub use installation::{ActivationTicket, CleanStop};
pub use validation::ValidationTicket;

use std::time::Duration;

use ozzy_proto::NodeId;

use crate::wire::Control;
use crate::{
    Configuration, HistoryEvidence, InstallingView, LogSource, NormalReplica, Prefix,
    PromiseTicket, ReplicaSnapshot, ReplicationError, Scope, SelectedView, Status, ViewChange,
    ViewChangeError, VoterIndex, VoterSet,
};

/// Independent heartbeat, progress, and election retry intervals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timing {
    /// Period between primary idle commit announcements.
    pub heartbeat: Duration,
    /// Maximum primary silence, or time in which busy storage completes nothing.
    pub primary_timeout: Duration,
    /// Maximum standstill of commits, or of local writes, while the primary is
    /// heard. Longer than `primary_timeout`: another primary makes a slow disk
    /// no faster, and each election costs every disk more writes.
    pub slow_timeout: Duration,
    /// Minimum interval between repeated first/second-phase election sends.
    pub retransmit: Duration,
    /// Initial deadline for election, selected-log publication, or tail activation.
    pub election_timeout: Duration,
    /// Ceiling when doubling the deadline after unsuccessful election timeouts.
    pub max_election_timeout: Duration,
}

impl Timing {
    fn validate(self, now: Duration) -> Result<(), DriverError> {
        if self.heartbeat.is_zero()
            || self.retransmit.is_zero()
            || self.heartbeat >= self.primary_timeout
            || self.slow_timeout < self.primary_timeout
            || self.retransmit >= self.election_timeout
            || self.election_timeout > self.max_election_timeout
        {
            return Err(DriverError::InvalidTiming);
        }
        if now
            .checked_add(self.max_election_timeout.max(self.slow_timeout))
            .is_none()
        {
            return Err(DriverError::TimeExhausted);
        }
        Ok(())
    }
}

/// One bounded network or storage request. Not evidence of its completion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    /// Send to both other configured voters, never to the local voter.
    Broadcast(Control),
    /// Send to one configured voter.
    Send {
        /// Configured destination identity, not a socket routing identity.
        to: NodeId,
        /// Control message to encode in that peer's established session.
        message: Control,
    },
    /// Persist the exact frozen history and view promise on the disk worker.
    PersistPromise(PromiseTicket),
}

/// Owned protocol phase; extracting it does not establish installation authority.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "move preallocated roles without boxing"
)]
pub enum Role {
    /// Existing normal state, including any fault/fence status.
    Normal(NormalReplica),
    /// Fenced old state and bounded election evidence.
    ViewChanging(ViewChange),
    /// Owned selected-log publication; no normal authority until exact completion.
    Installing(InstallingView),
    /// A consuming transition failed and took the previous phase with it.
    /// Every event fails closed; only restart recovery resumes this voter.
    Fenced(Scope),
}

/// Timer and election-message driver for one fixed three-voter group.
///
/// No clocks, allocations, I/O, or automatic durability assertions on transitions.
/// Old writes must settle before a promise; a pending promise survives later views.
#[derive(Debug)]
pub struct ReplicaDriver {
    role: Role,
    /// Group, epoch, and voters. Its view is the one the driver was built with;
    /// `scope` names the current one.
    configuration: Configuration,
    local: VoterIndex,
    timing: Timing,
    /// Latest time the adapter gave. It never goes back.
    now: Duration,
    timers: timers::Timers,
    /// `START_VIEW_CHANGE` is due: on entering a view, and again after each
    /// retransmission interval.
    start_pending: bool,
    /// `DO_VIEW_CHANGE` is due, at the same times.
    report_pending: bool,
    /// A heartbeat of an installed view is `START_VIEW` and then `COMMIT`. One
    /// poll returns one action, so this `COMMIT` waits for the next.
    commit_pending: bool,
    // At most one selected-tail activation response per remote voter. A late
    // installed voter cannot receive fresh payload until that tail is applied.
    activation_pending: VoterSet,
    /// Suspicions of the current view, and answers to voters that leave one.
    exit: exit_view::ViewExit,
    /// Covered voters and the primary's rest. A view change resets it.
    quiet: rest::Quiet,
}

impl ReplicaDriver {
    /// Give a normal replica's unused reserved capacity back. It grows again
    /// with use. For a replica that expects to stay idle.
    pub fn shrink(&mut self) {
        if let Role::Normal(replica) = &mut self.role {
            replica.shrink();
        }
    }

    /// Attach scheduling to a bootstrapped or completely installed normal core.
    /// A restart with an intact disk goes through `ViewChange::recover_intact`
    /// and `from_view_change` instead.
    pub fn from_normal(
        normal: NormalReplica,
        now: Duration,
        timing: Timing,
    ) -> Result<Self, DriverError> {
        let (configuration, local) = normal.driver_identity();
        Self::new(Role::Normal(normal), configuration, local, now, timing)
    }

    /// Resume scheduling after intact-disk recovery or a superseded installation.
    /// The supplied core is already fenced and cannot restore old normal authority.
    pub fn from_view_change(
        changing: ViewChange,
        now: Duration,
        timing: Timing,
    ) -> Result<Self, DriverError> {
        let configuration = changing.configuration;
        let local = changing.local;
        Self::new(
            Role::ViewChanging(changing),
            configuration,
            local,
            now,
            timing,
        )
    }

    fn new(
        role: Role,
        configuration: Configuration,
        local: VoterIndex,
        now: Duration,
        timing: Timing,
    ) -> Result<Self, DriverError> {
        timing.validate(now)?;
        let changing = matches!(role, Role::ViewChanging(_));
        let activating =
            matches!(&role, Role::Normal(normal) if !normal.snapshot().ready_for_appends);
        // A view whose installed log is not confirmed yet must manage that
        // within an election timeout.
        let progress = if activating {
            timing.election_timeout
        } else {
            timing.slow_timeout
        };
        let retry = if changing {
            timing.retransmit
        } else {
            timing.heartbeat
        };
        Ok(Self {
            role,
            configuration,
            local,
            timing,
            now,
            timers: timers::Timers::new(now, timing, progress, retry),
            start_pending: changing,
            report_pending: changing,
            commit_pending: false,
            activation_pending: VoterSet::EMPTY,
            exit: exit_view::ViewExit::default(),
            quiet: rest::Quiet::default(),
        })
    }

    /// Begin every timeout at `now`, the adapter's first turn. The driver is
    /// built before that turn, and the time until then is evidence of
    /// nothing: no peer was heard or asked yet.
    pub fn begin_timing(&mut self, now: Duration) -> Result<(), DriverError> {
        self.observe_time(now)?;
        self.restart_timeouts(now);
        self.timers.retry_at = self.timers.retry_at.max(now);
        Ok(())
    }

    /// Inspect normal evidence. No mutable access can bypass scheduling/fencing.
    pub fn normal(&self) -> Option<&NormalReplica> {
        match &self.role {
            Role::Normal(normal) => Some(normal),
            Role::ViewChanging(_) | Role::Installing(_) | Role::Fenced(_) => None,
        }
    }

    /// A fenced old view needs an actual barrier before publishing its promise.
    pub fn election_needs_sync(&self) -> bool {
        let Role::ViewChanging(changing) = &self.role else {
            return false;
        };
        let journal = changing.normal_snapshot().journal;
        journal.written == journal.accepted && journal.written > journal.durable
    }

    /// Current normal or proposed election scope, not necessarily durable.
    pub fn scope(&self) -> Scope {
        match &self.role {
            Role::Normal(normal) => normal.scope(),
            Role::ViewChanging(changing) => changing.scope(),
            Role::Installing(installing) => installing.requested_scope(),
            Role::Fenced(scope) => *scope,
        }
    }

    /// Extract phase ownership. Pending I/O still must settle; a replacement driver
    /// must preserve newer-view fencing rather than resume an old normal role.
    pub fn into_role(self) -> Role {
        self.role
    }

    /// Select after collecting reports, using only nonblocking pinned-history lookup.
    /// Missing history/quorum is recoverable. Success is not installed authority.
    pub fn select(
        &mut self,
        lookup: impl FnMut(LogSource, Prefix) -> Option<HistoryEvidence>,
    ) -> Result<SelectedView, DriverError> {
        Ok(self.changing()?.select(lookup)?)
    }

    /// The election this voter takes part in until it installs a log.
    pub const fn election(&self) -> Option<&ViewChange> {
        match &self.role {
            Role::ViewChanging(changing) => Some(changing),
            Role::Normal(_) | Role::Installing(_) | Role::Fenced(_) => None,
        }
    }

    fn changing(&mut self) -> Result<&mut ViewChange, DriverError> {
        match &mut self.role {
            Role::ViewChanging(changing) => Ok(changing),
            Role::Normal(_) | Role::Installing(_) => Err(ReplicationError::WrongRole.into()),
            Role::Fenced(_) => Err(ViewChangeError::Faulted.into()),
        }
    }

    fn require_normal(&self) -> Result<&NormalReplica, DriverError> {
        Ok(self.normal().ok_or(ReplicationError::NotNormal)?)
    }

    /// Reject events once storage, lineage, or a failed transition faulted this voter.
    fn require_healthy(&self) -> Result<(), DriverError> {
        match &self.role {
            Role::Normal(normal) if normal.snapshot().status == Status::Faulted => {
                Err(ViewChangeError::Faulted.into())
            }
            Role::ViewChanging(changing)
                if changing.normal_snapshot().status == Status::Faulted =>
            {
                Err(ViewChangeError::Faulted.into())
            }
            Role::Installing(installing) => Ok(installing.require_pending()?),
            Role::Fenced(_) => Err(ViewChangeError::Faulted.into()),
            Role::Normal(_) | Role::ViewChanging(_) => Ok(()),
        }
    }

    /// Take the role for a consuming transition. The driver stays fenced until
    /// the caller installs the next role; a failed transition leaves it fenced.
    fn take_role(&mut self) -> Role {
        let fenced = Role::Fenced(self.scope());
        std::mem::replace(&mut self.role, fenced)
    }

    fn observe_time(&mut self, now: Duration) -> Result<(), DriverError> {
        if now < self.now {
            return Err(DriverError::ClockRegressed);
        }
        self.timing.validate(now)?;
        self.now = now;
        Ok(())
    }

    /// Whether the local voter is the primary of `view`.
    fn leads(&self, view: u64) -> bool {
        VoterIndex::primary(view) == self.local
    }

    /// Restart every timeout of the current role at `now`.
    fn restart_timeouts(&mut self, now: Duration) {
        let progress = self.progress_timeout();
        self.timers.restart(now, self.timing, progress);
    }

    fn progress_timeout(&self) -> Duration {
        if self
            .normal()
            .is_some_and(|normal| normal.snapshot().ready_for_appends)
        {
            self.timing.slow_timeout
        } else {
            self.timers.election_delay
        }
    }

    fn observe_normal_progress(
        &mut self,
        previous: &ReplicaSnapshot,
        current: &ReplicaSnapshot,
        now: Duration,
    ) {
        if current.committed != previous.committed {
            self.timers.progress_deadline = now.saturating_add(self.progress_timeout());
        }
        if current.journal.durable > previous.journal.durable {
            self.timers.persistence_deadline = now.saturating_add(self.timing.slow_timeout);
        }
    }

    /// Which timeout of a normal view passed, if any did.
    fn timed_out(&self, snapshot: &ReplicaSnapshot) -> Option<Suspicion> {
        let primary = self.leads(snapshot.scope.view);
        let outstanding = snapshot.accepted != snapshot.committed || !snapshot.ready_for_appends;
        // Backups repeat their votes, so a primary that hears none for long is
        // cut off from both. Its heartbeats may still arrive and would keep
        // them in a view in which nothing can commit.
        let listens =
            snapshot.ready_for_appends && !snapshot.expanding && self.quiet.covered.is_empty();
        if !primary
            && !(self.quiet.covered).contains(VoterIndex::primary(snapshot.scope.view))
            && self.now >= self.timers.contact_deadline
        {
            Some(Suspicion::PrimarySilent)
        } else if primary && listens && self.now >= self.timers.unheard_at(self.timing) {
            Some(Suspicion::BackupsSilent)
        } else if self.timers.storage_timed_out(self.now, self.timing) {
            Some(Suspicion::StorageStalled)
        } else if snapshot.accepted.op > snapshot.journal.durable
            && self.now >= self.timers.persistence_deadline
        {
            Some(Suspicion::NotDurable)
        } else if outstanding && self.now >= self.timers.progress_deadline {
            Some(Suspicion::NotCommitted)
        } else {
            None
        }
    }

    fn next_view(&mut self) -> Result<(), DriverError> {
        let view = self
            .scope()
            .view
            .checked_add(1)
            .ok_or(ViewChangeError::ViewExhausted)?;
        self.change_view(view)
    }

    /// The adapter dropped a message whose evidence it did not hold yet, and
    /// holds it now: send again at once, not after the retransmission
    /// interval.
    pub fn evidence_ready(&mut self, now: Duration) -> Result<(), DriverError> {
        self.observe_time(now)?;
        self.timers.retry_at = self.timers.retry_at.min(now);
        Ok(())
    }

    fn change_view(&mut self, view: u64) -> Result<(), DriverError> {
        match &mut self.role {
            Role::ViewChanging(changing) => changing.advance_view(view)?,
            Role::Installing(installing) => installing.request_view(view)?,
            Role::Normal(normal) if normal.snapshot().status == Status::Faulted => {
                return Err(ViewChangeError::Faulted.into());
            }
            Role::Normal(_) => {
                let Role::Normal(normal) = self.take_role() else {
                    return Err(ViewChangeError::Faulted.into());
                };
                self.role = Role::ViewChanging(normal.into_view_change(view)?);
            }
            Role::Fenced(_) => return Err(ViewChangeError::Faulted.into()),
        }
        self.exit.left_view();
        self.quiet = rest::Quiet::default();
        self.timers.election_deadline = self.now.saturating_add(self.timers.election_delay);
        self.timers.retry_at = self.now.saturating_add(self.timing.retransmit);
        self.start_pending = true;
        self.report_pending = true;
        self.commit_pending = false;
        self.activation_pending = VoterSet::EMPTY;
        Ok(())
    }
}

/// Rejected scheduler event. No clock or packet can bypass core authority checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DriverError {
    /// Intervals must be positive and retries shorter than their failure deadlines.
    #[error("invalid replica timing intervals")]
    InvalidTiming,
    /// The adapter's process-relative monotonic clock moved backward.
    #[error("replica clock regressed")]
    ClockRegressed,
    /// A deadline cannot be represented without wrapping.
    #[error("replica clock exhausted")]
    TimeExhausted,
    /// Worker-side validation used a different voter, writer, role, or application prefix.
    #[error("stale replica application validation")]
    StaleValidation,
    /// Normal membership, lineage, status, or journal rejection.
    #[error(transparent)]
    Replication(#[from] ReplicationError),
    /// View-change promise, selection, or storage rejection.
    #[error(transparent)]
    ViewChange(#[from] ViewChangeError),
}
