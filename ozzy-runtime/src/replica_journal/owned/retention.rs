//! Confirmed floors precede checkpoint selection and physical retirement.

mod cleanup;
mod idle;
mod job;
mod packing;
mod plan;
mod retirement;
mod summary;

use super::{JournalError, OwnedJournal};
use crate::profiling::{Level, log};
use crate::replica_journal::{ClockReading, RetentionTurn};
use cleanup::{Cleaned, CleanupWork};
pub(super) use idle::IdleProducers;
use job::Job;
use ozzy_core::retention::{Plan, Segment};
use ozzy_journal_segment::{RetirementBudget, RetirementProof};
use ozzy_proto::{CheckpointId, OperationId, PartitionIncarnation};
use ozzy_replication::driver::ValidationTicket;
pub(super) use plan::Planned;
use retirement::{RetirementDone, RetirementWork};
use std::{collections::BTreeMap, time::Duration};
use summary::SummaryWork;

#[derive(Debug, Default)]
/// The maintenance jobs of a journal and what its last turns found.
pub(in crate::replica_journal) struct Retention {
    /// Summaries of selected sealed segments, from a roll or a scan.
    pub(super) sealed: BTreeMap<u64, Segment>,
    /// Record ends of segments this owner rolled, so retirement need not
    /// scan them.
    pub(super) proofs: Vec<RetirementProof>,
    /// The last settled turn spent its one proposal on an idle-time
    /// watermark; the next one proposes record retention first.
    records_owed: bool,
    /// Selection whose unselected objects are all reclaimed or pinned.
    cleaned: Option<Cleaned>,
    /// An abandoned retirement may have left a checkpoint since the last pass
    /// began. No change of the selection tells of it.
    left_checkpoint: bool,
    /// Retirement whose checkpoint write and prefix scan run beside writes.
    retiring: Job<RetirementWork, RetirementDone>,
    /// Unselected-storage cleanup that runs beside writes.
    cleaning: Job<CleanupWork, std::convert::Infallible>,
    /// File bytes that cleanup removed since this owner opened.
    pub(in crate::replica_journal) reclaimed: Reclaimed,
    /// A read of a sealed segment for its summary, beside writes, or why the
    /// last one failed.
    summarizing: Job<SummaryWork, JournalError>,
    /// A pack of sparse sealed segments that runs beside writes.
    packing: Job<std::convert::Infallible, ozzy_journal_segment::PackedSegments>,
    /// Manifest generation at which no run was worth packing.
    unpackable: Option<u64>,
    /// A complete exclusive sweep ran since this owner opened.
    swept: bool,
    /// The device had no room for a retirement or a pack.
    pub(super) shortage: Shortage,
    /// Retention jobs started, so a stale completion is recognized.
    attempts: u64,
    /// Producer sessions this primary saw unchanged, for idle retirement.
    pub(super) idle: IdleProducers,
}

/// A byte count that stays readable while a command holds the owner.
#[derive(Debug, Clone, Default)]
pub(in crate::replica_journal) struct Reclaimed(std::rc::Rc<std::cell::Cell<u64>>);

impl Reclaimed {
    pub(super) fn add(&self, bytes: u64) {
        self.0.set(self.0.get().saturating_add(bytes));
    }

    pub(in crate::replica_journal) fn bytes(&self) -> u64 {
        self.0.get()
    }
}

impl Retention {
    pub(super) fn new(idle: Option<std::time::Duration>) -> Self {
        Self {
            idle: IdleProducers::new(idle),
            ..Self::default()
        }
    }

    /// Whether a retirement or cleanup job is captured, running, or awaits
    /// installation, or a segment is read for its summary.
    pub(in crate::replica_journal) fn busy(&self) -> bool {
        let summarizing = self.summarizing.busy() && !self.summarizing.done();
        self.retiring() || self.cleaning() || summarizing
    }

    /// Whether a cleanup pass is captured or running.
    pub(in crate::replica_journal) fn cleaning(&self) -> bool {
        self.cleaning.busy()
    }

    /// Whether a retirement is captured, running, or awaiting installation.
    pub(in crate::replica_journal) fn retiring(&self) -> bool {
        self.retiring.busy()
    }

    /// Whether a pack is running or awaits installation.
    fn packing(&self) -> bool {
        self.packing.busy()
    }

    /// Captured cleanup work for the shard to run as a job.
    pub(in crate::replica_journal) fn take_cleanup_work(&mut self) -> Option<CleanupWork> {
        self.cleaning.start(|work| work.attempt)
    }

    /// Captured retirement work for the shard to run as a job.
    pub(in crate::replica_journal) fn take_retirement_work(&mut self) -> Option<RetirementWork> {
        self.retiring.start(|work| work.attempt)
    }

    /// Keep finished work only for the attempt still running; an abandoned
    /// attempt's files become unselected leftovers.
    pub(in crate::replica_journal) fn complete_retirement(&mut self, done: RetirementDone) {
        if self.retiring.running(done.attempt) {
            self.retiring = Job::Done(Box::new(done));
        } else {
            self.left_checkpoint = true;
        }
    }

    /// The attempt of the next job started, so a stale completion is
    /// recognized.
    fn next_attempt(&mut self) -> u64 {
        self.attempts += 1;
        self.attempts
    }

    /// Drop a retirement, a summary, and a pack that were captured before the
    /// journal's selection changed. Their files become unselected leftovers.
    pub(super) fn abandon(&mut self) {
        self.left_checkpoint |= self.retiring.busy();
        self.shortage.take_cleared();
        self.retiring = Job::Idle;
        self.summarizing = Job::Idle;
        self.packing = Job::Idle;
    }

    /// Forget cached summaries and roll proofs of segments `keep` rejects.
    pub(super) fn retain_segments(&mut self, keep: impl Fn(u64) -> bool) {
        self.sealed.retain(|id, _| keep(*id));
        self.proofs.retain(|proof| keep(proof.segment_id()));
    }
}

/// How long a retirement waits for room after a device had none. Each attempt
/// writes a checkpoint as far as it gets, and removes that again.
const ROOM_RETRY: Duration = Duration::from_secs(10);

/// Whether retention waits for room. It frees space, but it needs some first,
/// for a checkpoint of what it retires.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) enum Shortage {
    #[default]
    None,
    /// An attempt found no room since the last turn.
    Found,
    /// The spare's space is free for the attempt that the next turn starts, and
    /// until that ends. Without an attempt then, the spare takes it again.
    Cleared,
    /// The next attempt is due at this monotonic time.
    Until(Duration),
}

impl Shortage {
    /// An attempt found no room. The log says so once.
    fn found(&mut self, error: &JournalError) {
        if *self == Self::None {
            log(
                Level::Warn,
                &format!("retention cannot free old segments: {error}; it tries again"),
            );
        }
        *self = Self::Found;
    }

    /// Whether no spare may take the space that a retirement needs.
    pub(super) fn cleared(self) -> bool {
        self == Self::Cleared
    }

    /// The spare may take its space again. Returns whether it could not.
    fn take_cleared(&mut self) -> bool {
        let cleared = self.cleared();
        if cleared {
            *self = Self::Found;
        }
        cleared
    }

    /// A retirement is installed.
    fn over(&mut self) {
        if std::mem::take(self) != Self::None {
            log(Level::Info, "retention frees old segments again");
        }
    }

    /// Whether the next attempt waits at `now`.
    fn holds(&mut self, now: Duration) -> bool {
        if *self == Self::Found {
            *self = Self::Until(now.saturating_add(ROOM_RETRY));
        }
        matches!(self, Self::Until(at) if now < *at)
    }
}

impl RetentionTurn {
    /// A turn that proposes nothing and owes no further step now.
    const fn idle(enabled: bool) -> Self {
        Self {
            enabled,
            expired_identities: 0,
            more_work: false,
            proposal: None,
            released: None,
            rest: None,
        }
    }
}

impl OwnedJournal {
    /// Keep a sealed segment's retirement proof and the retention summary it
    /// gives, so neither planning nor retirement scans the segment. One where a
    /// delayed partition stored no record is read once by a job instead: its
    /// `Schedule` operations carry acceptance times the proof does not hold.
    pub(super) fn keep_retirement_proof(&mut self, proof: RetirementProof) {
        let summary = self.standing.images().and_then(|images| {
            let (partition, state) = images.speculative().partitions().next()?;
            let summary = proof.retention_segment(partition);
            (summary.newest_append_millis.is_some() || state.delay.is_none()).then_some(summary)
        });
        if let Some(summary) = summary {
            self.retention.sealed.insert(summary.id, summary);
        }
        self.retention.proofs.push(proof);
    }

    fn charge_retention(&self) -> Result<Option<crate::memory::Charge>, JournalError> {
        if self.arenas.memory().is_none() {
            return Ok(None);
        }
        let bytes = self.journal.ready()?.retention_scratch_bytes()?;
        charge(self.arenas.memory(), bytes)
    }

    pub(in crate::replica_journal) async fn retention_turn(
        &mut self,
        ticket: ValidationTicket,
        clock: ClockReading,
        seed: OperationId,
        leader: bool,
    ) -> Result<RetentionTurn, JournalError> {
        let now_millis = clock.decision();
        self.healthy()?;
        self.validate_image(ticket)?;
        if ticket.accepted() != ticket.applied() || ticket.committed() != ticket.applied() {
            return Ok(deferred());
        }
        // Bootstrap may activate the empty log before CreatePartition commits.
        // No partition state has selected an unlimited retention policy yet.
        if self.images()?.committed().partitions().next().is_none() {
            return Ok(deferred());
        }
        // One bounded expiry step, then record retention in the same turn.
        // Under steady load expiry always has more work, so waiting for it
        // would starve record retention. A turn carries one proposal.
        let owed = std::mem::take(&mut self.retention.records_owed);
        let identities = self.retain_identities(ticket, leader && !owed, clock.monotonic)?;
        if identities.proposal.is_some() {
            self.retention.records_owed = true;
            return Ok(RetentionTurn {
                more_work: identities.more_work,
                expired_identities: identities.expired,
                proposal: identities.proposal,
                ..RetentionTurn::idle(true)
            });
        }
        let mut turn = self
            .record_retention_turn(ticket, clock, seed, leader)
            .await?;
        if turn.proposal.is_none() {
            let view = ticket.scope().view;
            let (proposal, more) = match self.idle_producer_proposal(view, now_millis, leader) {
                Err(JournalError::AppendCapacity) => (None, true),
                // Another turn right away would find no memory either.
                Err(JournalError::WouldBlock) => (None, false),
                result => result?,
            };
            turn.proposal = proposal;
            turn.more_work |= more;
        }
        turn.enabled |= self.dedup.limits.is_some() || self.retention.idle.expiry().is_some();
        turn.more_work |= identities.more_work;
        turn.expired_identities = identities.expired;
        Ok(turn)
    }

    async fn record_retention_turn(
        &mut self,
        ticket: ValidationTicket,
        clock: ClockReading,
        seed: OperationId,
        leader: bool,
    ) -> Result<RetentionTurn, JournalError> {
        // One retention job at a time; it runs beside writes, and planning
        // resumes once it is installed.
        if self.retention.busy() {
            crate::profiling::event(crate::profiling::Event::RetentionRetiring);
            return Ok(RetentionTurn::idle(true));
        }
        let cleared = self.retention.shortage.take_cleared();
        // A write rolls the active segment once it holds the bound of held
        // rows, but an installed suffix fills segments by capacity alone. A
        // copy that caught up that way rolls here, as no write may come. As
        // leader it would otherwise find nothing to carry or retire, and the
        // other copies would stay over their byte target.
        let next = ticket.applied().op.0.saturating_add(1);
        self.observe_held()?;
        if self.delayed.crowded(next) && self.can_roll()? && self.space.spare.claim() {
            return self.roll_for_retention().await;
        }
        let planned = match self.plan_retention(ticket, clock.decision(), 1) {
            Err(JournalError::AppendCapacity) => return Ok(deferred()),
            result => result?,
        };
        let planned = match planned {
            Planned::Unlimited => None,
            Planned::Plan(partition, plan) => Some((partition, plan)),
            Planned::Reading => {
                return Ok(RetentionTurn {
                    more_work: true,
                    ..RetentionTurn::idle(true)
                });
            }
        };
        // The leader carries held records forward from a segment a target
        // would retire.
        let carry = planned.as_ref().and_then(|(_, plan)| plan.carry);
        if let Some(held) = self.delayed.held_mut() {
            held.aim(carry.filter(|_| leader));
        }
        let Some((partition, plan)) = planned else {
            // Unlimited retention still frees what a view change replaced.
            // Turns repeat until a pass leaves nothing, then stop until the
            // selection changes again.
            self.clean_unselected(ticket).await?;
            let owed = self.cleanup_pending()?;
            return Ok(RetentionTurn {
                more_work: owed,
                ..RetentionTurn::idle(owed)
            });
        };
        self.clean_unselected(ticket).await?;
        if self.floors_pending(partition, &plan)? {
            return self.propose_floors(partition, &plan, seed, leader);
        }
        if !plan.retire.is_empty() {
            if self.retention.cleaning() || self.retention.packing() {
                // The prefix retires once the cleanup just captured or a
                // running pack finishes.
                return Ok(RetentionTurn {
                    more_work: true,
                    ..RetentionTurn::idle(true)
                });
            }
            if cleared {
                self.retention.shortage = Shortage::Cleared;
            } else if self.retention.shortage.holds(clock.monotonic) {
                return Ok(deferred());
            }
            return self.start_retirement(ticket, seed).await;
        }
        if leader && plan.roll_active && self.can_roll()? && self.space.spare.claim() {
            return self.roll_for_retention().await;
        }
        plan::rest(self, &plan)
    }

    /// Seal the active segment; the next turn plans with it sealed.
    async fn roll_for_retention(&mut self) -> Result<RetentionTurn, JournalError> {
        let work = self.begin_roll(16)?;
        let done = work.publish().await;
        match self.complete_roll(done) {
            // The spare says when the next attempt is due.
            Err(JournalError::NoRoom(_)) => return Ok(deferred()),
            rolled => rolled?,
        }
        Ok(RetentionTurn {
            more_work: true,
            ..RetentionTurn::idle(true)
        })
    }

    /// Whether the plan's record floor, the operation floor, or a producer's
    /// retry floor must advance before its prefix can retire.
    fn floors_pending(
        &self,
        partition: PartitionIncarnation,
        plan: &Plan,
    ) -> Result<bool, JournalError> {
        let committed = self.images()?.committed();
        let state = committed
            .partition(partition)
            .ok_or(JournalError::Configuration)?;
        let floor = plan.record_floor.max(state.retained_from);
        Ok(plan.record_floor > state.retained_from
            || plan.operation_floor > committed.operation_floor()
            || state.producers().any(|(_, producer)| {
                plan::raised_retry_floor(producer, floor, plan.operation_floor).is_some()
            }))
    }

    /// A leader proposes the floors; a follower waits for its proposal.
    fn propose_floors(
        &self,
        partition: PartitionIncarnation,
        plan: &Plan,
        seed: OperationId,
        leader: bool,
    ) -> Result<RetentionTurn, JournalError> {
        let proposal = if leader {
            match self.retention_proposal(partition, plan.record_floor, plan.operation_floor, seed)
            {
                Err(JournalError::AppendCapacity | JournalError::WouldBlock) => {
                    return Ok(deferred());
                }
                result => result?,
            }
        } else {
            None
        };
        if proposal.is_some() {
            crate::profiling::event(crate::profiling::Event::RetentionFloor);
        }
        Ok(RetentionTurn {
            more_work: proposal.is_some(),
            proposal,
            ..RetentionTurn::idle(true)
        })
    }

    /// Capture one retirement; it releases the previous election source.
    async fn start_retirement(
        &mut self,
        ticket: ValidationTicket,
        seed: OperationId,
    ) -> Result<RetentionTurn, JournalError> {
        let previous = std::mem::take(&mut self.history);
        let released = previous.source();
        let budget = RetirementBudget {
            max_segments: 1,
            max_read_bytes: self.limits.io.max_segment_bytes as usize,
        };
        let id = CheckpointId::from_bytes(*seed.as_bytes());
        let retirement = self.begin_retirement(ticket, id, budget).await;
        match retirement {
            Err(JournalError::NoRoom(_)) => {}
            Err(JournalError::AppendCapacity) => {
                self.retention.shortage.take_cleared();
            }
            result => {
                result?;
                crate::profiling::event(crate::profiling::Event::RetirementStarted);
                // Eligible debt continues once this retirement is installed.
                return Ok(RetentionTurn {
                    more_work: true,
                    released,
                    ..RetentionTurn::idle(true)
                });
            }
        }
        self.history = previous;
        Ok(deferred())
    }
}

fn charge(
    memory: Option<&crate::memory::Owner>,
    bytes: usize,
) -> Result<Option<crate::memory::Charge>, JournalError> {
    let Some(owner) = memory else {
        return Ok(None);
    };
    owner.try_charge(bytes).map(Some).map_err(|error| {
        if error.kind() == std::io::ErrorKind::WouldBlock {
            JournalError::AppendCapacity
        } else {
            error.into()
        }
    })
}

fn deferred() -> RetentionTurn {
    crate::profiling::event(crate::profiling::Event::RetentionDeferred);
    RetentionTurn::idle(true)
}
