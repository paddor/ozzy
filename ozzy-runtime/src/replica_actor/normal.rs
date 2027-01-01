//! One bounded live window, independent of lagging peers' retained disk history.

use crate::replica_actor::HistoryReason;
use crate::replica_actor::require_normal;
mod announce;
mod append;
mod flow;
mod propose;
mod receive;
mod recent;
mod replay;

pub(super) use flow::{Flow, remote_transmitters};

use std::collections::VecDeque;

use ozzy_replication::{Commit, NormalReplica, ReplicaSnapshot, ReplicationError};

use super::ingress::{NextProposal, ProposalWait, Proposals, Reply, Submission};
use super::{
    ActorConfig, ActorError, AppendBuffer, Control, DriverError, Duration, JournalGeneration,
    Message, NodeId, PendingIo, Prefix, ProposalOutcome, ReplicaActor, Scope, SendClass,
};

/// Operations that the core admitted and the journal still writes or applies.
#[derive(Debug)]
pub(super) struct Live {
    pub(super) retry: bool,
    pub(super) published: bool,
    pub(super) scope: Scope,
    pub(super) generation: JournalGeneration,
    pub(super) predecessor: Prefix,
    pub(super) end: Prefix,
    /// The arena, once the journal keeps the bodies on its own.
    pub(super) buffer: Option<AppendBuffer>,
    /// Whoever proposed them. It answers once they are applied.
    pub(super) reply: Reply,
    /// What goes to each other voter, by slot.
    pub(super) packets: [Option<Message>; 3],
}

/// Written work not yet captured by a submitted barrier. An older captured
/// barrier may still be executing independently of this next batch.
#[derive(Debug, Default)]
pub(super) struct SyncBatch {
    pub(super) needed: bool,
    operations: usize,
    body_bytes: usize,
}

impl SyncBatch {
    /// A completed write of `operations` and `body_bytes` joins the batch.
    pub(super) fn wrote(&mut self, operations: usize, body_bytes: usize) {
        self.needed = true;
        self.operations += operations;
        self.body_bytes += body_bytes;
    }

    /// Whether the batch reached `target` in operations or body bytes.
    pub(super) fn fills(&self, target: super::SyncBatchTarget) -> bool {
        self.operations >= target.operations || self.body_bytes >= target.body_bytes
    }

    /// The operations and body bytes the batch takes before it fills.
    pub(super) fn room(&self, target: super::SyncBatchTarget) -> (usize, usize) {
        (
            target.operations.saturating_sub(self.operations),
            target.body_bytes.saturating_sub(self.body_bytes),
        )
    }
}

#[derive(Debug)]
pub(super) struct Work {
    scope: Scope,
    pub(super) live: VecDeque<Live>,
    pub(super) proposals: Proposals,
    /// Core-admitted proposal waiting for physical journal capacity.
    pub(super) ready: Option<(
        ozzy_replication::WriteTicket,
        crate::replica_journal::ValidatedAppend,
    )>,
    /// The partition is being handed over: nothing new is proposed.
    pub(super) held: bool,
    /// A proposal is waiting for live-window room; counts each wait once.
    window_full: bool,
    pub(super) sync: SyncBatch,
    /// When the last disk-quorum write completed.
    last_persisted: Option<Duration>,
    /// The furthest prefix each voter acknowledged in `scope`, by voter slot. A
    /// hint for replay, which checks its digest before it relies on it.
    cursors: [Option<Prefix>; 3],
    /// The commit each backup was told. A repeat waits for the core heartbeat.
    pub(super) announcements: announce::Announcements,
    /// The latest commit past the accepted log, with its sender. It is taken
    /// in once the operations it covers are here.
    deferred_commit: Option<(NodeId, Commit)>,
    replay: replay::Replays,
    pub(super) receive: receive::Receive,
    recent: recent::Recent,
    pub(super) flow: Flow,
}

impl Work {
    /// Give unused reserved capacity back. Everything grows again with use.
    pub(super) fn shrink(&mut self) {
        self.live.shrink_to_fit();
        self.receive.shrink();
        self.recent.shrink();
        self.flow.shrink();
    }

    /// Whether the received suffix still grows while a barrier runs. The next
    /// one cannot start until that finishes. Coalesce the queued suffix up to
    /// the existing count/byte target, or dispatch the partial group as soon
    /// as the barrier completes. Staging keeps its local receive capacity; it
    /// supplies no durable evidence.
    fn coalescing(&self, target: super::SyncBatchTarget) -> bool {
        let queued = &self.receive.queued;
        let (operations, body_bytes) = self.sync.room(target);
        queued.len() < operations && queued.body_bytes() < body_bytes
    }

    /// Every copy has all there is, so none asks for a recent batch again.
    pub(super) fn all_copied(&mut self) {
        self.recent.clear();
    }

    pub(super) fn new(
        config: &ActorConfig,
        channel: ozzy_replication::flow::Channel,
        receive_buffer: AppendBuffer,
        flow: Flow,
    ) -> Result<Self, ActorError> {
        Ok(Self {
            scope: channel.scope,
            live: VecDeque::new(),
            proposals: Proposals::default(),
            ready: None,
            held: false,
            window_full: false,
            sync: SyncBatch::default(),
            last_persisted: None,
            cursors: [None; 3],
            announcements: announce::Announcements::new(config.commit_wait),
            deferred_commit: None,
            replay: replay::Replays::default(),
            receive: receive::Receive::new(receive_buffer, channel, config.pipeline)?,
            recent: recent::Recent::new(config.replay_cache),
            flow,
        })
    }

    /// Drop every cursor, staged suffix, and cached packet of the old scope, or
    /// of this one when the copy replaces its log inside it.
    /// Returns the arenas of a deferred or split received suffix for
    /// recycling.
    pub(super) fn change_scope(
        &mut self,
        scope: Scope,
        now: Duration,
    ) -> Result<[Option<AppendBuffer>; 2], ActorError> {
        self.proposals.reject_deferred();
        self.scope = scope;
        self.cursors = [None; 3];
        self.announcements.reset();
        self.deferred_commit = None;
        let retry = self.receive.reset();
        self.recent.clear();
        self.replay.reset();
        self.flow.change_scope(scope, now)?;
        Ok(retry)
    }

    /// An admitted maintenance proposal has not finished yet.
    pub(super) fn committing_maintenance(&self) -> bool {
        self.live.iter().any(|live| live.reply.is_maintenance())
    }

    /// Reply to live entries whose writes returned their arenas: committed
    /// once applied in the same scope and generation, unknown once fenced.
    fn finish_live(&mut self, snapshot: Option<&ReplicaSnapshot>) {
        // Count/body bounded by the admitted live window, not total retained history.
        let same = |live: &Live| {
            snapshot
                .is_some_and(|s| s.scope == live.scope && s.journal.generation == live.generation)
        };
        // An admitted write still owns its arena; an applied-pending entry waits.
        while let Some(mut live) = self.live.pop_front_if(|front| {
            front.buffer.is_some()
                && !(same(front) && snapshot.is_some_and(|s| s.applied.op < front.end.op))
        }) {
            let same = same(&live);
            let Some(buffer) = live.buffer.take() else {
                continue;
            };
            let outcome = if same {
                if !live.retry {
                    let memory = buffer.allocator();
                    let entry = recent::Entry {
                        scope: live.scope,
                        generation: live.generation,
                        predecessor: live.predecessor,
                        end: live.end,
                        operations: buffer.len(),
                        retained_bytes: buffer.retained_bytes(),
                        control: buffer.operations().any(|operation| {
                            !matches!(
                                operation.kind,
                                ozzy_journal::operation::OperationKind::Append
                                    | ozzy_journal::operation::OperationKind::ResolvedAppend
                                    | ozzy_journal::operation::OperationKind::Schedule
                                    | ozzy_journal::operation::OperationKind::Release
                                    | ozzy_journal::operation::OperationKind::Carry
                            )
                        }),
                        packets: live.packets,
                        kept: None,
                    };
                    self.recent.retain(entry, memory.as_ref());
                }
                ProposalOutcome::Committed {
                    scope: live.scope,
                    through: live.end,
                }
            } else {
                ProposalOutcome::Unknown
            };
            live.reply.finish(buffer.into(), outcome);
        }
    }

    pub(super) fn receive_report(&self) -> ozzy_replication::flow::Report {
        self.receive.ledger.report()
    }

    pub(super) fn receive_has_work(&self) -> bool {
        self.receive.in_flight() || self.receive.queued_operations() != 0
    }

    pub(super) fn receive_epoch(&self) -> ozzy_replication::flow::ReceiveEpoch {
        self.receive.ledger.report().channel.epoch
    }
}

impl ReplicaActor {
    pub(super) fn normal_round(&mut self, now: Duration) -> Result<(), ActorError> {
        if self.work.scope != self.driver.scope() {
            for buffer in self
                .work
                .change_scope(self.driver.scope(), now)?
                .into_iter()
                .flatten()
            {
                self.arenas.recycle(buffer)?;
            }
        }
        let snapshot = self.driver.normal().map(NormalReplica::snapshot);
        self.work.finish_live(snapshot.as_ref());
        let Some(snapshot) = snapshot else {
            return Ok(());
        };
        self.flow_round(now)?;
        if let Some((from, commit)) = self.work.deferred_commit
            && commit.scope == snapshot.scope
            && commit.committed.op <= snapshot.accepted.op
        {
            self.work.deferred_commit = None;
            self.receive_control(from, Control::Commit(commit), now)?;
        }
        if !self.seat.leads(snapshot.scope.view) {
            return Ok(());
        }
        // A new PREPARE carries the commit to both backups. A COMMIT goes
        // alone only to a backup that heard none for a while.
        self.send_live()?;
        let commit = Commit {
            scope: snapshot.scope,
            committed: require_normal(&self.driver)?.snapshot().committed,
        };
        for voter in 0..3 {
            if self.seat.voter(voter) != self.seat.local()
                && self.work.announcements.due(voter, commit, now)
            {
                self.announce(voter, commit, false)?;
            }
        }
        Ok(())
    }

    /// Send one backup a COMMIT unless it already knows that commit.
    /// The core heartbeat passes `repeat` and covers a lost packet.
    pub(super) fn announce(
        &mut self,
        voter: usize,
        commit: Commit,
        repeat: bool,
    ) -> Result<(), ActorError> {
        let to = self.seat.voter(voter);
        if !repeat && self.work.announcements.knows(voter, commit) {
            return Ok(());
        }
        // Without a session it is dropped; the next call retries.
        if self.control(to, Control::Commit(commit))? {
            self.work.announcements.sent(voter, commit);
        }
        Ok(())
    }

    pub(super) fn receive_control(
        &mut self,
        from: NodeId,
        control: Control,
        now: Duration,
    ) -> Result<(), ActorError> {
        // A primary that waits for this copy suspects its own view and says
        // nothing else. Its suspicion shows that it is there.
        if matches!(control, Control::ExitView(_)) && self.catch_up.relies_on_primary() {
            self.driver.observe_primary(from, control.scope(), now)?;
        }
        match self.driver.receive(from, control, now) {
            Ok(Some(start)) => self.start = Some((from, start)),
            Ok(None) => {}
            Err(DriverError::Replication(ReplicationError::HistoryGap)) => {
                let (Control::Commit(commit) | Control::Rest { commit, .. }) = control else {
                    return Err(ActorError::history(HistoryReason::ReceiveWindow));
                };
                if self.work.deferred_commit.is_none_or(|(_, old)| {
                    old.scope != commit.scope || old.committed.op < commit.committed.op
                }) {
                    self.work.deferred_commit = Some((from, commit));
                }
                return Ok(()); // Retry once the missing contiguous payload is available.
            }
            Err(error) => return Err(error.into()),
        }
        if let Some(prefix) = control.acknowledged()
            && self
                .driver
                .normal()
                .is_some_and(|normal| normal.snapshot().scope == control.scope())
            && self.work.scope == control.scope()
        {
            let index = self.seat.slot(from).ok_or_else(|| {
                DriverError::from(ozzy_replication::ReplicationError::UnknownVoter)
            })?;
            if let Some(donors) = &mut self.donors {
                donors.acknowledged(index, control.scope(), prefix);
            }
            // Below the core's applied floor this is only a replay hint. Disk
            // or recent-cache lookup verifies its digest before a specific COMMIT.
            if self.work.cursors[index].is_none_or(|cursor| cursor.op < prefix.op) {
                self.work.cursors[index] = Some(prefix);
            }
        }
        Ok(())
    }

    pub(super) fn schedule_sync(&mut self) -> Result<(), ActorError> {
        assert!(!self.jobs.writes.syncing());
        let ticket = self.driver.begin_sync()?;
        if self.driver.normal().is_some() {
            let barrier = self.journal.begin_pipelined_sync(ticket)?;
            self.jobs.writes.sync(super::PendingSync::Barrier(barrier));
        } else {
            // Fenced drainage admits no later work; it needs no overlap lane.
            self.jobs.start(PendingIo::Sync(self.journal.sync(ticket)?));
        }
        self.work.sync = SyncBatch::default();
        Ok(())
    }

    /// `hold` keeps work that extends the accepted suffix waiting for a due
    /// retention turn, as `held` does for a handover: new proposals, ingress, and a follower's received
    /// data. Work that settles the suffix still runs.
    pub(super) fn schedule_normal(&mut self, now: Duration, hold: bool) -> Result<(), ActorError> {
        let hold = hold || self.work.held;
        let snapshot = require_normal(&self.driver)?.snapshot();
        let primary = self.seat.leads(snapshot.scope.view);
        debug_assert!(self.work.ready.is_none(), "ready admission rides its turn");
        if snapshot.applied != snapshot.committed {
            return self.schedule_apply(primary, now);
        }
        if self.sync_due(now) {
            if !self.jobs.writes.syncing() {
                self.schedule_sync()?;
                // The captured group can sync while another group fills. Keep
                // queued ingress actionable; a full next group pauses below.
                self.ingress.resume();
            }
            return Ok(());
        }
        if self.schedule_donor(false)? {
            return Ok(());
        }
        if !primary && !hold && self.schedule_received()? {
            return Ok(());
        }
        if primary && self.schedule_flow_verification()? {
            return Ok(());
        }
        if primary && self.schedule_replay(now)? {
            return Ok(());
        }
        if !hold {
            if !primary {
                self.work.proposals.fill(&mut self.ingress);
                // A waiting proposal defers due maintenance. No journal
                // command completes once it leaves, so ask for that round now.
                if self.work.proposals.reject_all() != 0 {
                    self.more_work = true;
                }
            } else if let Some(propose) = self.take_proposal(&snapshot)? {
                self.submit_turn(crate::replica_journal::Turn {
                    propose: Some(propose),
                    ..Default::default()
                })?;
                return Ok(());
            }
        }
        // Nothing else moved, so a donor that let this round go first takes it
        // after all: no event would start another one for it. Evidence that
        // waits for its quiet moment does not hold it up.
        self.schedule_donor(true)?;
        // A queued maintenance proposal goes first, and its room comes from
        // journal progress. Queued ingress cannot move before it, so asking
        // for another round would spin. Nor can it in an expansion view; the
        // next view's first schedule resumes it.
        if !hold
            && !snapshot.expanding
            && self.work.proposals.is_idle()
            && self.work.proposals.maintenance().is_none()
        {
            self.ingress.resume();
        }
        Ok(())
    }

    /// Apply the committed suffix. A follower's staged suffix validates in
    /// the same turn, before the apply.
    fn schedule_apply(&mut self, primary: bool, now: Duration) -> Result<(), ActorError> {
        let ticket = self.driver.begin_validation()?;
        // Confirmed identity time must be applied before bounded expiry can
        // make room for a following canonical batch on a full follower.
        let validate = if !primary && !self.sync_due(now) && !self.journal.deduplication_enabled() {
            self.take_received()?
        } else {
            None
        };
        if validate.is_some() {
            return self.submit_turn(crate::replica_journal::Turn {
                validate,
                apply: Some(ticket),
                ..Default::default()
            });
        }
        self.jobs
            .start(PendingIo::Apply(self.journal.apply_committed(ticket)?));
        Ok(())
    }

    fn sync_due(&self, now: Duration) -> bool {
        let full = self.work.sync.fills(self.config.sync_batch_target);
        // `DURABLE` is recovery evidence, never a vote. It waits for a quiet
        // moment, a filled batch, or due maintenance.
        let idle = self.jobs.writes.queued() == 0;
        self.work.sync.needed
            && (full
                || self.evidence_deadline().is_some_and(|at| now >= at)
                || (idle && self.maintenance.due(now)))
    }

    /// When disk-quorum `DURABLE` evidence comes due with no write in flight.
    pub(super) fn evidence_deadline(&self) -> Option<Duration> {
        (self.work.sync.needed && self.jobs.writes.queued() == 0).then(|| {
            self.work.last_persisted.map_or(Duration::ZERO, |at| {
                at.saturating_add(self.config.evidence_quiet)
            })
        })
    }

    fn submit_turn(&mut self, turn: crate::replica_journal::Turn) -> Result<(), ActorError> {
        self.jobs.start(PendingIo::Turn(
            self.journal
                .turn(Box::new(turn))
                .map_err(|rejected| rejected.reason)?,
        ));
        Ok(())
    }
}
