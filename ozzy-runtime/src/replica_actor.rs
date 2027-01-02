//! Fixed-voter replication and full-WAL recovery over ordinary OMQ PEER.
//!
//! One task owns protocol state, bounded outboxes, and journal completions. Disk
//! operations never block its receive/timer loop. Native client ingress is opt-in
//! on this PEER endpoint, with
//! credit-bounded offset subscriptions. Client-side routing lives in `replicated`. Local proposals
//! and remote appends share the journal/quorum path.
//!
//! Voter sessions must already be established with independently authenticated voters.
//! For trusted inproc/loopback development, callers may configure explicit static
//! bindings. Routing IDs and the supplied session IDs do not authenticate anyone.

mod arenas;
mod catch_up;
mod config;
mod construct;
mod data;
mod deadline;
mod diagnostics;
mod donors;
pub use diagnostics::{HistoryFailure, HistoryReason};
mod election;
mod error;
pub use error::ActorError;
mod fetching;
mod groups;
pub use groups::{GroupCoordinator, GroupCoordinatorConfig, TopicTopology};
mod history;
mod ids;
mod maintenance;
pub use ids::ActorIds;
mod ingress;
mod io;
mod link;
mod local;
pub use local::{LocalActor, LocalActorConfig};
mod native;
mod normal;
mod periodic;
mod reserved;
pub use native::{
    NativeArenas, NativeIntake, NativeIntakeConfig, NativeIntakeError, NativeReceive,
};
pub use reserved::ProposalArenas;
mod reader_cursor;
#[cfg(test)]
pub(crate) use reader_cursor::Cursor as ReaderCursor;
mod release_turns;
mod response;
mod rest;
mod retention_turns;
mod shared_readers;
pub use shared_readers::SharedReaderConfig;
mod recovery;
mod scheduled;
mod seat;
mod status;
mod vote;
pub use scheduled::{HandoverError, ScheduleError, ScheduledReplica};
mod log_service;
pub use log_service::LogLane;
mod partitions;
pub use partitions::{
    DeferredWakes, PartitionActor, PartitionActors, PartitionError, PartitionStatus,
    SessionReplacement, Stored, Uninserted, Visited,
};
mod routes;
pub use routes::{LeaderMoves, RoutePublicationError, RoutePublisher};

pub use config::{ActorConfig, BackupWaits, MAX_TRANSFER_OPERATIONS, SyncBatchTarget};
pub use recovery::{RecoveryActor, RecoveryTiming, ScheduledRecovery};
use status::SharedStatus;
pub use status::{ActorStatus, CheckpointWait};

pub use ingress::{
    PendingProposal, ProposalOutcome, ProposalReply, ProposalStopped, ProposalSubmitError,
    ProposalSubmitter, UnsubmittedProposal,
};

use std::time::Duration;

use bytes::Bytes;
use omq_tokio::Message;
use ozzy_proto::{LinkSessionId, NodeId};
use ozzy_replication::driver::{Action, CleanStop, DriverError, ReplicaDriver, Suspicion, Timing};
use ozzy_replication::wire::{self, Control, PeerBinding, ReplicaMessage, WireLimits};
use ozzy_replication::{
    Configuration, JournalGeneration, LogSource, NormalReplica, PipelineLimits, Prefix,
    PromiseTicket, ReplicaSnapshot, Scope, StartView,
};

use crate::replica_journal::{AppendBuffer, ProposalBuffer, ReplicaJournal, SubmitError};
use crate::replica_transport::SendClass;
use history::{Lookup, Transfer};
use io::{PendingIo, PendingSync};
use seat::Seat;

/// One mutable protocol owner with journal futures polled on its shard.
#[derive(Debug)]
pub struct ReplicaActor {
    maintenance: maintenance::Turns,
    releases: release_turns::Releases,
    /// Whether the driver's timeouts began, at the first turn.
    timed: bool,
    /// What the copy does about history that its primary retired.
    catch_up: catch_up::CatchUp,
    /// What gives other brokers the history for a new copy. `None` unless
    /// [`Self::enable_recovery`] was called.
    donors: Option<Box<donors::Donors>>,
    seat: Seat,
    config: ActorConfig,
    /// Work found outside a journal observation: received input, a dropped
    /// link, or a published flow snapshot. The next observation reports it.
    more_work: bool,
    driver: ReplicaDriver,
    ids: ActorIds,
    journal: ReplicaJournal,
    link: link::Link,
    /// Encode scratch for the bodies of history that a peer fetched.
    payload: Vec<u8>,
    arenas: arenas::Arenas,
    jobs: io::Jobs,
    /// The driver waits for the journal to persist this. Until then the copy
    /// serves no history to an election.
    promise: Option<PromiseTicket>,
    pin: election::ElectionPin,
    /// The log that the primary of a new view selected, with its sender. A
    /// backup installs it once it found what the two logs share.
    start: Option<(NodeId, StartView)>,
    /// What an election found out about the logs of the voters.
    lookup: Lookup,
    /// The one fetch of history from a voter, this one included: to find out
    /// what two logs share, or to install a selected one.
    transfer: Option<Transfer>,
    /// A resumed primary's log whose end it would not let this backup
    /// fetch: it sends it itself. Never cleared: it matches only that exact
    /// source, and any later log is another source.
    tail_refused: Option<LogSource>,
    /// How much of the selected log the journal staged. `None` unless an
    /// installation began there.
    staged: Option<Prefix>,
    /// The view that the journal persisted last, by a promise or an
    /// installation. The driver may be in a later one already.
    journal_scope: Scope,
    /// The view and writer that the journal published as active. The copy
    /// serves only while this matches the driver's.
    activated: Option<(Scope, JournalGeneration)>,
    vote: vote::Vote,
    status: SharedStatus,
    ingress: ingress::Ingress,
    submitters: Vec<ProposalSubmitter>,
    work: normal::Work,
    rest: rest::Rest,
}

/// Lease a proposal arena with `limits` from `journal`. Both bounds must be
/// nonzero and no larger than `maximum`, the actor's transfer limit.
fn lease_bounded_proposal_buffer(
    journal: &ReplicaJournal,
    limits: PipelineLimits,
    maximum: PipelineLimits,
) -> Result<ProposalBuffer, ActorError> {
    if limits.max_operations == 0
        || limits.max_operations > maximum.max_operations
        || limits.max_body_bytes == 0
        || limits.max_body_bytes > maximum.max_body_bytes
    {
        return Err(ActorError::Limits);
    }
    journal
        .lease_append_buffer_with_limits(limits)
        .map(ProposalBuffer)
        .map_err(ActorError::from)
}

impl ReplicaActor {
    /// Latest observation. Intermediate states between visits are not kept.
    pub fn status(&self) -> ActorStatus {
        self.status.get()
    }

    /// Take one startup-allocated submission lane. Call before moving into `run`.
    pub fn take_submitter(&mut self) -> Option<ProposalSubmitter> {
        self.submitters.pop()
    }

    /// Lease one transfer-sized proposal arena during setup; reuse completions.
    pub fn lease_proposal_buffer(&self) -> Result<ProposalBuffer, SubmitError> {
        self.journal
            .lease_append_buffer_with_limits(self.config.transfer)
            .map(ProposalBuffer)
    }

    /// Reserve a proposal arena smaller than the complete live replication window.
    ///
    /// Both bounds must be nonzero and no larger than this actor's transfer limit.
    /// Each lease still consumes one shared worker-buffer permit until dropped.
    /// Clear/reuse preserves its smaller allocation and limits through rejection,
    /// validation, writes, and quorum replies. History/receive arenas are unchanged.
    /// Use during startup for a known request bound, not once per append.
    pub fn lease_proposal_buffer_with_limits(
        &self,
        limits: PipelineLimits,
    ) -> Result<ProposalBuffer, ActorError> {
        lease_bounded_proposal_buffer(&self.journal, limits, self.config.transfer)
    }

    /// Set `count` proposal arenas aside, each made by its first use. They
    /// have the bounds of [`Self::lease_proposal_buffer_with_limits`].
    pub fn reserve_proposal_arenas(&self, count: usize) -> Result<ProposalArenas, ActorError> {
        ProposalArenas::reserve(&self.journal, count, self.config.transfer)
    }

    async fn shutdown(&mut self) -> Result<(), ActorError> {
        self.stop().await.map(drop)
    }

    /// Shut down, and say whether this was a primary whose whole log was
    /// durable. Nothing is admitted or sent from here on, so that evidence
    /// holds once the journal has drained.
    async fn stop(&mut self) -> Result<Option<CleanStop>, ActorError> {
        let stop = self.driver.clean_stop();
        self.publish_status(false);
        self.ingress.close();
        self.releases.give_up();
        self.journal.shutdown().await.map_err(ActorError::Journal)?;
        Ok(stop)
    }

    fn advance(&mut self, now: Duration) -> Result<(), ActorError> {
        // Work marked during this turn stays for the next observation.
        self.more_work = false;
        self.ingress.begin_round();
        if !std::mem::replace(&mut self.timed, true) {
            // The shard may reach a new actor long after it was built.
            self.driver.begin_timing(now)?;
        }
        self.observe_storage(now)?;
        self.rest_round(now);
        self.maintenance
            .retention
            .observe(self.journal.retention_needs(), now);
        // At most four fixed controls (eight destinations), one history chunk,
        // and one disk submission per iteration. Each chunk has byte/count bounds.
        for _ in 0..4 {
            let Some(action) = self.driver.poll(now)? else {
                break;
            };
            self.action(action)?;
        }
        if let Some(why) = self.driver.take_suspicion() {
            crate::profiling::event(suspected(why));
        }
        self.normal_round(now)?;
        self.donor_round()?;
        let copy = catch_up::Parts {
            seat: self.seat,
            config: &self.config,
            driver: &self.driver,
            link: &mut self.link,
            ids: &mut self.ids,
            staged: self.staged,
            busy: self.jobs.running(),
        };
        self.catch_up.round(copy, now)?;
        self.schedule(now)?;
        self.schedule_tail()?;
        self.retry_transfer(now)?;
        self.ack(now)?;
        self.publish_status(true);
        Ok(())
    }

    fn publish_status(&self, running: bool) {
        let next = ActorStatus {
            scope: self.driver.scope(),
            normal: self.driver.normal().map(NormalReplica::snapshot),
            disk_pending: self.disk_pending(),
            behind: (self.catch_up.lacks_history()).then(|| self.primary()),
            checkpoint_wait: self.catch_up.waits(),
            application_ready: running && self.application_ready(),
            running,
        };
        self.status.set(next);
    }

    fn application_ready(&self) -> bool {
        self.driver.normal().is_some_and(|normal| {
            let snapshot = normal.snapshot();
            snapshot.ready_for_appends
                && self.activated == Some((snapshot.scope, snapshot.journal.generation))
        })
    }

    fn action(&mut self, action: Action) -> Result<(), ActorError> {
        match action {
            Action::PersistPromise(ticket) => {
                assert!(self.promise.is_none());
                let source = LogSource {
                    voter: self.seat.local(),
                    generation: ticket.generation(),
                    accepted: ticket.log().accepted,
                };
                self.pin.want(ticket.scope(), source);
                self.promise = Some(ticket);
            }
            Action::Broadcast(Control::Commit(commit)) => {
                for (voter, _) in self.seat.peers() {
                    self.heartbeat(voter, commit)?;
                }
            }
            Action::Broadcast(control) => {
                let installed = matches!(control, Control::StartView(_));
                for (voter, to) in self.seat.peers() {
                    if !(installed && self.rests(voter)) {
                        self.control(to, control)?;
                    }
                }
            }
            Action::Send { to, message } => {
                self.control(to, message)?;
            }
        }
        Ok(())
    }

    /// Queue one control message. Without a link to `to` it says `false`: the
    /// driver retains and retries its protocol evidence.
    fn control(&mut self, to: NodeId, control: Control) -> Result<bool, ActorError> {
        let Some(session) = self.session(to) else {
            return Ok(false);
        };
        let source = match control {
            Control::DoViewChange(report) => Some(LogSource {
                voter: self.seat.local(),
                generation: report.generation,
                accepted: report.log.accepted,
            }),
            Control::StartView(start) => Some(LogSource {
                voter: self.seat.local(),
                generation: start.generation,
                accepted: start.accepted,
            }),
            _ => None,
        };
        if let Some(source) = source.filter(|_| !self.application_ready())
            && !self.pin.allows(control.scope(), source)
        {
            return Ok(false);
        }
        let class = match control {
            Control::PrepareOk { .. }
            | Control::RestOk { .. }
            | Control::Commit(_)
            | Control::Rest { .. } => SendClass::Progress,
            _ => SendClass::Control,
        };
        let encoded =
            wire::encode_control(self.seat.local(), session, control, &mut self.link.metadata)?;
        self.link.offer_control(to, class, encoded)?;
        Ok(true)
    }

    /// The primary of the current view.
    fn primary(&self) -> NodeId {
        self.seat.primary(self.driver.scope().view)
    }

    /// Whether this copy is the primary of the current view.
    fn leads(&self) -> bool {
        self.seat.leads(self.driver.scope().view)
    }

    fn session(&self, to: NodeId) -> Option<LinkSessionId> {
        let index = self.seat.slot(to)?;
        self.link.bindings[index].map(|_| self.config.sessions[index])
    }

    fn receive(&mut self, message: &Message, now: Duration) -> Result<(), ActorError> {
        let Some((index, binding, frames)) = self.link.route(self.seat.configuration(), message)
        else {
            return Ok(());
        };
        let from = self.seat.voter(index);
        let Ok(decoded) = wire::decode(&frames, binding, self.link.wire_limits) else {
            return Ok(());
        };
        match decoded {
            ReplicaMessage::HistoryRetired(notice) => self.receive_retired(from, notice, now)?,
            ReplicaMessage::Checkpoint(wire::CheckpointMessage::Request(request)) => {
                self.queue_recovery_checkpoint(from, request);
            }
            ReplicaMessage::Flow(flow) => self.receive_flow(index, flow, now)?,
            ReplicaMessage::Control(control) => {
                self.receive_control(from, control, now)?;
                if matches!(control, Control::StartView(_)) {
                    self.vote.request(now);
                }
                self.receive_rest(index, control, now)?;
            }
            ReplicaMessage::FetchOps(request) => self.serve(from, request)?,
            ReplicaMessage::Ops(batch) => self.receive_ops(&batch, now)?,
            ReplicaMessage::Recovery(wire::RecoveryMessage::Request(request)) => {
                self.receive_recovery(index, request, now)?;
            }
            ReplicaMessage::Recovery(wire::RecoveryMessage::State(state))
                if from == self.primary() && self.catch_up.receive_offer(&state, now) =>
            {
                self.driver
                    .observe_primary(from, state.response.scope, now)?;
            }
            ReplicaMessage::HistoryPending(notice) if from == self.primary() => {
                let fetch = self.transfer.map(|transfer| transfer.request.request_id);
                if self.catch_up.receive_pending(&notice, fetch, now) {
                    self.driver.observe_primary(from, notice.scope, now)?;
                    self.driver.history_progress(now)?;
                }
            }
            ReplicaMessage::Checkpoint(wire::CheckpointMessage::Chunk { request, bytes })
                if !self.jobs.running()
                    && self.staged.is_some()
                    && (from, self.driver.scope()) == (request.source.voter, request.scope) =>
            {
                let journal = &mut self.journal;
                if let Some(range) = self.catch_up.receive_range(journal, request, bytes)? {
                    self.jobs.start(range);
                }
            }
            // Nothing asks for the rest.
            ReplicaMessage::HistoryPending(_)
            | ReplicaMessage::Recovery(wire::RecoveryMessage::State(_))
            | ReplicaMessage::Checkpoint(wire::CheckpointMessage::Chunk { .. }) => {}
        }
        Ok(())
    }
}

/// The normal replica. Normal scheduling, flow and replay run only in that role.
fn require_normal(driver: &ReplicaDriver) -> Result<&ozzy_replication::NormalReplica, ActorError> {
    driver
        .normal()
        .ok_or_else(|| DriverError::from(ozzy_replication::ReplicationError::NotNormal).into())
}

/// The event that counts a suspicion.
const fn suspected(why: Suspicion) -> crate::profiling::Event {
    use crate::profiling::Event;
    match why {
        Suspicion::PrimarySilent => Event::SuspectedSilentLeader,
        Suspicion::BackupsSilent => Event::SuspectedSilentFollowers,
        Suspicion::StorageStalled => Event::SuspectedStalledStorage,
        Suspicion::NotDurable => Event::SuspectedNotDurable,
        Suspicion::NotCommitted => Event::SuspectedNotCommitted,
    }
}
