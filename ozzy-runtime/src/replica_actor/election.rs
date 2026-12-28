//! The actor's next storage job and what a finished one changes, and among these
//! the disk-gated selection of a log and its installation in an election.

mod pin;

use crate::replica_actor::HistoryReason::ViewInstallation;
use crate::replica_actor::require_normal;
use crate::replica_journal::FetchedHistory;
use ozzy_replication::{
    LogSource, Prefix, ReceivedStart, ReplicationError, Scope, ViewChangeError,
};

pub(super) use pin::ElectionPin;
use pin::PinStep;

use super::catch_up::{self, Resumption};
use super::history::TransferPurpose;
use super::io::{Completed, FetchPurpose};
use super::maintenance::{Maintenance, MaintenanceTurn};
use super::{ActorError, CheckpointWait, DriverError, Duration, PendingIo, ReplicaActor};

impl ReplicaActor {
    /// Start the next owner command in authority order: ready installs,
    /// donor releases, due maintenance, durability, installation, pins, then
    /// normal or election work.
    pub(super) fn schedule(&mut self, now: Duration) -> Result<(), ActorError> {
        if self.pending.is_some() || self.journal.available_command_slots() == 0 {
            return Ok(());
        }
        // Core acceptance already owns these bytes. Install them before any
        // later validation or election action changes the journal image.
        if self.work.ready.is_some() {
            return self.send_ready_turn(now);
        }
        if self.schedule_donor_release()? {
            return Ok(());
        }
        if !self.application_ready() {
            self.releases.give_up();
        }
        // The captured read owns the transfer arena. Normal appends use their
        // own arenas; election/installation waits for its fenced return, but
        // not for memory.
        if !self.application_ready()
            && let Some(replay) = &mut self.pending_replay
        {
            let Some(buffer) = replay.give_up() else {
                return Ok(());
            };
            self.pending_replay = None;
            self.arenas.recycle(buffer)?;
        }
        if self.schedule_release(now)? || self.schedule_held_load(now)? {
            return Ok(());
        }
        let hold = match self.schedule_due_maintenance(now)? {
            MaintenanceTurn::Stop => return Ok(()),
            MaintenanceTurn::Hold => true,
            // Beyond the segments that a leader fills, the suffix also waits
            // for what a turn started. Otherwise records could come faster
            // than retirements free segments, until the store is full.
            MaintenanceTurn::Continue => {
                self.maintenance.retention.in_excess() && self.journal.retention_busy()
            }
        };
        if self.schedule_durability(now)? {
            return Ok(());
        }
        // A cleanup job runs beside writes. Installation, pins, and
        // activation select or publish storage, so they wait for it.
        let cleaning = self.journal.cleaning();
        if !cleaning {
            if self.schedule_offer(now)? {
                return Ok(());
            }
            if let Some(ticket) = self.driver.installation_ticket() {
                return match self.staged {
                    Some(staged) => self.schedule_installation(&ticket, staged),
                    None => self.schedule_begin(&ticket, now),
                };
            }
            if self.schedule_pin()? {
                return Ok(());
            }
        }
        if self.driver.normal().is_some() {
            return self.schedule_activation(now, hold, cleaning);
        }
        if cleaning || self.transfer.is_some() || self.schedule_bridge()? {
            return Ok(());
        }
        self.select_or_install()
    }

    /// Give the oldest due maintenance task a turn once admitted writes
    /// drain.
    fn schedule_due_maintenance(&mut self, now: Duration) -> Result<MaintenanceTurn, ActorError> {
        // A slow maintenance step must not repeatedly win over queued writers.
        let foreground_turn = std::mem::take(&mut self.maintenance.foreground_due);
        let Some(kind) = self
            .due_maintenance(now)
            .filter(|_| self.application_ready())
        else {
            return Ok(MaintenanceTurn::Continue);
        };
        if foreground_turn {
            // Writers go first this round. The due task is no timer any more,
            // and a step that just finished leaves no command to complete, so
            // ask for the next round now.
            self.more_work = true;
            return Ok(MaintenanceTurn::Continue);
        }
        if self.writes_unsettled() {
            return Ok(MaintenanceTurn::Stop);
        }
        if self.work.sync.needed {
            self.schedule_sync()?;
            return Ok(MaintenanceTurn::Stop);
        }
        // A waiting proposal goes first, in this round. Deferring it to the
        // next round would ask for one that does nothing while the proposal
        // cannot move yet.
        if kind == Maintenance::Retention && self.work.proposals.blocks_maintenance() {
            return Ok(MaintenanceTurn::Continue);
        }
        self.maintenance_round(kind, now)?;
        Ok(if self.pending.is_some() {
            MaintenanceTurn::Stop
        } else if kind != Maintenance::Retention {
            MaintenanceTurn::Continue
        } else if self.maintenance.foreground_due {
            // A waiting proposal goes first on the next round. No journal
            // command completes to start it, so ask for it now.
            self.more_work = true;
            MaintenanceTurn::Stop
        } else {
            MaintenanceTurn::Hold
        })
    }

    /// Persist what election evidence needs before a promise. `true` when
    /// scheduling stops here.
    fn schedule_durability(&mut self, now: Duration) -> Result<bool, ActorError> {
        if self.writes_unsettled() && !self.application_ready() {
            return Ok(true);
        }
        // Unsynchronized writes are not durable election evidence. After the
        // background lane drains, synchronize the old view before its promise.
        if (self.driver.election_needs_sync() && self.pending_sync.is_none())
            || (self.work.sync.needed && self.driver.normal().is_none())
        {
            self.schedule_sync()?;
            return Ok(true);
        }
        if self.promise.is_some() && !self.journal.settled() {
            return Ok(true);
        }
        if let Some(ticket) = self.promise {
            if self.catch_up.shortage.holds_manifest(now) {
                return Ok(true);
            }
            self.pending = Some(PendingIo::Promise(self.journal.persist_promise(ticket)?));
            return Ok(true);
        }
        Ok(false)
    }

    /// Stop for the checkpoint that the primary offered, once nothing this
    /// copy did in its old role is unsettled. `true` while that waits.
    fn schedule_offer(&mut self, now: Duration) -> Result<bool, ActorError> {
        let Some(offer) = self.catch_up.offer() else {
            return Ok(false);
        };
        if self.work.sync.needed && self.pending_sync.is_none() {
            self.schedule_sync()?;
        }
        if self.disk_pending() || !self.journal.settled() {
            return Ok(true);
        }
        let timing = &self.config.timing;
        let anchor = offer.primary.and_then(|log| log.checkpoint);
        if anchor.is_some_and(|anchor| !self.journal.admits_checkpoint(&anchor)) {
            self.catch_up.pause(CheckpointWait::Unfit, timing, now);
            return Ok(false);
        }
        // The copy may have received since what it asked for.
        let accepted = self
            .driver
            .normal()
            .map(|normal| normal.snapshot().accepted.op);
        if anchor.is_none_or(|anchor| accepted >= Some(anchor.predecessor.op)) {
            self.catch_up.decline(timing, now);
            return Ok(false);
        }
        let generation = self.ids.generation()?;
        let admitted = self
            .driver
            .install_checkpoint(self.primary(), offer, generation, now);
        let ticket = match admitted {
            Ok(ticket) => ticket,
            Err(DriverError::ViewChange(
                ViewChangeError::StaleOffer
                | ViewChangeError::StoragePending
                | ViewChangeError::InvalidReport,
            )) => {
                self.catch_up.decline(timing, now);
                return Ok(false);
            }
            Err(DriverError::Replication(
                ReplicationError::ScopeMismatch | ReplicationError::WrongRole,
            )) => {
                self.catch_up.end();
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        // The scope stays, so nothing that belongs to the old log goes by
        // itself. The journal gives up what it staged when it begins.
        let arenas = self.work.change_scope(ticket.scope(), now)?;
        for buffer in arenas.into_iter().flatten() {
            self.arenas.recycle(buffer)?;
        }
        self.lookup = super::history::Lookup::default();
        self.transfer = None;
        self.start = None;
        self.staged = None;
        self.catch_up.accepted(&ticket, &offer, &self.config, now);
        Ok(false)
    }

    fn schedule_installation(
        &mut self,
        ticket: &ozzy_replication::InstallTicket,
        staged: Prefix,
    ) -> Result<(), ActorError> {
        if self.driver.scope().view > ticket.scope().view || self.catch_up.relies_on_primary() {
            // What this copy staged ends with its view, or lacks history that
            // only a checkpoint brings back. No disk command remains, and
            // publication has not been submitted. Stop fetching the abandoned
            // source; retain old durable promises.
            self.transfer = None;
            self.pending = Some(PendingIo::Abort(self.journal.abort_installation(*ticket)?));
        } else if !self.catch_up.stages_log() {
            // The checkpoint comes first.
        } else if staged == ticket.accepted() {
            self.pending = Some(PendingIo::Finish(
                self.journal.finish_installation(*ticket)?,
            ));
        } else if self.transfer.is_none() && !self.schedule_bridge()? {
            // A bridge proves a retired staging start first. The local log
            // then supplies what it shares with the source, and nothing after.
            let local = self
                .lookup
                .compatible_local(ticket.source(), self.pin.held(), staged);
            let source = local.map_or(ticket.source(), |(source, _)| source);
            self.start_transfer(ticket.scope(), source, staged, TransferPurpose::Install)?;
            if let (Some((_, through)), Some(transfer)) = (local, &mut self.transfer) {
                let shared = u32::try_from(through.0 - staged.op.0).unwrap_or(u32::MAX);
                transfer.request.max_operations = transfer.request.max_operations.min(shared);
            }
        }
        Ok(())
    }

    /// Drop state of older scopes and pin the wanted election source. `true`
    /// when a pin command started.
    fn schedule_pin(&mut self) -> Result<bool, ActorError> {
        self.lookup.reset_scope(self.driver.scope());
        if self
            .transfer
            .is_some_and(|transfer| transfer.request.scope != self.driver.scope())
        {
            self.transfer = None;
        }
        let Some(step) = self.pin.next(self.driver.scope()) else {
            return Ok(false);
        };
        self.pending = Some(match step {
            PinStep::Release(old) => PendingIo::Release(self.journal.release_history(old)?),
            PinStep::Capture(source) => PendingIo::Capture(self.journal.capture_history(source)?),
        });
        Ok(true)
    }

    fn schedule_activation(
        &mut self,
        now: Duration,
        hold: bool,
        cleaning: bool,
    ) -> Result<(), ActorError> {
        let snapshot = require_normal(&self.driver)?.snapshot();
        if !self.catch_up.shortage.holds_manifest(now)
            && let Ok(ticket) = self.driver.begin_activation()
        {
            // Already active normal cores need no repeated manifest publication.
            if self.activated != Some((snapshot.scope, snapshot.journal.generation)) {
                if cleaning {
                    return Ok(());
                }
                self.pending = Some(PendingIo::Activate(
                    self.journal.activate_installed(ticket)?,
                ));
            }
        }
        if self.pending.is_none() {
            if self.application_ready() {
                self.schedule_normal(now, hold)?;
            } else {
                // The first backup of this view may need the retained log to
                // become one. Its reads must not keep the other one, which may
                // need less, from installing the view.
                let missed = self.donors.as_mut().and_then(|donors| donors.missed.take());
                if let Some((from, request)) = missed {
                    self.serve(from, request)?;
                }
                if self.pending.is_none() {
                    self.schedule_donor(true)?;
                }
            }
        }
        Ok(())
    }

    /// Begin what `ticket` installs, if it is time for it. Nothing is staged,
    /// so a later view needs no abort.
    ///
    /// A restarted backup began rejoining its installed view when the actor
    /// was built, so no later view ever showed. It pins its own log first.
    fn schedule_begin(
        &mut self,
        ticket: &ozzy_replication::InstallTicket,
        now: Duration,
    ) -> Result<(), ActorError> {
        if self.driver.scope().view > ticket.scope().view {
            self.driver.complete_abandon(*ticket, now)?;
            self.more_work = true;
            return Ok(());
        }
        if self.catch_up.relies_on_primary() {
            if self.catch_up.suspends(ticket) {
                self.driver.suspend_installation(*ticket, now)?;
            }
            return Ok(());
        }
        let resumption = self.catch_up.resumption(ticket, now);
        match resumption {
            // The view of a primary without room ends.
            Resumption::Due if self.primary() == self.local => return Ok(()),
            Resumption::Later => return Ok(()),
            Resumption::Due => {
                self.driver.resume_installation(*ticket, now)?;
                self.catch_up.resumed();
            }
            Resumption::Unneeded => {}
        }
        let begins = if ticket.rejoins() {
            !self.schedule_pin()? && self.pin.held() == Some(ticket.source())
        } else {
            resumption == Resumption::Due || self.catch_up.begins(&self.config.timing, now)
        };
        if begins {
            self.pending = Some(PendingIo::Begin(
                self.journal
                    .begin_installation(*ticket, self.config.installation)?,
            ));
        }
        Ok(())
    }

    fn select_or_install(&mut self) -> Result<(), ActorError> {
        let generation = self.ids.generation()?;
        let mut missing = None;
        let lookup = &self.lookup;
        let mut get = |source, expected: Prefix| {
            lookup.evidence(source, expected.op).or_else(|| {
                missing = Some((source, expected));
                None
            })
        };
        let admitted = if self.primary() == self.local {
            self.driver
                .select(&mut get)
                .and_then(|_| self.driver.begin_install(None, generation, |_, _| None))
        } else if let Some((from, start)) = self.start {
            if start.scope != self.driver.scope() {
                self.start = None;
                return Ok(());
            }
            self.driver
                .begin_install(Some(ReceivedStart { from, start }), generation, get)
        } else {
            return Ok(());
        };
        match admitted {
            Ok(ticket) => {
                self.start = None;
                self.staged = None;
                self.pending = Some(PendingIo::Begin(
                    self.journal
                        .begin_installation(ticket, self.config.installation)?,
                ));
            }
            Err(DriverError::ViewChange(ViewChangeError::HistoryMissing)) => {
                // A source that contradicts itself installs nothing here. The
                // view ends at the election deadline.
                if let Some((source, expected)) = missing
                    && !self.lookup.contradicted(source)
                {
                    self.lookup_history(source, expected.op, Some(expected), ViewInstallation)?;
                }
            }
            Err(DriverError::ViewChange(
                ViewChangeError::PromiseRequired
                | ViewChangeError::PromisePending
                | ViewChangeError::StartQuorumMissing
                | ViewChangeError::ReportQuorumMissing
                | ViewChangeError::StoragePending,
            )) => {}
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }

    pub(super) fn complete(
        &mut self,
        completed: Completed,
        now: Duration,
    ) -> Result<(), ActorError> {
        match completed {
            // Diagnostic progress has no replication authority.
            Completed::OrphanCleanup(step) => {
                self.maintenance
                    .complete_orphan_cleanup(step.reclaimed_bytes);
            }
            Completed::MetadataCleanup(step) => {
                self.maintenance
                    .complete_metadata_cleanup(step.reclaimed_bytes);
            }
            Completed::StorageValidation(checked) => {
                self.maintenance.complete_validation(checked.step);
                // Diagnostic work has no authority to alter a newer actor view.
                debug_assert_eq!(checked.step.generation, checked.ticket.generation());
            }
            Completed::RetiredLookup(positions, to, request) => {
                self.complete_retired_lookup(&positions, to, request)?;
            }
            Completed::Retention(turn) => self.complete_retention(turn, now),
            Completed::IdentityRetention(turn) => self.complete_identity_retention(turn, now),
            Completed::RecoveryCheckpoint(chunk, to) => {
                self.complete_recovery_checkpoint(to, chunk)?;
            }
            Completed::RecoveryPin(pin) => self.complete_recovery_pin(&pin, false)?,
            Completed::RecoveryRelease(pin) => self.complete_recovery_pin(&pin, true)?,
            Completed::Fetch(fetched, FetchPurpose::Recovery(to, nonce)) => {
                self.complete_recovery_fetch(to, nonce, fetched)?;
            }
            Completed::Fetch(fetched, FetchPurpose::Serve(to)) => self.send_ops(to, fetched)?,
            Completed::FlowPositions(positions, voter, request) => {
                self.complete_flow_verification(&positions, voter, request, now)?;
            }
            Completed::Range(progress) => {
                self.driver.history_progress(now)?;
                self.catch_up.stored(progress, now);
            }
            Completed::Abort(ticket) => {
                if self.driver.scope().view > ticket.scope().view {
                    self.driver.complete_abandon(ticket, now)?;
                }
                self.staged = None;
                self.activated = None;
            }
            Completed::Refused(why, buffer) => {
                catch_up::refused(self, why, now)?;
                if let Some(buffer) = buffer {
                    self.arenas.recycle(buffer)?;
                }
            }
            Completed::Unpublished => {
                let retry = self.config.timing.primary_timeout;
                self.catch_up.lacks_manifest_room(retry, now);
            }
            completed => self.complete_election(completed, now)?,
        }
        Ok(())
    }

    /// Promise, history pin, lookup, and installation completions; the rest
    /// belong to normal work.
    fn complete_election(&mut self, completed: Completed, now: Duration) -> Result<(), ActorError> {
        match completed {
            Completed::Promise(ticket) => {
                self.promise = None;
                self.catch_up.shortage.published();
                if let Some(donors) = &mut self.donors {
                    donors.clear_pins();
                }
                self.journal_scope = ticket.scope();
                self.driver.complete_promise(ticket)?;
            }
            Completed::Capture(source) => {
                if self.pin.captured(source) {
                    self.driver.evidence_ready(now)?;
                }
            }
            Completed::Release(source) if self.pin.released(source) => {}
            Completed::Release(_) => return Err(ActorError::history(ViewInstallation)),
            Completed::Position(position) => self.complete_position(&position)?,
            Completed::Fetch(fetched, FetchPurpose::Install) => {
                self.complete_install_fetch(fetched, now)?;
            }
            Completed::Begin(ticket) => {
                self.staged = Some(ticket.retained());
                self.catch_up.advanced(now);
            }
            Completed::Chunk(chunk) => {
                if !chunk.prepared().is_empty() {
                    self.driver.validate_install_suffix(chunk.prepared())?;
                }
                self.driver.history_progress(now)?;
                self.catch_up.advanced(now);
                self.staged = Some(chunk.end());
                self.arenas.recycle(chunk.into_buffer())?;
            }
            Completed::Finish(installed) => {
                self.activated = None;
                self.journal_scope = installed.ticket().scope();
                self.driver
                    .complete_installation(installed.ticket(), installed.applied(), now)?;
                self.staged = None;
                self.vote.request(now);
                if installed.ticket().anchor().is_some() {
                    // The log that this voter reported before is gone.
                    self.pin = ElectionPin::default();
                    self.catch_up.end();
                }
            }
            Completed::Activate(ticket) => match self.driver.complete_activation(ticket) {
                Ok(()) => {
                    self.catch_up.shortage.published();
                    self.activated = Some((ticket.scope(), ticket.generation()));
                    self.maintenance.retention.observe_selection(now);
                }
                Err(DriverError::StaleValidation) => {}
                Err(error) => return Err(error.into()),
            },
            completed => self.complete_normal(completed, now)?,
        }
        Ok(())
    }

    fn complete_install_fetch(
        &mut self,
        fetched: FetchedHistory,
        now: Duration,
    ) -> Result<(), ActorError> {
        let ticket = self
            .driver
            .installation_ticket()
            .ok_or_else(|| ActorError::history(ViewInstallation))?;
        let transfer = self
            .transfer
            .take()
            .ok_or_else(|| ActorError::history(ViewInstallation))?;
        // The local source holds every staged predecessor it installs from,
        // and a transfer has room for any operation it holds.
        let waits = fetched.out_of_memory();
        if fetched.request() != transfer.request || (fetched.is_empty() && !waits) {
            return Err(ActorError::history(ViewInstallation));
        }
        let buffer = fetched.into_buffer();
        if self.driver.scope().view > ticket.scope().view {
            self.arenas.recycle(buffer)?;
        } else if waits {
            self.transfer = Some(transfer.again(now.saturating_add(self.config.timing.retransmit)));
            self.arenas.recycle(buffer)?;
        } else {
            self.pending = Some(PendingIo::Chunk(
                self.journal
                    .install_chunk(ticket, buffer)
                    .map_err(|rejected| rejected.reason)?,
            ));
        }
        Ok(())
    }
}
