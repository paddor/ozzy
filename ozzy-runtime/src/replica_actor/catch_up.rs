//! A voter that needs history its primary retired takes that primary's
//! checkpoint and log, inside their view.
//!
//! It asks with `RECOVERY`, as a voter. The primary pins its log and offers
//! it. Until then the copy goes on as it was. Then it stops for the offer and
//! stages it beside its own log, which stays selected until the new one is
//! whole. The checkpoint comes first, in ranges, and the log after it comes as
//! for any other installation.
//!
//! What cannot go on ends the attempt, never the shard: the copy keeps its
//! log, says what it waits for, and asks again.

mod patience;
mod shortage;
mod turns;

use super::deadline::Earliest;
use super::fetching::{CheckpointFetch, Repeated};
use super::io::PendingIo;
use super::link::Link;
use super::status::CheckpointWait;
use super::{
    ActorConfig, ActorError, ActorIds, Configuration, Duration, NodeId, NormalReplica, Prefix,
    RecoveryTiming, ReplicaDriver, Scope, SendClass, SubmitError, wire,
};
use crate::replica_journal::{CheckpointProgress, ReplicaJournal};
use ozzy_proto::{GroupId, RequestId};
use ozzy_replication::driver::Timing;
use ozzy_replication::recovery::RecoveryResponse;
use ozzy_replication::wire::{CheckpointRequest, HistoryPending, RecoveryRequest, RecoveryState};
use ozzy_replication::{InstallTicket, JournalGeneration, OpNumber};
use patience::Patience;
pub(super) use shortage::{Resumption, Shortage, refused};
use std::task::{Context, Poll};
use turns::Place;
pub(super) use turns::Turns;

/// Where a copy stands that lacks history its primary retired.
#[derive(Debug)]
pub(super) struct CatchUp {
    behind: Option<Behind>,
    place: Place,
    patience: Patience,
    waits: Option<CheckpointWait>,
    pub(super) shortage: Shortage,
}

#[derive(Debug)]
struct Behind {
    scope: Scope,
    /// The operation before the first one that the primary still has.
    before: OpNumber,
    stage: Stage,
    /// The installation for which the core knows that nothing is staged.
    suspended: Option<JournalGeneration>,
}

#[derive(Debug)]
enum Stage {
    /// Keeps still until `at`, and then until it has its turn. The turn it had
    /// is over once it is `clean`: nothing is staged with it any more.
    Waiting {
        at: Duration,
        clean: bool,
    },
    /// Asks since `since`. Without a request the next one gets a new nonce.
    Asking {
        request: Option<Repeated<RecoveryRequest>>,
        since: Duration,
    },
    /// Has the offer since `since`, and settles its own writes before it stops
    /// for it.
    Offered {
        offer: Box<RecoveryResponse>,
        since: Duration,
    },
    Taking(Box<Taking>),
}

impl Stage {
    /// Ask with a new nonce. The primary refuses one it has seen once the link
    /// was lost, and another source needs another pin anyway.
    const fn ask(now: Duration) -> Self {
        Self::Asking {
            request: None,
            since: now,
        }
    }

    const fn wait(at: Duration) -> Self {
        Self::Waiting { at, clean: false }
    }

    /// When the copy gives up what brought nothing. A slow primary gets some
    /// `patience`. Its own lack of memory ends as soon as `stalled`, before the
    /// copy would vote against its view.
    fn ends(&self, patience: &Patience, stalled: Duration) -> Option<Duration> {
        let (since, patience) = match self {
            Self::Waiting { .. } => return None,
            Self::Asking { since, .. } | Self::Offered { since, .. } => {
                (*since, patience.silence())
            }
            Self::Taking(taking) if taking.short => (taking.since, stalled),
            Self::Taking(taking) => (taking.since, patience.silence()),
        };
        Some(since.saturating_add(patience))
    }
}

/// An offer that the core accepted.
#[derive(Debug)]
struct Taking {
    ticket: Repeated<InstallTicket>,
    /// The checkpoint, until the journal has all of it.
    image: Option<CheckpointFetch>,
    /// When the installation last got further.
    since: Duration,
    /// It has not since then, for want of memory.
    short: bool,
}

/// What a round reads of its replica, or works with.
pub(super) struct Parts<'a> {
    pub(super) configuration: Configuration,
    pub(super) local: NodeId,
    pub(super) config: &'a ActorConfig,
    pub(super) driver: &'a ReplicaDriver,
    pub(super) link: &'a mut Link,
    pub(super) ids: &'a mut ActorIds,
    pub(super) staged: Option<Prefix>,
    /// The journal works on a command.
    pub(super) busy: bool,
}

impl Parts<'_> {
    /// Ask the primary of the view for its checkpoint.
    fn ask(&mut self, request: RecoveryRequest) -> Result<(), ActorError> {
        let primary = self.configuration.primary(request.scope.view);
        let Some(voter) = super::voter_slot(self.configuration, primary)
            .filter(|&voter| self.link.bindings[voter].is_some())
        else {
            return Ok(());
        };
        let encoded = wire::encode_recovery(
            self.local,
            self.config.sessions[voter],
            request,
            &mut self.link.metadata,
            self.link.wire_limits,
        )?;
        self.link
            .offer_control(primary, SendClass::Control, encoded)
    }
}

/// The pace of requests that belongs to a view with these timeouts. A request
/// that brings nothing is given up well inside one election timeout, but only
/// after some repeats: a primary answers those while its journal works on it.
fn pace(timing: &Timing) -> RecoveryTiming {
    let stalled = timing.election_timeout / 2;
    RecoveryTiming {
        initial: timing.retransmit,
        maximum: (stalled / 4).max(timing.retransmit),
        stalled,
    }
}

/// How long the copy of `group` keeps still before it asks again.
fn pause(why: CheckpointWait, group: GroupId, timing: &Timing) -> Duration {
    match why {
        CheckpointWait::Memory => timing.primary_timeout,
        CheckpointWait::Room => super::status::apart(timing.max_election_timeout, group),
        // Only the operator, or a later checkpoint, can change that.
        CheckpointWait::Unfit => timing.max_election_timeout.saturating_mul(8),
    }
}

impl CatchUp {
    pub(super) fn new(timing: &Timing) -> Self {
        Self {
            behind: None,
            place: Place::default(),
            patience: Patience::new(timing),
            waits: None,
            shortage: Shortage::default(),
        }
    }

    /// Take turns with the other copies of the shard.
    pub(super) fn share(&mut self, turns: Turns) {
        self.place = Place::among(turns);
    }

    /// Ready once this copy got the turn that it waits for.
    pub(super) fn poll_turn(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.place.poll_turn(cx)
    }

    /// Whether this copy lacks history that its primary retired.
    pub(super) const fn lacks_history(&self) -> bool {
        self.behind.is_some()
    }

    /// What this copy waits for before it can take a log.
    pub(super) const fn waits(&self) -> Option<CheckpointWait> {
        self.waits
    }

    /// The primary of `scope` retired what follows this copy's log. It has
    /// everything after `before`.
    pub(super) fn fell_behind(
        &mut self,
        scope: Scope,
        before: OpNumber,
        timing: &Timing,
        now: Duration,
    ) {
        if let Some(behind) = self.behind.as_mut().filter(|known| known.scope == scope) {
            behind.before = behind.before.max(before);
            return;
        }
        self.patience = Patience::new(timing);
        self.behind = Some(Behind {
            scope,
            before,
            stage: Stage::wait(now),
            suspended: None,
        });
    }

    /// The link to the primary is a new one, or gone, and with it the pin.
    pub(super) fn relink(&mut self, timing: &Timing, now: Duration) {
        self.patience = Patience::new(timing);
        if let Some(behind) = &mut self.behind
            && !matches!(behind.stage, Stage::Waiting { .. })
        {
            behind.stage = Stage::ask(now);
        }
    }

    /// Whether the copy depends on its primary to go on, but gets no part of
    /// a checkpoint yet. Any sign of that primary then keeps the view.
    pub(super) fn relies_on_primary(&self) -> bool {
        let behind = self.behind.as_ref();
        behind.is_some_and(|behind| !matches!(behind.stage, Stage::Taking(_)))
    }

    /// Ask for what is due, and give up what brings nothing.
    pub(super) fn round(&mut self, mut copy: Parts<'_>, now: Duration) -> Result<(), ActorError> {
        if !self.still_behind(copy.driver) {
            return Ok(());
        }
        self.lose_patience(&copy, now);
        self.wait_for_turn(&copy, now);
        let Some(behind) = &mut self.behind else {
            return Ok(());
        };
        let pace = pace(&copy.config.timing);
        match &mut behind.stage {
            Stage::Taking(taking) if !copy.busy && copy.staged.is_some() => {
                if let Some(image) = &mut taking.image
                    && let Some(range) = image.due(now, pace, || copy.ids.request())?
                {
                    copy.link
                        .ask_checkpoint(copy.configuration, copy.local, copy.config, range)?;
                }
                return Ok(());
            }
            Stage::Taking(_) => return Ok(()),
            Stage::Asking { request, .. } => {
                let request = match request {
                    Some(request) => request,
                    none => none.insert(Repeated::new(
                        RecoveryRequest {
                            scope: behind.scope,
                            request_id: copy.ids.request()?,
                            nonce: copy.ids.request()?,
                            nonvoting: false,
                            newcomer: false,
                        },
                        pace,
                    )),
                };
                if let Some(request) = request.due(now, pace) {
                    copy.ask(request)?;
                }
            }
            Stage::Waiting { .. } | Stage::Offered { .. } => {}
        }
        Ok(())
    }

    /// Whether the copy still lacks history that the primary of its view
    /// retired. If not, it is done here.
    fn still_behind(&mut self, driver: &ReplicaDriver) -> bool {
        let normal = driver.normal().map(NormalReplica::snapshot);
        let Some(behind) = &self.behind else {
            let ready = normal.is_some_and(|normal| normal.ready_for_appends);
            if ready && !self.shortage.lacks_manifest() {
                CheckpointWait::change(&mut self.waits, None);
            }
            return false;
        };
        if behind.scope != driver.scope() {
            // What is staged goes first, and has its turn until then.
            if driver.installation_ticket().is_none() {
                self.end();
            }
            return false;
        }
        let reached = normal.is_some_and(|normal| normal.accepted.op >= behind.before);
        if reached {
            self.end();
        }
        !reached
    }

    /// Ask once the pause is over and it is this copy's turn.
    fn wait_for_turn(&mut self, copy: &Parts<'_>, now: Duration) {
        let Some(behind) = &mut self.behind else {
            return;
        };
        let Stage::Waiting { at, clean } = &mut behind.stage else {
            return;
        };
        if !*clean {
            if copy.staged.is_some() || copy.busy {
                return;
            }
            *clean = true;
            self.place.leave();
        }
        // Two that lack room may each have enough without the other.
        let alone = self.waits == Some(CheckpointWait::Room);
        if now >= *at && self.place.take(alone) {
            behind.stage = Stage::ask(now);
        }
    }

    /// Ask anew when the primary left the copy without anything for too long.
    /// Another copy, with another primary, may go first.
    fn lose_patience(&mut self, copy: &Parts<'_>, now: Duration) {
        let Some(behind) = &mut self.behind else {
            return;
        };
        let short = match &behind.stage {
            // The copy's own storage may take any time.
            Stage::Taking(_) if copy.busy => return,
            Stage::Taking(taking) => taking.short,
            _ => false,
        };
        let timing = &copy.config.timing;
        let end = behind.stage.ends(&self.patience, pace(timing).stalled);
        if end.is_none_or(|end| now < end) {
            return;
        }
        if short {
            self.pause(CheckpointWait::Memory, timing, now);
        } else {
            self.patience.lost(timing, now);
            behind.stage = Stage::wait(now);
        }
    }

    /// Whether `state` answers what this copy asks for. Its sender is the
    /// primary of the view.
    pub(super) fn receive_offer(&mut self, state: &RecoveryState, now: Duration) -> bool {
        let Some(behind) = &mut self.behind else {
            return false;
        };
        let Stage::Asking {
            request: Some(request),
            ..
        } = &behind.stage
        else {
            return false;
        };
        let answers = state.validate_response(request.request()).is_ok()
            && state.response.scope == behind.scope;
        if answers {
            self.patience.served();
            behind.stage = Stage::Offered {
                offer: Box::new(state.response),
                since: now,
            };
        }
        answers
    }

    /// Whether this copy still waits for what the journal of its primary works
    /// on: the request that `notice` names, `fetch` if that is a part of the
    /// log. Then it goes on waiting, but not for ever.
    pub(super) fn receive_pending(
        &mut self,
        notice: &HistoryPending,
        fetch: Option<RequestId>,
        now: Duration,
    ) -> bool {
        let behind = (self.behind.as_mut()).filter(|behind| behind.scope == notice.scope);
        let (asked, since) = match behind.map(|behind| &mut behind.stage) {
            Some(Stage::Asking { request, since }) => {
                let asked = request.as_ref().map(|asked| asked.request().request_id);
                (asked, since)
            }
            // One without memory of its own has nowhere to put the answer.
            Some(Stage::Taking(taking)) if !taking.short => {
                let range = taking.image.as_ref().and_then(CheckpointFetch::outstanding);
                let range = range.map(|range| range.request_id);
                (range.or(fetch), &mut taking.since)
            }
            _ => return false,
        };
        let waits =
            asked == Some(notice.request_id) && self.patience.believes(notice.request_id, now);
        if waits {
            *since = now;
        }
        waits
    }

    /// The offer that this copy has yet to stop for.
    pub(super) fn offer(&self) -> Option<RecoveryResponse> {
        match &self.behind.as_ref()?.stage {
            Stage::Offered { offer, .. } => Some(**offer),
            _ => None,
        }
    }

    /// The core accepted the offer: `ticket` installs it.
    pub(super) fn accepted(
        &mut self,
        ticket: &InstallTicket,
        offer: &RecoveryResponse,
        config: &ActorConfig,
        now: Duration,
    ) {
        if let (Some(behind), Some(anchor)) = (&mut self.behind, ticket.anchor()) {
            behind.stage = Stage::Taking(Box::new(Taking {
                ticket: Repeated::new(*ticket, pace(&config.timing)),
                image: Some(CheckpointFetch::new(
                    ticket.scope(),
                    offer.nonce,
                    ticket.source(),
                    anchor,
                    config.transfer.max_body_bytes,
                )),
                since: now,
                short: false,
            }));
        }
    }

    /// The offer is of no use any more. Ask for another one, not at once.
    pub(super) fn decline(&mut self, timing: &Timing, now: Duration) {
        if let Some(behind) = &mut self.behind {
            behind.stage = Stage::wait(now.saturating_add(timing.retransmit));
        }
    }

    /// Keep still for lack of what `why` names. The log says so once.
    pub(super) fn pause(&mut self, why: CheckpointWait, timing: &Timing, now: Duration) {
        if let Some(behind) = &mut self.behind {
            let group = behind.scope.group_id;
            behind.stage = Stage::wait(now.saturating_add(pause(why, group, timing)));
            CheckpointWait::change(&mut self.waits, Some(why));
        }
    }

    /// Whether the core has yet to learn that nothing is staged for `ticket`.
    pub(super) fn suspends(&mut self, ticket: &InstallTicket) -> bool {
        let generation = Some(ticket.generation());
        (self.behind.as_mut()).is_some_and(|behind| {
            std::mem::replace(&mut behind.suspended, generation) != generation
        })
    }

    fn taking(&mut self) -> Option<&mut Taking> {
        match &mut self.behind.as_mut()?.stage {
            Stage::Taking(taking) => Some(taking),
            _ => None,
        }
    }

    /// Whether the journal should begin the installation at `now`. It is due
    /// again after a while, in case the journal has no memory for it.
    pub(super) fn begins(&mut self, timing: &Timing, now: Duration) -> bool {
        self.taking()
            .is_some_and(|taking| taking.ticket.due(now, pace(timing)).is_some())
    }

    /// Whether an installation may stage the log and finish. One that asks its
    /// primary anew may not, nor one that still needs the checkpoint.
    pub(super) fn stages_log(&self) -> bool {
        match self.behind.as_ref().map(|behind| &behind.stage) {
            None => true,
            Some(Stage::Taking(taking)) => taking.image.is_none(),
            Some(_) => false,
        }
    }

    /// Hand `bytes` to the journal if this copy asked for them with `request`.
    pub(super) fn receive_range(
        &mut self,
        journal: &mut ReplicaJournal,
        request: CheckpointRequest,
        bytes: &[u8],
    ) -> Result<Option<PendingIo>, ActorError> {
        let Some(taking) = self.taking() else {
            return Ok(None);
        };
        let ticket = taking.ticket.request();
        let asked = taking.image.as_ref().and_then(CheckpointFetch::outstanding);
        let inside = ticket.anchor().is_some_and(|anchor| {
            let end = request.offset.checked_add(bytes.len() as u64);
            end.is_some_and(|end| end <= anchor.state_bytes)
        });
        if asked != Some(request) || !inside {
            return Ok(None);
        }
        match journal.install_range(ticket, request.offset, bytes) {
            Ok(completion) => Ok(Some(PendingIo::Range(completion))),
            // The range comes again.
            Err(SubmitError::Full) => {
                taking.short = true;
                Ok(None)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// The journal stored a range of the checkpoint.
    pub(super) fn stored(&mut self, progress: CheckpointProgress, now: Duration) {
        self.advanced(now);
        if let Some(taking) = self.taking() {
            match (&mut taking.image, progress.revision) {
                (image, Some(_)) => *image = None,
                (Some(image), None) => image.stored(progress.through),
                (None, None) => {}
            }
        }
    }

    /// The installation got further.
    pub(super) fn advanced(&mut self, now: Duration) {
        if let Some(taking) = self.taking() {
            taking.since = now;
            taking.short = false;
            self.patience.served();
        }
    }

    /// There was no memory for a step. It is tried again for a while.
    pub(super) fn short_of_memory(&mut self) {
        if let Some(taking) = self.taking() {
            taking.short = true;
        }
    }

    /// The journal refused a step of the installation.
    pub(super) fn refused(&mut self, why: CheckpointWait, timing: &Timing, now: Duration) {
        if why == CheckpointWait::Memory {
            self.short_of_memory();
        } else if self.taking().is_some() {
            self.pause(why, timing, now);
        }
    }

    /// The copy has what it lacked, or its view is over.
    pub(super) fn end(&mut self) {
        self.behind = None;
        self.place.leave();
    }

    /// Add the instants at which a round acts on time alone.
    pub(super) fn deadlines(&self, next: Earliest, timing: &Timing) -> Earliest {
        let next = self.shortage.deadlines(next);
        let Some(behind) = &self.behind else {
            return next;
        };
        let next = next.at(behind.stage.ends(&self.patience, pace(timing).stalled));
        match &behind.stage {
            Stage::Waiting { at, .. } => next.at(*at),
            Stage::Asking { request, .. } => next.at(request.as_ref().map(Repeated::at)),
            Stage::Offered { .. } => next,
            Stage::Taking(taking) => next
                .at(taking.ticket.at())
                .at(taking.image.as_ref().and_then(CheckpointFetch::at)),
        }
    }
}
