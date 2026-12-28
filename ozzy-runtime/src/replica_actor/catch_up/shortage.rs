//! What a copy has to store for a change of the leader, when the device has no
//! room for it: its promise, the log of the view, and what activates that. The
//! copy keeps what it had before, and tries again after a while.

use super::{CatchUp, CheckpointWait, Earliest, pause};
use crate::replica_actor::{ActorError, Duration, HistoryReason, ReplicaActor};
use ozzy_replication::{InstallTicket, JournalGeneration};

/// What found no room, and when it is due again.
#[derive(Debug, Default)]
pub(in crate::replica_actor) struct Shortage {
    /// The manifest of a promise or an activation. It stays until one is
    /// published: a copy that is not activated is in the view already.
    manifest: Option<Duration>,
    /// The log of a view. The core has suspended its installation.
    log: Option<(JournalGeneration, Duration)>,
}

impl Shortage {
    /// Whether a manifest that found no room has to wait on.
    pub(in crate::replica_actor) fn holds_manifest(&self, now: Duration) -> bool {
        self.manifest.is_some_and(|at| now < at)
    }

    /// The manifest is published.
    pub(in crate::replica_actor) fn published(&mut self) {
        self.manifest = None;
    }

    pub(super) const fn lacks_manifest(&self) -> bool {
        self.manifest.is_some()
    }

    pub(super) fn deadlines(&self, next: Earliest) -> Earliest {
        next.at(self.manifest).at(self.log.map(|(_, at)| at))
    }
}

/// What to do for an installation with nothing staged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::replica_actor) enum Resumption {
    /// It never lacked room, or goes on already.
    Unneeded,
    Later,
    Due,
}

impl CatchUp {
    /// The manifest of a promise or an activation found no room.
    pub(in crate::replica_actor) fn lacks_manifest_room(&mut self, retry: Duration, now: Duration) {
        self.shortage.manifest = Some(now.saturating_add(retry));
        CheckpointWait::change(&mut self.waits, Some(CheckpointWait::Room));
    }

    /// Whether the installation of `ticket`, which found no room, is due again.
    pub(in crate::replica_actor) fn resumption(
        &self,
        ticket: &InstallTicket,
        now: Duration,
    ) -> Resumption {
        match self.shortage.log {
            Some((generation, at)) if generation == ticket.generation() => {
                if now < at {
                    Resumption::Later
                } else {
                    Resumption::Due
                }
            }
            _ => Resumption::Unneeded,
        }
    }

    /// The installation that waited goes on.
    pub(in crate::replica_actor) fn resumed(&mut self) {
        self.shortage.log = None;
    }
}

/// The journal of `actor` refused a step of an installation, for lack of what
/// `why` names.
pub(in crate::replica_actor) fn refused(
    actor: &mut ReplicaActor,
    why: CheckpointWait,
    now: Duration,
) -> Result<(), ActorError> {
    let ticket = (actor.driver.installation_ticket())
        .ok_or_else(|| ActorError::history(HistoryReason::ViewInstallation))?;
    let of_view = ticket.anchor().is_none();
    if of_view || why == CheckpointWait::Room {
        actor.staged = None;
        actor.transfer = None;
    }
    if of_view {
        suspend(actor, &ticket, why, now)
    } else {
        let timing = &actor.config.timing;
        actor.catch_up.refused(why, timing, now);
        Ok(())
    }
}

/// The log of the view of `ticket` is given up. A backup keeps the view and
/// waits. A primary cannot: nobody else can confirm anything without it. The
/// voter whose log it selected has that whole, so it hands over to that one.
/// Without another one the view ends at the election deadline.
fn suspend(
    actor: &mut ReplicaActor,
    ticket: &InstallTicket,
    why: CheckpointWait,
    now: Duration,
) -> Result<(), ActorError> {
    let source = ticket.source().voter;
    let current = actor.driver.scope() == ticket.scope();
    if current && actor.primary() == actor.local && source != actor.local {
        actor.driver.step_down(source, now)?;
    } else {
        actor.driver.suspend_installation(*ticket, now)?;
    }
    let wait = pause(why, ticket.scope().group_id, &actor.config.timing);
    let catch_up = &mut actor.catch_up;
    catch_up.shortage.log = Some((ticket.generation(), now.saturating_add(wait)));
    CheckpointWait::change(&mut catch_up.waits, Some(why));
    Ok(())
}
