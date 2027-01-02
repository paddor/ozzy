//! Quorum-supported timeout suspicion, independent of durable election evidence.

use super::{Action, DriverError, ReplicaDriver, Role};
use crate::wire::Control;
use crate::{Scope, StartViewChange, VoterIndex, VoterSet, Voters};
use ozzy_proto::NodeId;
use std::time::Duration;

/// Why a voter asks the others to leave a normal view: what did not happen
/// for the primary timeout, or for the last two the slow timeout. Of several,
/// the first in this order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Suspicion {
    /// A backup heard nothing from its primary.
    PrimarySilent,
    /// The primary heard neither backup, for twice that time.
    BackupsSilent,
    /// The local storage had work and completed none.
    StorageStalled,
    /// No accepted operation became durable here.
    NotDurable,
    /// No accepted operation was committed.
    NotCommitted,
}

/// Requests to leave a view: timeout suspicions of the current one, and the
/// answers owed to voters asking to leave another.
#[derive(Debug)]
pub(super) struct ViewExit {
    /// Current-view timeout suspicions. Never durable or history-selection votes.
    pub(super) votes: VoterSet,
    /// When each peer's suspicion of the current view last arrived.
    heard_at: Voters<Duration>,
    /// `None` means local suspicion is inactive or was withdrawn after progress.
    pub(super) retry_at: Option<Duration>,
    /// Why this voter began to suspect a view, until the adapter took it.
    raised: Option<Suspicion>,
    /// An older view peers still ask to leave, and which voters asked. This
    /// voter already left it.
    echo: Option<(Scope, VoterSet)>,
    /// Earliest next answer to each voter's request to leave an older view.
    echo_at: Voters<Duration>,
    /// Voters still asking to leave a view older than this voter's durably
    /// promised one. Each gets that view's `START_VIEW_CHANGE`.
    fence_answers: VoterSet,
    /// Voters asking to leave a view newer than this normal voter's. Each gets
    /// a request to leave this view, which it answers with its fence.
    stale_answers: VoterSet,
}

impl Default for ViewExit {
    fn default() -> Self {
        Self {
            votes: VoterSet::EMPTY,
            heard_at: Voters::splat(Duration::ZERO),
            retry_at: None,
            raised: None,
            echo: None,
            echo_at: Voters::splat(Duration::ZERO),
            fence_answers: VoterSet::EMPTY,
            stale_answers: VoterSet::EMPTY,
        }
    }
}

impl ViewExit {
    /// Entering a new view: nobody suspects it yet. It is not durably
    /// promised either, and this voter left the view it would ask others to
    /// leave, so no fence or stale answer is owed.
    pub(super) fn left_view(&mut self) {
        self.votes = VoterSet::EMPTY;
        self.retry_at = None;
        self.fence_answers = VoterSet::EMPTY;
        self.stale_answers = VoterSet::EMPTY;
    }

    /// `local` suspects the current view for the reason `why`. Only the first
    /// one counts until it withdraws.
    pub(super) fn raise(&mut self, local: VoterIndex, why: Suspicion) {
        if !self.votes.contains(local) {
            self.raised = Some(why);
        }
    }

    /// End the suspicion of the current view that `local` raised.
    pub(super) fn withdraw(&mut self, local: VoterIndex) {
        self.votes.remove(local);
        self.retry_at = None;
    }
}

impl ReplicaDriver {
    pub(super) fn receive_exit(
        &mut self,
        voter: VoterIndex,
        scope: Scope,
    ) -> Result<(), DriverError> {
        self.require_healthy()?;
        // Neither a distant wish nor a duplicate from another view is evidence
        // that anyone has entered that view. START_VIEW_CHANGE supplies that fence.
        if scope.view < self.scope().view {
            // This voter left that view, possibly on the sender's own request
            // plus a local timeout, before its suspicion went out. Without
            // support the sender cannot leave until this voter's durable
            // promise lets START_VIEW_CHANGE reach it. After that promise,
            // election traffic carries the newer view while it lasts.
            //
            // A peer that also left the view cannot tell this answer from a
            // request. Answer only the sender, and each sender at most once
            // per retransmission interval, so two such voters fall silent.
            if self.now < self.exit.echo_at[voter] {
                return Ok(());
            }
            if self.promise_pending() {
                self.exit.echo_at[voter] = self.now.saturating_add(self.timing.retransmit);
                let mut asked = match self.exit.echo {
                    Some((old, asked)) if old == scope => asked,
                    _ => VoterSet::EMPTY,
                };
                asked.insert(voter);
                self.exit.echo = Some((scope, asked));
            } else if matches!(self.role, Role::Normal(_) | Role::Installing(_)) {
                // Election traffic stops once a view is normal, and normal
                // traffic carries the view only from its primary. A sender
                // that cannot hear that primary would never learn of the
                // view, and with the primary gone the two survivors could
                // never form another. Answer with this view's durable fence
                // instead, which brings the sender into it.
                self.exit.echo_at[voter] = self.now.saturating_add(self.timing.retransmit);
                self.exit.fence_answers.insert(voter);
            }
            return Ok(());
        }
        if scope.view > self.scope().view {
            // A request to leave a newer view says nothing about this one,
            // but it shows this view is stale. An idle primary has no timeout
            // of its own, and only the newer view's primary would tell it of
            // that view. With that primary gone, the sender could never form
            // a view with it. Ask the sender to leave this view instead: its
            // answer is the newer view's fence, which brings this voter in.
            if matches!(self.role, Role::Normal(_)) && self.now >= self.exit.echo_at[voter] {
                self.exit.echo_at[voter] = self.now.saturating_add(self.timing.retransmit);
                self.exit.stale_answers.insert(voter);
            }
            return Ok(());
        }
        if scope != self.scope() {
            return Ok(());
        }
        if let Some(normal) = self.normal() {
            let snapshot = normal.snapshot();
            if self.timed_out(&snapshot).is_none() {
                self.exit.withdraw(self.local);
            }
        }
        self.exit.heard_at[voter] = self.now;
        self.exit.votes.insert(voter);
        self.advance_if_exit_quorum()
    }

    /// `from` asked for recovery as a nonvoting copy. When it is the primary of the
    /// view this replica elects, it cannot install that view, so suspect the
    /// view now instead of at the election deadline. Leaving the view still
    /// needs a second voter's suspicion.
    ///
    /// A `newcomer` of an expansion never voted in the group. While it
    /// recovers, the other two can form no view without this source, so a
    /// source that leads its expansion view may serve from then on.
    pub fn observe_recovering(
        &mut self,
        from: NodeId,
        newcomer: bool,
        now: Duration,
    ) -> Result<(), DriverError> {
        self.observe_time(now)?;
        self.require_healthy()?;
        let voter = self.configuration.voter_index(from)?;
        if newcomer && voter != self.local {
            let local = self.local;
            match &mut self.role {
                Role::Normal(normal)
                    if normal.resume.expanding(normal.scope().view)
                        && VoterIndex::primary(normal.scope().view) == local =>
                {
                    normal.resume.backup_seen = true;
                }
                Role::Installing(installing)
                    if VoterIndex::primary(installing.ticket().scope().view) == local =>
                {
                    installing.observe_newcomer();
                }
                _ => {}
            }
        }
        if voter != self.local
            && voter == VoterIndex::primary(self.scope().view)
            && matches!(self.role, Role::ViewChanging(_))
        {
            self.request_exit()?;
        }
        Ok(())
    }

    /// Why this voter began to suspect a normal view, once for each time it
    /// did.
    pub const fn take_suspicion(&mut self) -> Option<Suspicion> {
        self.exit.raised.take()
    }

    pub(super) fn request_exit(&mut self) -> Result<(), DriverError> {
        self.exit.retry_at.get_or_insert(self.now);
        self.exit.votes.insert(self.local);
        self.advance_if_exit_quorum()
    }

    fn advance_if_exit_quorum(&mut self) -> Result<(), DriverError> {
        // A suspicious peer repeats its request every retransmission
        // interval. One that recovered goes quiet, so its request lapses
        // instead of helping a later timeout end a healthy view.
        for voter in self.local.others() {
            let heard = self.exit.heard_at[voter];
            if self.now >= heard.saturating_add(self.timing.primary_timeout) {
                self.exit.votes.remove(voter);
            }
        }
        if self.exit.votes.len() >= 2 {
            if self
                .normal()
                .is_none_or(|normal| !normal.snapshot().ready_for_appends)
            {
                self.timers.election_delay = self
                    .timers
                    .election_delay
                    .saturating_mul(2)
                    .min(self.timing.max_election_timeout);
            }
            self.next_view()?;
        }
        Ok(())
    }

    /// Whether this voter heads for a view it has not durably promised. An
    /// installation settles before the promise of a later view begins.
    pub(super) fn promise_pending(&self) -> bool {
        match &self.role {
            Role::ViewChanging(changing) => changing.promised_view() != changing.scope().view,
            Role::Installing(installing) => {
                installing.ticket().scope() != installing.requested_scope()
            }
            Role::Normal(_) | Role::Fenced(_) => false,
        }
    }

    /// Answer one sender's request to leave another view per call: support
    /// for an older view's exit, that view's fence, or this stale view's exit.
    /// The sender retransmits, so a lost answer is repeated after that
    /// interval.
    pub(super) fn exit_echo_action(&mut self) -> Option<Action> {
        if let Some((scope, mut asked)) = self.exit.echo.take()
            && let Some(voter) = asked.pop_first()
        {
            if !asked.is_empty() {
                self.exit.echo = Some((scope, asked));
            }
            return Some(Action::Send {
                to: self.configuration.voter(voter),
                message: Control::ExitView(scope),
            });
        }
        if let Some(voter) = self.exit.fence_answers.pop_first() {
            return Some(Action::Send {
                to: self.configuration.voter(voter),
                message: Control::StartViewChange(StartViewChange {
                    scope: self.scope(),
                }),
            });
        }
        let voter = self.exit.stale_answers.pop_first()?;
        Some(Action::Send {
            to: self.configuration.voter(voter),
            message: Control::ExitView(self.scope()),
        })
    }

    pub(super) fn exit_action(&mut self) -> Option<Action> {
        if self.now < self.exit.retry_at? {
            return None;
        }
        self.exit.retry_at = Some(self.now.saturating_add(self.timing.retransmit));
        Some(Action::Broadcast(Control::ExitView(self.scope())))
    }
}
