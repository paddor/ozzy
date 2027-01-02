//! Retention turn timing shared by the local and replicated actors.

use super::ingress::Proposals;
use super::periodic::Periodic;
use crate::replica_journal::{IdentityRetention, RetentionBasis, RetentionNeeds, RetentionTurn};
use std::time::Duration;

/// The longest time between turns of a partition with a limit.
const LIMITED: Duration = Duration::from_secs(1);

/// The longest time between turns of a partition whose last turn found nothing
/// that time alone could change. Each turn holds up the partition until its
/// writes are on the disk.
const RESTED: Duration = Duration::from_secs(60);

/// How long after a view change that replaced nothing its old manifests go.
const KEPT: Duration = Duration::from_secs(1);

/// Pending retention work: the next settled retention turn, and whether
/// identity expiry owes a bounded step that runs between foreground turns
/// without waiting for a settled journal.
#[derive(Debug, Clone, Copy)]
pub(super) struct RetentionDue {
    schedule: Option<Periodic>,
    /// The configured time between turns.
    interval: Duration,
    /// The policy limits age or bytes, so turns come at least every
    /// [`LIMITED`].
    limited: bool,
    /// A turn reported retention disabled; a repeated step enables it again.
    enabled: bool,
    identities: bool,
    /// The highest floor seen that the partition's owner trimmed to.
    trimmed: ozzy_proto::Offset,
    /// The last [`RetentionNeeds::excess`].
    excess: u64,
    /// Set while turns rest: what the last one went by, and when the next one
    /// is due if that changes.
    rest: Option<(RetentionBasis, Duration)>,
}

/// The retention work to start now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RetentionStep {
    /// A full turn on a settled journal.
    Turn,
    /// One owed identity-expiry step between foreground turns.
    Identities,
}

impl RetentionDue {
    /// The first turn is due one interval after start. `None` disables turns.
    pub(super) fn new(interval: Option<Duration>) -> Self {
        Self {
            schedule: interval.map(Periodic::new),
            interval: interval.unwrap_or_default(),
            limited: false,
            enabled: true,
            identities: false,
            trimmed: ozzy_proto::Offset::ZERO,
            excess: 0,
            rest: None,
        }
    }

    /// Follow what the committed state needs. A policy that starts or stops
    /// to limit the partition changes the time between turns. Once the
    /// partition's owner trimmed past the last floor seen, the segments
    /// below can retire, so a turn is due now. One is also due for each
    /// segment beyond those that a leader fills: a copy that is repaired could
    /// fill the store before its next turn, and then it could not settle for
    /// one. Turns that rest come at their usual time again once what the last
    /// one went by changes.
    pub(super) fn observe(&mut self, needs: Option<RetentionNeeds>, now: Duration) {
        let Some(RetentionNeeds {
            limited,
            trimmed,
            excess,
            basis,
        }) = needs
        else {
            return;
        };
        if let Some((_, due)) = self.rest.take_if(|(rested, _)| *rested != basis)
            && let Some(schedule) = &mut self.schedule
        {
            schedule.hasten(due);
        }
        if limited != self.limited
            && let Some(schedule) = &mut self.schedule
        {
            let interval = if limited {
                self.interval.min(LIMITED)
            } else {
                self.interval
            };
            schedule.pace(interval, now);
            (self.limited, self.enabled) = (limited, true);
        }
        if let Some(floor) = trimmed.filter(|floor| *floor > self.trimmed) {
            self.trimmed = floor;
            self.repeat(now);
        }
        if excess > std::mem::replace(&mut self.excess, excess) {
            self.repeat(now);
        }
    }

    /// A view installed its log. If that `replaced` files, a turn is due once
    /// the view is active, so cleanup frees them even when retention is
    /// unlimited: the device may need the room. Otherwise the turn holds the
    /// journal for little, so clients that waited for the view go first.
    pub(super) fn observe_installation(&mut self, replaced: bool, now: Duration) {
        let kept = now.saturating_add(KEPT);
        if replaced {
            self.repeat(now);
        } else if self.at().is_none_or(|next| next > kept) {
            self.repeat(kept);
        }
    }

    /// Whether the store has more segments than a leader fills.
    pub(super) fn in_excess(&self) -> bool {
        self.excess != 0
    }

    /// When the next turn is due, if any.
    pub(super) fn at(&self) -> Option<Duration> {
        self.schedule
            .filter(|_| self.enabled)
            .map(|schedule| schedule.next())
    }

    pub(super) fn due(&self, now: Duration) -> bool {
        self.at().is_some_and(|at| now >= at)
    }

    /// The step to start now that a turn is due. A settled journal gets a
    /// full turn; otherwise an owed identity step runs if `identities_ready`.
    /// A started step makes the next turn due one interval from `now`.
    pub(super) fn start(
        &mut self,
        now: Duration,
        settled: bool,
        identities_ready: bool,
    ) -> Option<RetentionStep> {
        let step = if settled {
            RetentionStep::Turn
        } else if self.identities && identities_ready {
            RetentionStep::Identities
        } else {
            return None;
        };
        self.identities = false;
        self.rest = None;
        if let Some(schedule) = &mut self.schedule {
            schedule.restart(now);
        }
        Some(step)
    }

    /// Apply a finished retention turn to the schedule and proposals.
    pub(super) fn complete_turn(
        &mut self,
        turn: RetentionTurn,
        now: Duration,
        proposals: &mut Proposals,
    ) {
        if turn.expired_identities != 0 {
            proposals.release_capacity();
        }
        if !turn.enabled {
            self.enabled = false;
        } else if turn.more_work {
            // Identity expiry continues without draining the journal again;
            // record retention repeats its settled turn.
            self.identities = turn.expired_identities != 0;
            self.repeat(now);
        } else if turn.proposal.is_none()
            && let Some((basis, time)) = turn.rest
            && let Some(schedule) = &mut self.schedule
        {
            self.rest = Some((basis, schedule.next()));
            schedule.defer(now.saturating_add(time.min(RESTED).min(self.interval)));
        }
        if let Some(buffer) = turn.proposal {
            proposals.set_maintenance(buffer);
        }
    }

    /// Apply a finished identity-expiry step to the schedule and proposals.
    pub(super) fn complete_identities(
        &mut self,
        turn: IdentityRetention,
        now: Duration,
        proposals: &mut Proposals,
    ) {
        if turn.expired != 0 {
            proposals.release_capacity();
        }
        if turn.more_work {
            self.identities = true;
            self.repeat(now);
        }
        if let Some(buffer) = turn.proposal {
            proposals.set_maintenance(buffer);
        }
    }

    fn repeat(&mut self, now: Duration) {
        if let Some(schedule) = &mut self.schedule {
            self.enabled = true;
            schedule.repeat(now);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn basis(manifest: u64, bytes: u64) -> RetentionBasis {
        RetentionBasis {
            manifest,
            policy: ozzy_journal::operation::RetentionPolicy {
                max_age_millis: None,
                max_bytes: std::num::NonZeroU64::new(bytes),
            },
        }
    }

    #[test]
    fn turns_rest_until_time_or_what_they_go_by_changes() {
        let at = Duration::from_millis;
        let needs = |basis| {
            Some(RetentionNeeds {
                limited: true,
                trimmed: None,
                excess: 0,
                basis,
            })
        };
        let turn = |time| RetentionTurn {
            released: None,
            enabled: true,
            expired_identities: 0,
            more_work: false,
            proposal: None,
            rest: Some((basis(1, 10), time)),
        };
        let mut proposals = Proposals::default();
        let mut rested = |interval, time| {
            let mut due = RetentionDue::new(Some(interval));
            due.observe(needs(basis(1, 10)), Duration::ZERO);
            assert_eq!(due.start(at(1000), true, true), Some(RetentionStep::Turn));
            due.complete_turn(turn(time), at(1010), &mut proposals);
            due
        };
        let hour = Duration::from_secs(3600);
        // The next turn comes when time changes something, never early, and
        // within a minute or the configured time.
        for (interval, time, next) in [
            (hour, at(5000), 6010),
            (hour, at(3), 2000),
            (hour, Duration::MAX, 61010),
            (at(4000), Duration::MAX, 5010),
        ] {
            assert_eq!(rested(interval, time).at(), Some(at(next)));
        }
        // A new segment or another policy brings it back to its usual time.
        for changed in [basis(2, 10), basis(1, 20)] {
            let mut due = rested(hour, Duration::MAX);
            due.observe(needs(basis(1, 10)), at(1500));
            assert_eq!(due.at(), Some(at(61010)));
            due.observe(needs(changed), at(1500));
            assert_eq!(due.at(), Some(at(2000)));
            due.observe(needs(basis(3, 30)), at(1600));
            assert_eq!(due.at(), Some(at(2000)));
        }
    }

    #[test]
    fn a_policy_that_starts_to_limit_a_partition_brings_its_turns_forward() {
        let at = Duration::from_secs;
        let needs = |limited| {
            Some(RetentionNeeds {
                limited,
                trimmed: None,
                excess: 0,
                basis: basis(1, 10),
            })
        };
        let mut due = RetentionDue::new(Some(at(200)));
        due.observe(None, at(1));
        due.observe(needs(false), at(2));
        assert_eq!(due.at(), Some(at(200)));
        due.observe(needs(true), at(3));
        assert_eq!(due.at(), Some(at(4)));
        // The policy stays, so the turns keep their own time.
        due.observe(needs(true), at(4));
        assert_eq!(due.start(at(4), true, true), Some(RetentionStep::Turn));
        assert_eq!(due.at(), Some(at(5)));
        due.observe(needs(false), at(5));
        assert_eq!(due.start(at(5), true, true), Some(RetentionStep::Turn));
        assert_eq!(due.at(), Some(at(205)));
        // Each segment too many brings one turn forward.
        for (excess, next) in [(1, 6), (1, 205), (2, 6), (1, 205), (0, 205)] {
            let needs = needs(false).map(|needs| RetentionNeeds { excess, ..needs });
            due.observe(needs, at(6));
            assert_eq!(due.at(), Some(at(next)), "{excess}");
            if next == 6 {
                assert_eq!(due.start(at(5), true, true), Some(RetentionStep::Turn));
            }
        }
        // An installation brings the next turn forward, never back.
        due.observe_installation(false, at(10));
        assert_eq!(due.at(), Some(at(11)));
        due.observe_installation(false, at(12));
        assert_eq!(due.at(), Some(at(11)));
        due.observe_installation(true, at(10));
        assert_eq!(due.at(), Some(at(10)));
        // Without a schedule, none starts.
        let mut never = RetentionDue::new(None);
        never.observe(needs(true), at(1));
        assert_eq!(never.at(), None);
    }
}
