//! Random overlapping faults, as a Jepsen nemesis draws them: power loss,
//! process kills, pauses, disk stalls and failures, cuts in either
//! direction, connection resets between brokers or to clients, and clock
//! steps. Any two brokers may be down at once, so quorum comes and goes; only safety holds
//! meanwhile. Every fault ends when the drain starts, and the group must then
//! converge. A second plan loses stores and stops brokers in order, so copies
//! recover while others restart and resume.

use crate::{network::BROKERS, seeds::Rng};

/// Fault lengths in ticks: a floor, then an exponential mean, then a cap.
const FLOOR: u64 = 50;
const MEAN: f64 = 400.0;
const CAP: u64 = 1500;
/// A broker that stopped in order starts again within this many ticks,
/// before its peers replace it.
const RESTART: u64 = 15;
/// A reset connection comes back within this many ticks.
const RECONNECT: u64 = 50;
/// At most this many brokers are down, paused, stalled, or failing at once.
const DOWN: usize = 2;
/// Clock steps within the tolerance, and past it, in milliseconds.
const SMALL_STEP: (u64, u64) = (100, 900);
const LARGE_STEP: (u64, u64) = (2_000, 60_000);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Power fails; the broker restarts over what reached media, cut off.
    PowerLoss,
    /// The process dies; the broker restarts over its cache, cut off.
    Kill,
    /// The process runs nothing.
    Pause,
    /// The disk completes nothing.
    Stall,
    /// Every write and sync fails until the broker exits on one and its
    /// supervisor restarts it.
    FailDisk,
    /// Frames to and from the broker stop.
    Isolate,
    /// Frames to the broker stop.
    Deaf,
    /// Frames from the broker stop.
    Mute,
    /// The connection to `peer` drops with its queued frames, then comes
    /// back with a fresh session.
    LinkReset,
    /// Every client connection to the broker drops; clients reconnect at
    /// once with fresh sessions.
    ClientReset,
    /// The host's wall clock steps `offset` from true time, and back when
    /// the fault ends. One host at a time, so two clocks always agree.
    Skew,
    /// The broker stops in order and starts again, cut off.
    Clean,
    /// The stores are gone; the broker restarts to recover them, cut off.
    Lose,
    /// As `Lose`, over stores the operator does not trust.
    Quarantine,
}

/// What a scenario draws its faults from.
#[derive(Debug)]
pub(crate) struct Plan {
    /// Each draw takes one at even odds.
    kinds: &'static [Kind],
    /// Per-tick chance that a new fault starts.
    start: f64,
}

/// Faults that every store survives.
pub(crate) const FAULTS: Plan = Plan {
    kinds: &[
        Kind::PowerLoss,
        Kind::Kill,
        Kind::Pause,
        Kind::Stall,
        Kind::FailDisk,
        Kind::Isolate,
        Kind::Deaf,
        Kind::Mute,
        Kind::LinkReset,
        Kind::ClientReset,
        Kind::Skew,
    ],
    start: 1.0 / 120.0,
};

/// Lost stores among many orderly restarts, which leaders resume their
/// views after, and enough else to change views.
pub(crate) const LOSSES: Plan = Plan {
    kinds: &[
        Kind::Lose,
        Kind::Lose,
        Kind::Quarantine,
        Kind::Clean,
        Kind::Clean,
        Kind::Clean,
        Kind::Clean,
        Kind::Clean,
        Kind::Clean,
        Kind::Clean,
        Kind::Clean,
        Kind::Clean,
        Kind::Clean,
        Kind::PowerLoss,
        Kind::Kill,
        Kind::Isolate,
        Kind::Deaf,
        Kind::Mute,
        Kind::LinkReset,
    ],
    start: 1.0 / 90.0,
};

impl Kind {
    /// Whether it takes its broker down, so it counts against `DOWN` and
    /// excludes other such faults on that broker.
    pub(crate) const fn down(self) -> bool {
        matches!(self, Self::Pause | Self::Stall | Self::FailDisk) || self.restarts()
    }

    /// Whether it restarts its broker, which has no links until it ends.
    pub(crate) const fn restarts(self) -> bool {
        matches!(
            self,
            Self::PowerLoss | Self::Kill | Self::Clean | Self::Lose | Self::Quarantine
        )
    }

    /// Whether it cuts its broker's links.
    pub(crate) const fn cut(self) -> bool {
        matches!(self, Self::Isolate | Self::Deaf | Self::Mute)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Fault {
    pub kind: Kind,
    pub broker: usize,
    /// The other end of a `LinkReset`.
    pub peer: usize,
    /// A `Skew`'s clock offset in milliseconds.
    pub offset: i64,
    pub until: u64,
}

#[derive(Debug)]
pub(crate) struct Chaos {
    rng: Rng,
    plan: &'static Plan,
    pub active: Vec<Fault>,
    /// Faults started, by kind, for failure reports.
    pub started: Vec<(Kind, u64)>,
}

impl Chaos {
    pub(crate) fn new(seed: u64, plan: &'static Plan) -> Self {
        Self {
            rng: Rng::new(seed),
            plan,
            active: Vec::new(),
            started: Vec::new(),
        }
    }

    /// Whether a fault of `kind` holds `broker` now.
    pub(crate) fn holds(&self, broker: usize, kind: Kind) -> bool {
        self.active
            .iter()
            .any(|fault| fault.broker == broker && fault.kind == kind)
    }

    /// Faults that end by `tick`, removed from the active set.
    pub(crate) fn ended(&mut self, tick: u64) -> Vec<Fault> {
        let (ended, active) = self.active.iter().partition(|fault| fault.until <= tick);
        self.active = active;
        ended
    }

    /// Every active fault, removed: the drain heals them all.
    pub(crate) fn end_all(&mut self) -> Vec<Fault> {
        std::mem::take(&mut self.active)
    }

    /// A new fault to start at `tick`, if one is drawn and the rules allow
    /// it. `connected(a, b)` tells whether two brokers have a link to reset.
    /// No store is lost while another copy is `recovering`: nothing brings
    /// back a group with one copy of three.
    pub(crate) fn draw(
        &mut self,
        tick: u64,
        recovering: bool,
        connected: impl Fn(usize, usize) -> bool,
    ) -> Option<Fault> {
        if !self.rng.chance(self.plan.start) {
            return None;
        }
        let kinds = self.plan.kinds;
        let kind = kinds[self.rng.below(kinds.len() as u64) as usize];
        let broker = self.rng.below(BROKERS as u64) as usize;
        let peer = (broker + 1 + self.rng.below(BROKERS as u64 - 1) as usize) % BROKERS;
        let length = match kind {
            Kind::LinkReset => 1 + self.rng.below(RECONNECT),
            Kind::ClientReset => 0,
            Kind::Clean => 1 + self.rng.below(RESTART),
            _ => (FLOOR + self.rng.exponential(MEAN)).min(CAP),
        };
        let down: Vec<usize> = self
            .active
            .iter()
            .filter(|fault| fault.kind.down())
            .map(|fault| fault.broker)
            .collect();
        let allowed = match kind {
            Kind::Lose | Kind::Quarantine if recovering => false,
            _ if kind.down() => !down.contains(&broker) && down.len() < DOWN,
            _ if kind.cut() => !self
                .active
                .iter()
                .any(|fault| fault.broker == broker && fault.kind.cut()),
            Kind::LinkReset => connected(broker, peer),
            Kind::Skew => !self.active.iter().any(|fault| fault.kind == Kind::Skew),
            _ => true,
        };
        if !allowed {
            return None;
        }
        let offset = if kind == Kind::Skew {
            let (low, high) = if self.rng.chance(0.5) {
                SMALL_STEP
            } else {
                LARGE_STEP
            };
            let step = i64::try_from(low + self.rng.below(high - low + 1)).unwrap();
            if self.rng.chance(0.5) { step } else { -step }
        } else {
            0
        };
        let fault = Fault {
            kind,
            broker,
            peer,
            offset,
            until: tick + length,
        };
        match self.started.iter_mut().find(|(known, _)| *known == kind) {
            Some((_, count)) => *count += 1,
            None => self.started.push((kind, 1)),
        }
        if length > 0 {
            self.active.push(fault);
        }
        Some(fault)
    }

    /// Faults started so far.
    pub(crate) fn total(&self) -> u64 {
        self.started.iter().map(|(_, count)| count).sum()
    }
}
