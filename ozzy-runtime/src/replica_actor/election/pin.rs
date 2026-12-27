//! The log this voter names in its election messages. The journal keeps that
//! log for the peers while it is pinned.

use super::{LogSource, Scope};
use ozzy_replication::OpNumber;

/// The one log pinned for the peers, and the one that should be.
#[derive(Debug, Default)]
pub(in crate::replica_actor) struct ElectionPin {
    held: Option<LogSource>,
    wanted: Option<Wanted>,
}

#[derive(Debug, Clone, Copy)]
struct Wanted {
    scope: Scope,
    source: LogSource,
    /// A message that names it went nowhere, for want of the pin.
    withheld: bool,
}

/// What the journal has to do before it holds the wanted log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PinStep {
    Release(LogSource),
    Capture(LogSource),
}

impl ElectionPin {
    pub(in crate::replica_actor) const fn wanting(scope: Scope, source: LogSource) -> Self {
        let mut pin = Self {
            held: None,
            wanted: None,
        };
        pin.want(scope, source);
        pin
    }

    /// Pin `source` before this voter reports it in `scope`.
    pub(in crate::replica_actor) const fn want(&mut self, scope: Scope, source: LogSource) {
        self.wanted = Some(Wanted {
            scope,
            source,
            withheld: false,
        });
    }

    /// Whether a message of `scope` that names `source` may go out: only once
    /// the peers can fetch that log.
    pub(in crate::replica_actor) fn allows(&mut self, scope: Scope, source: LogSource) -> bool {
        let withheld = self.held != Some(source);
        self.wanted = Some(Wanted {
            scope,
            source,
            withheld,
        });
        !withheld
    }

    pub(in crate::replica_actor) const fn held(&self) -> Option<LogSource> {
        self.held
    }

    /// Whether the pinned log goes as far as `op`.
    pub(in crate::replica_actor) fn reaches(&self, op: OpNumber) -> bool {
        self.held.is_some_and(|log| log.accepted.op >= op)
    }

    /// The next step towards what `scope` wants pinned, if one is left.
    pub(super) fn next(&mut self, scope: Scope) -> Option<PinStep> {
        self.wanted = self.wanted.filter(|wanted| wanted.scope == scope);
        let source = self.wanted?.source;
        match self.held {
            Some(held) if held == source => None,
            Some(old) => Some(PinStep::Release(old)),
            None => Some(PinStep::Capture(source)),
        }
    }

    /// The journal pinned `source`. `true` when a message waited for that.
    pub(super) fn captured(&mut self, source: LogSource) -> bool {
        self.held = Some(source);
        let wanted = self.wanted.as_mut();
        wanted
            .filter(|wanted| wanted.source == source)
            .is_some_and(|wanted| std::mem::take(&mut wanted.withheld))
    }

    /// The journal let go of `source`. `false` if that was not pinned.
    pub(super) fn released(&mut self, source: LogSource) -> bool {
        self.held.take_if(|held| *held == source).is_some()
    }

    /// The journal gave `source` up by itself. No message names it any more.
    pub(in crate::replica_actor) fn forget(&mut self, source: LogSource) {
        self.held = self.held.filter(|held| *held != source);
        self.wanted = self.wanted.filter(|wanted| wanted.source != source);
    }
}
