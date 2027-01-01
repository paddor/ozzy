//! How far a copy applied its log, and what the log accepted since.

use ozzy_replication::Prefix;
use std::collections::VecDeque;

/// The end of one copy's log: its last applied operation and all that follow.
#[derive(Debug)]
pub(super) struct Tail {
    /// The committed images, deduplication, and readers stand here.
    applied: Prefix,
    /// What follows `applied`, in log order. The speculative images have it.
    unapplied: VecDeque<Prefix>,
}

impl Tail {
    /// A log that is applied `through` its end.
    pub(super) fn applied_through(through: Prefix) -> Self {
        Self {
            applied: through,
            unapplied: VecDeque::new(),
        }
    }

    pub(super) fn applied(&self) -> Prefix {
        self.applied
    }

    /// The last operation of the log.
    pub(super) fn accepted(&self) -> Prefix {
        self.unapplied.back().copied().unwrap_or(self.applied)
    }

    /// Whether the log is applied through its end.
    pub(super) fn is_settled(&self) -> bool {
        self.unapplied.is_empty()
    }

    /// Whether `prefix` is the applied one or one that follows it. What lies
    /// further back is no longer known here.
    pub(super) fn contains(&self, prefix: Prefix) -> bool {
        prefix == self.applied || self.unapplied.contains(&prefix)
    }

    /// Take in operations that follow the accepted one, in log order.
    pub(super) fn accept(&mut self, operations: impl IntoIterator<Item = Prefix>) {
        self.unapplied.extend(operations);
    }

    /// Record that the operations through `committed`, which the tail
    /// [contains](Self::contains), are applied.
    pub(super) fn apply(&mut self, committed: Prefix) {
        debug_assert!(self.contains(committed));
        let applied = self.unapplied.partition_point(|it| it.op <= committed.op);
        self.unapplied.drain(..applied);
        self.applied = committed;
    }
}
