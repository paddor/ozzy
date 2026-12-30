//! What a copy served with, kept while an election decides on its log. A view
//! that selects the same log goes on with it, so a leader change costs the same
//! however much the segments hold.

use super::replay::indexed;
use super::{JournalError, OwnedJournal, PipelineLimits, dedup, held, prefix};
use crate::replica_journal::authority::position;
use ozzy_core::state::{CanonicalImages, CanonicalState};
use ozzy_journal_segment::{
    CanonicalRecoveryCandidate, GroupJournal, JournalIdentityIndex, JournalPartitionIndex,
    Manifest, NoRoom, OperationRun,
};
use ozzy_replication::{OpNumber, Prefix, wire::FetchOps};
use std::collections::VecDeque;

/// All that a copy derived from its log to serve it: from the operations
/// through `accepted`, and from no others.
#[derive(Debug)]
pub(super) struct Served {
    images: CanonicalImages<JournalIdentityIndex>,
    reader: JournalPartitionIndex,
    dedup: Option<dedup::Image>,
    held: Option<held::Held>,
    applied: Prefix,
    pending: VecDeque<Prefix>,
}

/// What a copy that left its view knows of its log.
#[derive(Debug, Default)]
pub(super) enum Stopped {
    #[default]
    Nothing,
    /// The committed state. An installation replays only what follows it.
    Committed(Box<CanonicalState>),
    Served(Box<Served>),
}

/// The log a view selected, private until the view is active.
#[derive(Debug)]
pub(super) enum Selected {
    /// Read and validated after the last committed state.
    Read(Box<CanonicalRecoveryCandidate>),
    /// The log this copy served before, unchanged.
    Served(Box<Served>),
}

impl Served {
    fn accepted(&self) -> Prefix {
        self.pending.back().copied().unwrap_or(self.applied)
    }

    /// Follow the log to the next view, whose writer `journal` has.
    pub(super) fn select(
        mut self: Box<Self>,
        journal: &GroupJournal,
        accepted: Prefix,
    ) -> Result<Selected, JournalError> {
        if self.accepted() != accepted || journal.accepted_position()? != position(accepted) {
            return Err(JournalError::InstallationMismatch);
        }
        self.reader.rebind(journal)?;
        Ok(Selected::Served(self))
    }

    /// Apply the accepted operations through `committed`.
    fn commit_through(&mut self, committed: Prefix) -> Result<(), JournalError> {
        if committed != self.applied && !self.pending.contains(&committed) {
            return Err(JournalError::InstallationMismatch);
        }
        self.images.commit_through(committed.op.0)?;
        if let Some(image) = &mut self.dedup {
            image.index.commit_through(committed.op.0)?;
        }
        let applied = self.pending.partition_point(|it| it.op <= committed.op);
        self.pending.drain(..applied);
        self.applied = committed;
        Ok(())
    }

    /// Serve the log again, all of it committed `through` its end.
    pub(super) fn resume(
        mut self: Box<Self>,
        owner: &mut OwnedJournal,
        through: Prefix,
    ) -> Result<(), JournalError> {
        let writer = owner.journal.ready()?.writer();
        if self.accepted() != through || writer.written_position() != writer.durable_position() {
            return Err(JournalError::InstallationMismatch);
        }
        self.commit_through(through)?;
        owner.images = Some(self.images);
        owner.reader = Some(self.reader);
        owner.dedup.image = self.dedup;
        owner.held = self.held;
        owner.applied = self.applied;
        owner.pending = self.pending;
        owner.check_held()
    }
}

impl Stopped {
    /// The committed state, if it is the one through `applied`.
    pub(super) fn committed(self, applied: Prefix) -> Option<CanonicalState> {
        let state = match self {
            Self::Nothing => return None,
            Self::Committed(state) => *state,
            Self::Served(served) => served.images.committed().clone(),
        };
        (state.revision() == applied.op.0).then_some(state)
    }
}

impl Selected {
    pub(super) fn accepted(&self) -> Prefix {
        match self {
            Self::Read(candidate) => prefix(candidate.accepted_position()),
            Self::Served(served) => served.accepted(),
        }
    }

    /// The state through what was committed before the view.
    pub(super) fn committed(&self) -> &CanonicalState {
        match self {
            Self::Read(candidate) => candidate.committed_images().committed(),
            Self::Served(served) => served.images.committed(),
        }
    }

    /// Know of a commit through `committed`, as every selected log must.
    pub(super) fn commit_through(&mut self, committed: Prefix) -> Result<(), JournalError> {
        if let Self::Served(served) = self {
            served.commit_through(committed)?;
        }
        if self.committed().revision() == committed.op.0 {
            Ok(())
        } else {
            Err(JournalError::InstallationMismatch)
        }
    }
}

/// Stop serving the selected log, which another one may be about to replace.
/// Readers keep the files they hold.
pub(super) fn leave(owner: &mut OwnedJournal) {
    owner.retention.abandon();
    owner.replay.clear();
    owner.check.clear();
    owner.donors = std::array::from_fn(|_| None);
    let dedup = owner.dedup.image.take();
    owner.dedup.clear();
    let held = owner.held.take();
    let pending = std::mem::take(&mut owner.pending);
    if let (Some(images), Some(reader)) = (owner.images.take(), owner.reader.take()) {
        owner.stopped = Stopped::Served(Box::new(Served {
            images,
            reader,
            dedup,
            held,
            applied: owner.applied,
            pending,
        }));
    } else if let Some(selected) = owner.selected.take() {
        owner.stopped = match selected {
            Selected::Read(candidate) => {
                Stopped::Committed(Box::new(candidate.committed_images().committed().clone()))
            }
            Selected::Served(served) => Stopped::Served(served),
        };
    }
}

/// The log of this copy and the index that locates its operations, also while
/// an election decides on it.
fn located(owner: &mut OwnedJournal) -> Option<(&GroupJournal, &mut JournalPartitionIndex)> {
    let journal = owner.journal.unreplaced()?;
    let reader = index(&mut owner.reader, &mut owner.selected, &mut owner.stopped)?;
    Some((journal, reader))
}

fn index<'a>(
    serving: &'a mut Option<JournalPartitionIndex>,
    selected: &'a mut Option<Selected>,
    stopped: &'a mut Stopped,
) -> Option<&'a mut JournalPartitionIndex> {
    match (serving, selected, stopped) {
        (Some(reader), _, _) => Some(reader),
        (None, Some(Selected::Served(served)), _) | (None, None, Stopped::Served(served)) => {
            Some(&mut served.reader)
        }
        _ => None,
    }
}

/// Publish `next`, whose positions are in this copy's log.
pub(super) async fn publish(
    owner: &mut OwnedJournal,
    next: Manifest,
) -> Result<Result<(), NoRoom>, JournalError> {
    let index = index(&mut owner.reader, &mut owner.selected, &mut owner.stopped);
    let journal = owner.journal.ready_mut()?;
    Ok(journal.install_metadata(next, index).await?)
}

/// The position of `op` in this copy's log, if the log holds `end` and the
/// index locates both.
pub(super) async fn position_before(
    owner: &mut OwnedJournal,
    end: Prefix,
    op: OpNumber,
) -> Option<Result<Prefix, JournalError>> {
    let (journal, reader) = located(owner)?;
    let positions = indexed::positions(journal, Some(reader), [end.op, op]).await?;
    match positions {
        Ok((_, [held, position])) if held == Some(end) => position.map(Ok),
        Ok(_) => None,
        Err(error) => Some(Err(error)),
    }
}

/// The operations that `request` asks this copy for, if its log holds the
/// requested source and the index locates them.
pub(super) async fn run(
    owner: &mut OwnedJournal,
    request: &FetchOps,
) -> Option<Result<OperationRun, JournalError>> {
    let (source, predecessor) = (request.source, request.predecessor);
    match position_before(owner, source.accepted, predecessor.op).await? {
        Ok(position) if position == predecessor => {}
        Ok(_) => return None,
        Err(error) => return Some(Err(error)),
    }
    let (journal, reader) = located(owner)?;
    if journal.manifest().identity.replica_node_id != source.voter {
        return None;
    }
    let limits = PipelineLimits {
        max_operations: request.max_operations as usize,
        max_body_bytes: request.max_body_bytes as usize,
    };
    indexed::run(
        journal,
        Some(reader),
        predecessor,
        source.accepted.op,
        limits,
    )
    .map(Ok)
}
