//! What a copy served with, kept while an election decides on its log. A view
//! that selects the same log goes on with it, so a leader change costs the same
//! however much the segments hold.

use super::replay::indexed;
use super::tail::Tail;
use super::{JournalError, OwnedJournal, PipelineLimits, dedup, held, prefix};
use crate::replica_journal::authority::position;
use ozzy_core::state::{CanonicalImages, CanonicalState};
use ozzy_journal_segment::{
    CanonicalRecoveryCandidate, GroupJournal, JournalIdentityIndex, JournalPartitionIndex,
    Manifest, NoRoom, OperationRun,
};
use ozzy_replication::{OpNumber, Prefix, wire::FetchOps};

/// What a copy has derived from its log, by its part in the current view.
#[derive(Debug)]
pub(super) enum Standing {
    /// It serves the log: as the primary, as a backup, or as the only copy.
    Serving(Box<Serving>),
    /// It installed the log that a view selected. The view is not active yet.
    Selected(Selected),
    /// It restarted or left its view, and an election decides on its log.
    Stopped(Stopped),
}

/// What every operation of a serving copy goes through.
#[derive(Debug)]
pub(super) struct Serving {
    /// The state through the last applied and the last accepted operation.
    pub(super) images: CanonicalImages<JournalIdentityIndex>,
    /// Where the written records and operations lie.
    pub(super) reader: JournalPartitionIndex,
}

/// All that a copy derived from its log to serve it: from the operations
/// through the end of `tail`, and from no others.
#[derive(Debug)]
pub(super) struct Served {
    serving: Box<Serving>,
    dedup: Option<dedup::Image>,
    held: Option<held::Held>,
    tail: Tail,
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

impl Default for Standing {
    fn default() -> Self {
        Self::Stopped(Stopped::Nothing)
    }
}

impl Standing {
    pub(super) fn serving(&self) -> Option<&Serving> {
        match self {
            Self::Serving(serving) => Some(serving),
            Self::Selected(_) | Self::Stopped(_) => None,
        }
    }

    pub(super) fn serving_mut(&mut self) -> Option<&mut Serving> {
        match self {
            Self::Serving(serving) => Some(serving),
            Self::Selected(_) | Self::Stopped(_) => None,
        }
    }

    pub(super) fn selected(&self) -> Option<&Selected> {
        match self {
            Self::Selected(selected) => Some(selected),
            Self::Serving(_) | Self::Stopped(_) => None,
        }
    }

    pub(super) fn images(&self) -> Option<&CanonicalImages<JournalIdentityIndex>> {
        self.serving().map(|serving| &serving.images)
    }

    pub(super) fn images_mut(&mut self) -> Option<&mut CanonicalImages<JournalIdentityIndex>> {
        self.serving_mut().map(|serving| &mut serving.images)
    }

    pub(super) fn reader(&self) -> Option<&JournalPartitionIndex> {
        self.serving().map(|serving| &serving.reader)
    }

    pub(super) fn reader_mut(&mut self) -> Option<&mut JournalPartitionIndex> {
        self.serving_mut().map(|serving| &mut serving.reader)
    }

    /// The index that locates the log's operations, also while an election
    /// decides on a log that this copy served.
    fn index(&mut self) -> Option<&mut JournalPartitionIndex> {
        match self {
            Self::Serving(serving) => Some(&mut serving.reader),
            Self::Selected(Selected::Served(served)) | Self::Stopped(Stopped::Served(served)) => {
                Some(&mut served.serving.reader)
            }
            Self::Selected(Selected::Read(_)) | Self::Stopped(_) => None,
        }
    }
}

impl Served {
    /// Follow the log to the next view, whose writer `journal` has.
    pub(super) fn select(
        mut self: Box<Self>,
        journal: &GroupJournal,
        accepted: Prefix,
    ) -> Result<Selected, JournalError> {
        if self.tail.accepted() != accepted || journal.accepted_position()? != position(accepted) {
            return Err(JournalError::InstallationMismatch);
        }
        self.serving.reader.rebind(journal)?;
        Ok(Selected::Served(self))
    }

    /// Apply the accepted operations through `committed`.
    fn commit_through(&mut self, committed: Prefix) -> Result<(), JournalError> {
        if !self.tail.contains(committed) {
            return Err(JournalError::InstallationMismatch);
        }
        self.serving.images.commit_through(committed.op.0)?;
        if let Some(image) = &mut self.dedup {
            image.index.commit_through(committed.op.0)?;
        }
        self.tail.apply(committed);
        Ok(())
    }

    /// Serve the log again, all of it committed `through` its end.
    pub(super) fn resume(
        mut self: Box<Self>,
        owner: &mut OwnedJournal,
        through: Prefix,
    ) -> Result<(), JournalError> {
        let writer = owner.journal.ready()?.writer();
        if self.tail.accepted() != through || writer.written_position() != writer.durable_position()
        {
            return Err(JournalError::InstallationMismatch);
        }
        self.commit_through(through)?;
        owner.standing = Standing::Serving(self.serving);
        owner.dedup.image = self.dedup;
        owner.tail = self.tail;
        owner.delayed.put(self.held, owner.standing.images())
    }
}

impl Stopped {
    /// The committed state, if it is the one through `applied`.
    pub(super) fn committed(self, applied: Prefix) -> Option<CanonicalState> {
        let state = match self {
            Self::Nothing => return None,
            Self::Committed(state) => *state,
            Self::Served(served) => served.serving.images.committed().clone(),
        };
        (state.revision() == applied.op.0).then_some(state)
    }
}

impl Selected {
    pub(super) fn accepted(&self) -> Prefix {
        match self {
            Self::Read(candidate) => prefix(candidate.accepted_position()),
            Self::Served(served) => served.tail.accepted(),
        }
    }

    /// The state through what was committed before the view.
    pub(super) fn committed(&self) -> &CanonicalState {
        match self {
            Self::Read(candidate) => candidate.committed_images().committed(),
            Self::Served(served) => served.serving.images.committed(),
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
    let held = owner.delayed.take();
    let applied = Tail::applied_through(owner.tail.applied());
    let tail = std::mem::replace(&mut owner.tail, applied);
    owner.standing = Standing::Stopped(match std::mem::take(&mut owner.standing) {
        Standing::Serving(serving) => Stopped::Served(Box::new(Served {
            serving,
            dedup,
            held,
            tail,
        })),
        Standing::Selected(Selected::Read(candidate)) => {
            Stopped::Committed(Box::new(candidate.committed_images().committed().clone()))
        }
        Standing::Selected(Selected::Served(served)) => Stopped::Served(served),
        Standing::Stopped(stopped) => stopped,
    });
}

/// The log of this copy and the index that locates its operations, also while
/// an election decides on it.
fn located(owner: &mut OwnedJournal) -> Option<(&GroupJournal, &mut JournalPartitionIndex)> {
    let journal = owner.journal.unreplaced()?;
    Some((journal, owner.standing.index()?))
}

/// Publish `next`, whose positions are in this copy's log.
pub(super) async fn publish(
    owner: &mut OwnedJournal,
    next: Manifest,
) -> Result<Result<(), NoRoom>, JournalError> {
    let journal = owner.journal.ready_mut()?;
    Ok(journal
        .install_metadata(next, owner.standing.index())
        .await?)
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
