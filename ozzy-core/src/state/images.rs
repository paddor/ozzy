//! Committed/speculative state composition and fail-closed recovery.

mod group;

use std::collections::VecDeque;

use ozzy_journal::operation::OperationBody;
use thiserror::Error;

use super::{
    CanonicalState, IdentityIndex, MemoryIdentityIndex, StateError, StateLimits, TransitionPlan,
};

/// Bounded committed state plus one accepted-only suffix.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalImages<I = MemoryIdentityIndex> {
    committed: CanonicalState,
    speculative: CanonicalState,
    committed_identities: I,
    /// Full speculative identity image, allocated only while a suffix exists.
    speculative_identities: Option<I>,
    pending: VecDeque<TransitionPlan>,
    pending_capacity: usize,
}

/// State transitions validated atomically against one canonical image revision.
#[derive(Debug)]
pub struct PreparedCanonicalGroup {
    expected_revision: u64,
    plans: Vec<TransitionPlan>,
}

impl CanonicalImages {
    /// Create an empty bounded committed/speculative pair.
    pub fn new(
        state_limits: StateLimits,
        identity_capacity: usize,
        pending_capacity: usize,
    ) -> Self {
        let committed = CanonicalState::new(state_limits);
        let committed_identities = MemoryIdentityIndex::new(identity_capacity);
        Self::from_checkpoint(committed, committed_identities, pending_capacity)
    }
}

impl<I> CanonicalImages<I> {
    /// Start at one already validated committed state, with nothing pending.
    pub fn from_checkpoint(
        committed: CanonicalState,
        committed_identities: I,
        pending_capacity: usize,
    ) -> Self {
        Self {
            speculative: committed.clone(),
            speculative_identities: None,
            committed,
            committed_identities,
            pending: VecDeque::new(),
            pending_capacity,
        }
    }
}

impl<I> CanonicalImages<I>
where
    I: IdentityIndex + Clone,
{
    /// Application state through the confirmed canonical prefix.
    pub const fn committed(&self) -> &CanonicalState {
        &self.committed
    }

    /// Application state through accepted, possibly unconfirmed operations.
    pub const fn speculative(&self) -> &CanonicalState {
        &self.speculative
    }

    /// Identity index associated with confirmed application state.
    pub const fn committed_identities(&self) -> &I {
        &self.committed_identities
    }

    /// Identity index associated with accepted application state.
    pub const fn speculative_identities(&self) -> &I {
        match &self.speculative_identities {
            Some(identities) => identities,
            None => &self.committed_identities,
        }
    }

    /// Accepted transitions still awaiting commitment.
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Replace identity storage at one fully committed image without replaying
    /// application state. The caller must verify that the replacement preserves
    /// every old claim and has no claims beyond this exact revision. This method
    /// supplies no storage or replication authority.
    pub fn replace_settled_identity_index(
        &mut self,
        revision: u64,
        identities: I,
    ) -> Result<(), CanonicalImagesError> {
        if !self.pending.is_empty()
            || self.speculative_identities.is_some()
            || self.committed.revision() != revision
            || self.speculative.revision() != revision
        {
            return Err(CanonicalImagesError::RecoveredStateMismatch);
        }
        self.committed_identities = identities;
        Ok(())
    }

    /// Replace the committed and any speculative identity index with ones
    /// derived from them, such as coverage narrowed to retained history. Both
    /// change or neither does. The caller must keep every claim a later lookup
    /// can reach; this supplies no storage or replication authority.
    pub fn map_identity_indexes<E>(
        &mut self,
        mut map: impl FnMut(&I) -> Result<I, E>,
    ) -> Result<(), E> {
        let committed = map(&self.committed_identities)?;
        let speculative = self
            .speculative_identities
            .as_ref()
            .map(&mut map)
            .transpose()?;
        self.committed_identities = committed;
        if speculative.is_some() {
            self.speculative_identities = speculative;
        }
        Ok(())
    }

    /// Validate and install one operation only into the accepted image.
    pub fn admit(
        &mut self,
        op_number: u64,
        body: &OperationBody<'_>,
    ) -> Result<(), CanonicalImagesError> {
        if self.pending.len() >= self.pending_capacity {
            return Err(CanonicalImagesError::PendingCapacity);
        }
        let plan = self
            .speculative
            .prepare(op_number, body, self.speculative_identities())?;
        self.admit_plan(plan)
    }

    fn admit_plan(&mut self, plan: TransitionPlan) -> Result<(), CanonicalImagesError> {
        self.speculative.apply(
            plan.clone(),
            self.speculative_identities
                .get_or_insert_with(|| self.committed_identities.clone()),
        )?;
        self.pending.push_back(plan);
        Ok(())
    }

    /// Apply retained transitions to committed state in operation order.
    pub fn commit_through(&mut self, op_number: u64) -> Result<(), CanonicalImagesError> {
        if op_number < self.committed.revision() {
            return Err(CanonicalImagesError::CommitRegression);
        }
        if op_number > self.speculative.revision() {
            return Err(CanonicalImagesError::CommitBeyondAccepted);
        }
        let count = usize::try_from(op_number - self.committed.revision())
            .map_err(|_| CanonicalImagesError::MissingTransition)?;
        if count > self.pending.len() {
            return Err(CanonicalImagesError::MissingTransition);
        }
        let mut expected = self.committed.revision();
        for plan in self.pending.iter().take(count) {
            expected = expected
                .checked_add(1)
                .ok_or(CanonicalImagesError::MissingTransition)?;
            if plan.op_number() != expected {
                return Err(CanonicalImagesError::MissingTransition);
            }
        }
        let claims = self
            .pending
            .iter()
            .take(count)
            .flat_map(|plan| plan.identity_claims().iter().copied())
            .collect::<Vec<_>>();
        self.committed_identities
            .reserve_validated(&claims)
            .map_err(StateError::from)?;
        for plan in self.pending.drain(..count) {
            self.committed.install_prepared(plan)?;
        }
        if self.pending.is_empty() {
            self.speculative_identities = None;
        }
        Ok(())
    }

    /// Discard every accepted-only transition and return to committed state.
    pub fn discard_suffix(&mut self) {
        self.speculative.clone_from(&self.committed);
        self.speculative_identities = None;
        self.pending.clear();
    }
}

/// Invalid accepted/committed composition or recovery transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum CanonicalImagesError {
    #[error(transparent)]
    /// A canonical application-state transition was rejected.
    State(#[from] StateError),
    #[error("accepted transition capacity exhausted")]
    /// Accepted transition retention is full.
    PendingCapacity,
    #[error("commit position regressed")]
    /// Commitment would move backward.
    CommitRegression,
    #[error("commit position exceeds accepted state")]
    /// Commitment would pass accepted history.
    CommitBeyondAccepted,
    #[error("accepted transition prefix is incomplete")]
    /// A canonical transition required by the prefix is missing.
    MissingTransition,
    #[error("recovered state, identities, and pending plans do not share one boundary")]
    /// Recovered application state does not match its claimed prefix.
    RecoveredStateMismatch,
    #[error("prepared canonical group no longer matches the live image")]
    /// The prepared group belongs to obsolete canonical state.
    StalePreparedGroup,
}
