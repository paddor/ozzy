//! Group validation against staged identities, and installation of the result.

use ozzy_journal::operation::{AppendBatchSummary, AppendResults, AppendSummary, OperationBody};

use super::super::{
    CanonicalState, IdentityClaim, IdentityIndex, IdentityIndexError, IdentityKey,
    MemoryIdentityIndex, StateError, TransitionPlan, excerpt::Reads,
};
use super::{CanonicalImages, CanonicalImagesError, PreparedCanonicalGroup};

impl<I: IdentityIndex> CanonicalImages<I> {
    /// Validate a group without cloning retained identity history.
    ///
    /// The returned plans remain valid only while this image stays unchanged.
    /// Installation can still fail if the backing identity index becomes
    /// unavailable after validation. Callers that already made an external
    /// effect durable must fence and recover after such an error.
    pub fn prepare_group(
        &self,
        operations: &[(u64, OperationBody<'_>)],
    ) -> Result<PreparedCanonicalGroup, CanonicalImagesError> {
        self.prepare_group_with(
            &operations.iter(),
            |reads, (_, body)| reads.operation(body),
            |(number, body), candidate, identities| candidate.prepare(*number, body, identities),
        )
    }

    /// Validate schema-checked append groups without materializing record tables.
    /// The same revision, capacity, and atomic-install rules apply as for typed bodies.
    pub fn prepare_append_group(
        &self,
        operations: &[(u64, AppendSummary)],
    ) -> Result<PreparedCanonicalGroup, CanonicalImagesError> {
        self.prepare_group_with(
            &operations.iter(),
            |reads, (_, summary)| {
                for batch in summary.batches() {
                    reads.append(batch, 1);
                }
            },
            |(number, summary), candidate, _| candidate.prepare_append_summary(*number, summary),
        )
    }

    /// Validate resolved attempt metadata without materializing stored payloads.
    /// The caller must validate every summary and result against its exact body.
    pub fn prepare_resolved_append_group(
        &self,
        bodies: &[(u64, AppendBatchSummary, AppendResults<'_>)],
    ) -> Result<PreparedCanonicalGroup, CanonicalImagesError> {
        self.prepare_group_with(
            &bodies.iter(),
            |reads, (_, batch, results)| reads.append(batch, results.runs().count()),
            |&(number, batch, results), candidate, _| {
                candidate.prepare_resolved_append_summary(number, batch, results)
            },
        )
    }

    /// Plan every item against the effect of those before it. `read` names the
    /// state an item depends on, `prepare` validates one item.
    fn prepare_group_with<T>(
        &self,
        items: &(impl ExactSizeIterator<Item = T> + Clone),
        read: impl Fn(&mut Reads, T),
        mut prepare: impl FnMut(
            T,
            &CanonicalState,
            &StagedIdentityIndex<'_, I>,
        ) -> Result<TransitionPlan, StateError>,
    ) -> Result<PreparedCanonicalGroup, CanonicalImagesError> {
        let count = items.len();
        if self.pending.len().saturating_add(count) > self.pending_capacity {
            return Err(CanonicalImagesError::PendingCapacity);
        }
        // Later operations see earlier ones through a copy of what they read.
        let mut changed = None;
        let mut identities = self.speculative_identities();
        let mut plans = Vec::with_capacity(count);
        for (index, item) in items.clone().enumerate() {
            let candidate = changed.as_ref().unwrap_or(&self.speculative);
            let plan = prepare(item, candidate, &identities)?;
            // Nothing reads the state after the last item, so that one is only
            // checked. A group of one copies nothing.
            if index + 1 == count {
                identities
                    .check_capacity(plan.identity_claims().len())
                    .map_err(StateError::from)?;
            } else {
                changed
                    .get_or_insert_with(|| {
                        let mut reads = Reads::default();
                        items.clone().for_each(|item| read(&mut reads, item));
                        reads.excerpt(&self.speculative)
                    })
                    .apply(plan.clone(), &mut identities)?;
            }
            plans.push(plan);
        }
        Ok(PreparedCanonicalGroup {
            expected_revision: self.speculative.revision(),
            plans,
        })
    }

    /// Install one previously validated group into the speculative image.
    pub fn install_prepared_group(
        &mut self,
        prepared: PreparedCanonicalGroup,
    ) -> Result<(), CanonicalImagesError> {
        if self.speculative.revision() != prepared.expected_revision
            || self.pending.len().saturating_add(prepared.plans.len()) > self.pending_capacity
        {
            return Err(CanonicalImagesError::StalePreparedGroup);
        }
        let claims = prepared
            .plans
            .iter()
            .flat_map(|plan| plan.identity_claims().iter().copied())
            .collect::<Vec<_>>();
        self.speculative_identities()
            .check_capacity(claims.len())
            .and_then(|()| self.pending_identities.reserve_validated(&claims))
            .map_err(StateError::from)?;
        for plan in prepared.plans {
            self.speculative.install_prepared_copy(&plan)?;
            self.pending.push_back(plan);
        }
        Ok(())
    }
}

/// The accepted image's identities: committed claims under those of the
/// accepted suffix, and of the operations being prepared. The newest wins.
#[derive(Debug)]
pub struct StagedIdentityIndex<'a, I> {
    committed: &'a I,
    pending: &'a MemoryIdentityIndex,
    claims: MemoryIdentityIndex,
}

impl<'a, I> StagedIdentityIndex<'a, I> {
    pub(super) fn new(committed: &'a I, pending: &'a MemoryIdentityIndex) -> Self {
        Self {
            committed,
            pending,
            claims: MemoryIdentityIndex::new(usize::MAX),
        }
    }
}

impl<I: IdentityIndex> IdentityIndex for StagedIdentityIndex<'_, I> {
    fn lookup(&self, key: IdentityKey) -> Result<Option<IdentityClaim>, IdentityIndexError> {
        match self.claims.get(key).or_else(|| self.pending.get(key)) {
            Some(claim) => Ok(Some(claim)),
            None => self.committed.lookup(key),
        }
    }

    fn check_capacity(&self, additional: usize) -> Result<(), IdentityIndexError> {
        let uncommitted = self.pending.len().saturating_add(self.claims.len());
        self.committed
            .check_capacity(uncommitted.saturating_add(additional))
    }

    fn reserve_validated(&mut self, claims: &[IdentityClaim]) -> Result<(), IdentityIndexError> {
        self.check_capacity(claims.len())?;
        self.claims.reserve_validated(claims)
    }
}
