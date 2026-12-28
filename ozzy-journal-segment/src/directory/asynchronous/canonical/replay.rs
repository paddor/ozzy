use super::Journal;
use crate::directory::ReplayError;
use crate::{
    CanonicalRecoveryLimits, CanonicalStateRecoveryError as Error, JournalIdentityIndex,
    JournalIndexSnapshot,
};
use ozzy_core::state::{
    CanonicalState, IdentityClaim, IdentityIndex, IdentityIndexError, IdentityKey,
};
use ozzy_journal::operation::OperationBody;

impl Journal {
    /// The selected checkpoint's canonical state, or empty state without one.
    pub(super) async fn initial_canonical_state(
        &self,
        limits: CanonicalRecoveryLimits,
    ) -> Result<CanonicalState, Error> {
        Ok(self
            .selected_canonical_checkpoint(limits.state, limits.snapshot, limits.checkpoint)
            .await?
            .unwrap_or_else(|| CanonicalState::new(limits.state)))
    }
}

/// Identity index over `snapshot`, retaining the configured identities.
pub(super) fn identities(
    snapshot: JournalIndexSnapshot,
    limits: CanonicalRecoveryLimits,
) -> JournalIdentityIndex {
    JournalIdentityIndex::new(
        snapshot,
        limits.retained_identities,
        limits.retained_identities,
    )
}

/// One operation's exact pre-resolved identity. No history-sized overlay and no
/// file access inside `IdentityIndex`. APPEND uses canonical producer state.
pub(super) struct Resolved(Option<(IdentityKey, Option<IdentityClaim>)>);

impl Resolved {
    pub(super) async fn new(
        snapshot: &JournalIndexSnapshot,
        body: &OperationBody<'_>,
        through: u64,
    ) -> Result<Self, Error> {
        let Some(id) = crate::index::operation_id(body) else {
            return Ok(Self(None));
        };
        let key = IdentityKey::operation(id);
        Ok(Self(Some((
            key,
            snapshot.identity_claim_through(key, through).await?,
        ))))
    }
}

impl IdentityIndex for Resolved {
    fn lookup(&self, key: IdentityKey) -> Result<Option<IdentityClaim>, IdentityIndexError> {
        match self.0 {
            Some((resolved, claim)) if key == resolved => Ok(claim),
            _ => Err(IdentityIndexError::LookupUnavailable),
        }
    }
    fn check_capacity(&self, _additional: usize) -> Result<(), IdentityIndexError> {
        Ok(())
    }
    fn check_reserve(&self, claims: &[IdentityClaim]) -> Result<(), IdentityIndexError> {
        // Canonical control operations claim one key, APPEND claims none.
        if claims.len() > 1 {
            return Err(IdentityIndexError::Conflict);
        }
        for claim in claims {
            if self.lookup(claim.key())?.is_some() {
                return Err(IdentityIndexError::Conflict);
            }
        }
        Ok(())
    }
    fn reserve(&mut self, claims: &[IdentityClaim]) -> Result<(), IdentityIndexError> {
        self.check_reserve(claims)
    }
    fn reserve_validated(&mut self, claims: &[IdentityClaim]) -> Result<(), IdentityIndexError> {
        // Preparation checked the claim against the operation floor; an
        // older claim of the same identity may still resolve here.
        if claims.len() > 1 {
            return Err(IdentityIndexError::Conflict);
        }
        Ok(())
    }
}

pub(super) fn finish_replay(result: Result<(), ReplayError<Error>>) -> Result<(), Error> {
    match result {
        Ok(()) => Ok(()),
        Err(ReplayError::Journal(error)) => Err(error.into()),
        Err(ReplayError::Visitor(error)) => Err(error),
    }
}
