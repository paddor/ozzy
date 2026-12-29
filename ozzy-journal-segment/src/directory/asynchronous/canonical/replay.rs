use super::Journal;
use crate::directory::ReplayError;
use crate::{
    CanonicalRecoveryLimits, CanonicalStateRecoveryError as Error, DecodedOperation,
    JournalIdentityIndex, JournalIndexSnapshot,
};
use ozzy_core::state::{
    CanonicalImagesError, CanonicalState, IdentityClaim, IdentityIndex, IdentityIndexError,
    IdentityKey, TransitionPlan,
};
use ozzy_journal::operation::{
    OperationBody, OperationKind, OperationLimits, decode_append_summary, decode_operation_body,
    decode_resolved_append,
};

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

/// What `op` changes in `state`, which holds all before it, and the identity it
/// claims.
pub(super) async fn plan(
    state: &CanonicalState,
    op: &DecodedOperation<'_>,
    snapshot: &JournalIndexSnapshot,
    limits: OperationLimits,
) -> Result<(TransitionPlan, Resolved), Error> {
    let (number, bytes) = (op.op_number, &op.body);
    let mut resolved = Resolved(None);
    // Records change only positions. They stay packed: the leader unpacked them
    // when it took them in, and their digest was just checked.
    let plan = match op.kind {
        OperationKind::Append => {
            state.prepare_append_summary(number, &decode_append_summary(bytes, limits)?)
        }
        OperationKind::ResolvedAppend => {
            let append = decode_resolved_append(bytes, limits)?;
            state.prepare_resolved_append_summary(number, append.batch.summary, append.results)
        }
        kind => {
            let body = decode_operation_body(kind, bytes, limits)?;
            resolved = Resolved::new(snapshot, &body, state.revision()).await?;
            // Historical progress can refer to the preceding private prefix,
            // never future operations. This does not make that prefix visible.
            state.prepare(number, &body, &resolved)
        }
    };
    Ok((plan.map_err(CanonicalImagesError::from)?, resolved))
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
