//! Resolve bounded cold identities before entering the synchronous state core.

use std::{cell::RefCell, rc::Rc};

use ahash::AHashMap as HashMap;
use ozzy_core::state::{
    IdentityClaim, IdentityIndex, IdentityIndexError, IdentityKey, MemoryIdentityIndex,
};
use thiserror::Error;

use crate::{
    JournalIdentityHandoffError, JournalIndexError, JournalIndexSnapshot, SegmentReference,
};

/// The indexes of sealed segments, bounded resolved lookups, and the claims
/// that no sealed index of this one covers: those of the active segment, and
/// of segments sealed since the last handoff. Clones share immutable files,
/// not overlays or resolved-key sets.
#[derive(Debug, Clone)]
pub struct Index {
    snapshot: Rc<JournalIndexSnapshot>,
    overlay: MemoryIdentityIndex,
    resolved: RefCell<HashMap<IdentityKey, Option<IdentityClaim>>>,
    lookup_capacity: usize,
}

impl Index {
    /// Bind an exact captured journal index. The claims of the active segment
    /// move to memory.
    pub fn new(snapshot: JournalIndexSnapshot, lookup_capacity: usize) -> Self {
        Self {
            overlay: MemoryIdentityIndex::holding(snapshot.active_claims()),
            snapshot: Rc::new(snapshot.sealed_only()),
            resolved: RefCell::new(HashMap::new()),
            lookup_capacity,
        }
    }

    /// Borrow the captured indexes of sealed segments.
    pub fn snapshot(&self) -> &JournalIndexSnapshot {
        &self.snapshot
    }
    /// Borrow the claims that the captured indexes do not cover.
    pub const fn overlay(&self) -> &MemoryIdentityIndex {
        &self.overlay
    }

    /// Whether no claim of `key` exists, as far as memory alone can tell.
    pub fn lacks(&self, key: IdentityKey) -> bool {
        self.overlay.get(key).is_none() && self.snapshot.lacks_operation(key.operation_id())
    }

    /// Replace the resolved-key set atomically. Failure or cancellation cannot
    /// turn an unresolved key into absence. Each subsequent synchronous lookup
    /// must hit this set or the live overlay; a cold miss is `LookupUnavailable`.
    ///
    /// APPEND retry identity lives in canonical producer state, not this index.
    /// Control operations need at most one key each. Resolve every key in a
    /// group before calling the synchronous core's prepare/check methods.
    pub async fn resolve(&self, keys: &[IdentityKey]) -> Result<(), ResolveError> {
        self.resolved.borrow_mut().clear();
        if keys.len() > self.lookup_capacity {
            return Err(IdentityIndexError::Capacity.into());
        }
        let mut resolved = HashMap::with_capacity(keys.len());
        for &key in keys {
            if resolved.contains_key(&key) {
                continue;
            }
            let claim = if let Some(claim) = self.overlay.get(key) {
                Some(claim)
            } else {
                self.snapshot.identity_claim(key).await?
            };
            resolved.insert(key, claim);
        }
        *self.resolved.borrow_mut() = resolved;
        Ok(())
    }

    /// Drop coverage of history that retirement unreferenced, without reading
    /// files. `first` is the first segment the journal still selects. Sources,
    /// their deletion protection, and overlay claims before it leave, so the
    /// result covers what a snapshot rebuilt over the retained history would.
    pub fn retire_prefix(&self, first: SegmentReference) -> Result<Self, JournalIndexError> {
        let snapshot = self.snapshot.retain_from(first)?;
        let mut overlay = self.overlay.clone();
        overlay.retain_from(first.first_chain.next_op_number());
        Ok(Self {
            snapshot: Rc::new(snapshot),
            overlay,
            resolved: RefCell::new(HashMap::new()),
            lookup_capacity: self.lookup_capacity,
        })
    }

    /// Let `replacement`, a capture of every sealed segment, answer for the
    /// claims it covers. The rest stay in memory. Lineage is checked, and that
    /// the replacement knows each identity that leaves. Resolved negatives
    /// never cross the handoff.
    pub async fn handoff(
        &self,
        replacement: JournalIndexSnapshot,
    ) -> Result<Self, JournalIdentityHandoffError> {
        if replacement.identity() != self.snapshot.identity()
            || replacement.through().op_number < self.snapshot.through().op_number
            || !replacement
                .contains_position(self.snapshot.through())
                .await?
        {
            return Err(JournalIdentityHandoffError::SnapshotMismatch);
        }
        let covered = replacement.through().op_number;
        if self.overlay.claims().any(|claim| {
            claim.op_number <= covered && replacement.lacks_operation(claim.operation_id)
        }) {
            return Err(JournalIdentityHandoffError::ClaimMissing);
        }
        let kept = self.overlay.claims().filter(|it| it.op_number > covered);
        Ok(Self {
            overlay: MemoryIdentityIndex::holding(kept),
            snapshot: Rc::new(replacement),
            resolved: RefCell::new(HashMap::new()),
            lookup_capacity: self.lookup_capacity,
        })
    }
}

impl IdentityIndex for Index {
    fn lookup(&self, key: IdentityKey) -> Result<Option<IdentityClaim>, IdentityIndexError> {
        if let Some(claim) = self.overlay.get(key) {
            return Ok(Some(claim));
        }
        self.resolved
            .borrow()
            .get(&key)
            .copied()
            .ok_or(IdentityIndexError::LookupUnavailable)
    }

    fn check_capacity(&self, additional: usize) -> Result<(), IdentityIndexError> {
        self.overlay.check_capacity(additional)
    }

    fn reserve_validated(&mut self, claims: &[IdentityClaim]) -> Result<(), IdentityIndexError> {
        self.overlay.reserve_validated(claims)
    }
}

#[derive(Debug, Error)]
/// Persistent identity resolution or bounded overlay reservation failed.
pub enum ResolveError {
    #[error(transparent)]
    /// Exact identity lookup or overlay reservation failed.
    Lookup(#[from] JournalIndexError),
    #[error(transparent)]
    /// Exact operation-identity lookup or reservation failed.
    Identity(#[from] IdentityIndexError),
}
