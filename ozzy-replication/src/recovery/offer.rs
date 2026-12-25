//! What a primary offers a voter of its view that fell behind the history
//! it retains.

use ozzy_proto::RequestId;

use super::{RecoveryLog, RecoveryResponse};
use crate::{NormalReplica, Scope, Status, VoterIndex};

impl RecoveryResponse {
    /// The log that `normal`, the primary of `scope`, offers a voter that
    /// installed or installs that view. Such a voter lost nothing and keeps
    /// its promise, so it needs no second answer. A copy that votes for
    /// nothing needs `NormalReplica::recovery_response` from two others.
    ///
    /// An active primary offers what it committed. A later `COMMIT` could
    /// name a position inside an uncommitted tail, and the voter would hold
    /// no digest there. A primary that still waits for the first backup of
    /// its view offers its whole log, as its `START_VIEW` does: it commits
    /// that log only whole, and only once a backup holds it.
    ///
    /// `None` when `normal` is not the primary of exactly `scope`, or
    /// stopped. Its suspicion of its own view does not matter. The adapter
    /// pins the offered log and names the checkpoint it pinned with it.
    pub fn for_voter(normal: &NormalReplica, scope: Scope, nonce: RequestId) -> Option<Self> {
        let snapshot = normal.snapshot();
        let (_, local) = normal.driver_identity();
        if snapshot.status != Status::Normal
            || snapshot.scope != scope
            || local != VoterIndex::primary(scope.view)
            || nonce.as_bytes() == &[0; 16]
        {
            return None;
        }
        Some(Self {
            scope,
            nonce,
            primary: Some(RecoveryLog {
                generation: snapshot.journal.generation,
                accepted: if snapshot.ready_for_appends {
                    snapshot.committed
                } else {
                    snapshot.accepted
                },
                committed: snapshot.committed,
                checkpoint: None,
            }),
        })
    }
}
