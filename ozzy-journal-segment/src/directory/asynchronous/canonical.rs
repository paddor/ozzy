//! Typed canonical-state recovery on the asynchronous journal.

mod replay;
mod selected;
pub use selected::Candidate;

use super::Journal;
use crate::{CanonicalCheckpointError as CheckpointError, CheckpointLimits};
use ozzy_core::state::{CanonicalState, StateLimits, StateSnapshotLimits};

impl Journal {
    /// Load and validate the exact canonical checkpoint selected by the manifest.
    pub async fn selected_canonical_checkpoint(
        &self,
        state_limits: StateLimits,
        snapshot_limits: StateSnapshotLimits,
        checkpoint_limits: CheckpointLimits,
    ) -> Result<Option<CanonicalState>, CheckpointError> {
        self.healthy()?;
        let Some(reference) = self.manifest.checkpoint else {
            return Ok(None);
        };
        let checkpoint = self
            .open_checkpoint(reference.checkpoint_id, checkpoint_limits)
            .await?;
        if checkpoint.digest != reference.manifest_digest
            || checkpoint.manifest.position != reference.position
        {
            return Err(CheckpointError::SelectionMismatch);
        }
        Ok(Some(
            checkpoint
                .decode_canonical_state(state_limits, snapshot_limits, checkpoint_limits)
                .await?,
        ))
    }
}
