//! Checkpoint import: imported state published with the staged suffix.

use super::{Error, Installer, Journal};
use crate::checkpoint::asynchronous::Checkpoint;
use crate::{CanonicalOperation, Digest, LogPosition, Manifest, NoRoom};
use std::path::{Path, PathBuf};

/// Privately decoded state to publish under destination-local store identity.
#[derive(Debug)]
pub struct CanonicalCheckpointImport<'a> {
    /// Fresh destination-local checkpoint artifact identity.
    pub id: ozzy_proto::CheckpointId,
    /// Exact original history prefix, independently checked against retained bytes.
    pub position: LogPosition,
    /// Complete original image, including its independent identity section.
    pub image: &'a super::super::CheckpointInbox,
    /// Live canonical metadata bounds for private validation.
    pub state_limits: ozzy_core::state::StateLimits,
    /// Independent byte and name bounds for the core snapshot section.
    pub snapshot_limits: ozzy_core::state::StateSnapshotLimits,
}

impl Installer {
    /// Publish checkpoint state plus required retained operations in one final
    /// selection. Its source metadata and chunk files remain unselected until
    /// complete. Dropping this future leaves the original store selected. Lack of
    /// room leaves an installer that can only be aborted.
    pub async fn finish_with_checkpoint(
        self,
        import: CanonicalCheckpointImport<'_>,
    ) -> Result<Result<Journal, NoRoom<Box<Self>>>, Error> {
        if !self.checkpoint_seen || self.checkpoint_position != Some(import.position) {
            return Err(Error::IncompleteSuffix);
        }
        import
            .image
            .require_owner(self.journal.root(), self.journal.manifest.identity)?;
        let mut budget = crate::cooperative::Budget::default();
        let mut decoder = ozzy_core::checkpoint::Decoder::new(
            import.image.state_bytes(),
            import.snapshot_limits.max_snapshot_bytes,
        );
        let mut reader = import.image.stream()?;
        while let Some(bytes) = reader.next(64 * 1024).await? {
            decoder.push(&bytes, |_| Ok(()), |_, _| Ok(()))?;
            budget.charge(bytes.len()).await;
        }
        if !reader.is_verified() {
            return Err(Error::IncompleteSuffix);
        }
        let (layout, bytes) = decoder.finish()?;
        let state = ozzy_core::state::CanonicalState::decode_snapshot_cooperative(
            &bytes,
            import.state_limits,
            import.snapshot_limits,
            async |bytes| budget.charge(bytes).await,
        )
        .await?;
        layout.validate_state(&state)?;
        if state.revision() != import.position.op_number {
            return Err(Error::IncompleteSuffix);
        }
        drop(state);
        drop(bytes);
        Box::pin(self.finish_selection(Some(import))).await
    }
}

impl CanonicalCheckpointImport<'_> {
    /// Copy the received image into a checkpoint of the published, unselected
    /// `source` manifest. `staged` names its directory until it is complete.
    pub(super) async fn build(
        &self,
        journal: &Journal,
        source: &Manifest,
        digest: Digest,
        staged: &mut Option<PathBuf>,
    ) -> Result<Checkpoint, Error> {
        let spec = crate::CheckpointSpec {
            group_id: source.identity.group_id,
            store_id: source.identity.store_id,
            checkpoint_id: self.id,
            position: self.position,
            configuration_epoch: source.configuration_epoch,
            source_manifest_generation: source.generation,
            source_manifest_digest: digest,
            state_schema_digest: ozzy_core::state::canonical_state_schema_digest(),
            chunk_bytes: journal.limits.checkpoint.max_chunk_bytes,
        };
        let prepared = crate::checkpoint::asynchronous::PreparedBuild::new(
            crate::checkpoint::asynchronous::BuildConfig {
                access: journal.access.clone(),
                root: journal.root().to_owned(),
                spec,
                limits: journal.limits.checkpoint,
                io_bytes: journal.limits.io.chunk_bytes,
                listing: (
                    journal.limits.directory_entries,
                    journal.limits.directory_name_bytes,
                ),
            },
            self.image.state_bytes(),
        )?;
        let mut builder = prepared.start().await?;
        *staged = builder.staged().map(Path::to_path_buf);
        let mut reader = self.image.stream()?;
        while let Some(bytes) = reader.next(builder.fragment_bytes()).await? {
            builder.push(&bytes).await?;
        }
        if !reader.is_verified() {
            return Err(Error::IncompleteSuffix);
        }
        let checkpoint = builder.finish().await?;
        if checkpoint.manifest.state_digest != self.image.digest() {
            return Err(Error::IncompleteSuffix);
        }
        Ok(checkpoint)
    }
}

/// Whether `operations` hold the checkpoint `position`. The operation there
/// must be the one the checkpoint represents.
pub(super) fn holds_checkpoint(
    position: Option<LogPosition>,
    operations: &[CanonicalOperation<'_>],
) -> Result<bool, Error> {
    let Some(position) = position else {
        return Ok(false);
    };
    let Some(operation) = operations
        .iter()
        .find(|operation| operation.op_number == position.op_number)
    else {
        return Ok(false);
    };
    if ozzy_journal::operation::logical_operation_digest(operation) != position.digest {
        return Err(Error::CommitNotSelected);
    }
    Ok(true)
}
