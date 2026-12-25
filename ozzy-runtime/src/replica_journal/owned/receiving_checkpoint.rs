//! Private bounded file assembly and the same identity recovery checks as local open.

use super::{DedupLimits, GroupJournal, JournalError, dedup::checkpoint::recovery::Restoring};
use crate::memory::{Charge, Owner};
use crate::replica_journal::{authority::position, receiving::CheckpointProgress};
use ozzy_core::state::{CanonicalState, canonical_state_schema_digest};
use ozzy_journal_segment::{
    CanonicalCheckpointImport, CanonicalRecoveryLimits, CheckpointInbox, NoRoom, SuffixInstaller,
};
use ozzy_proto::CheckpointId;
use ozzy_replication::recovery::CheckpointAnchor;
use std::path::Path;

/// Bounds of an image that another copy sends.
#[derive(Debug, Clone, Copy)]
pub(super) struct ImageLimits {
    pub(super) recovery: CanonicalRecoveryLimits,
    /// The partition's own identity index, whose policy the image must match.
    pub(super) deduplication: Option<DedupLimits>,
    pub(super) state_bytes: u64,
    /// Largest range taken at once.
    pub(super) range_bytes: usize,
}

impl ImageLimits {
    fn admit(&self, anchor: &CheckpointAnchor) -> Result<(), JournalError> {
        let rows = self
            .deduplication
            .map_or(Some(0), |limits| {
                (limits.entries as u64).checked_mul(ozzy_core::dedup::SNAPSHOT_ROW_BYTES as u64)
            })
            .ok_or(JournalError::Configuration)?;
        let maximum = (self.recovery.snapshot.max_snapshot_bytes as u64)
            .checked_add(ozzy_core::checkpoint::HEADER_BYTES as u64)
            .and_then(|bytes| bytes.checked_add(rows))
            .ok_or(JournalError::Configuration)?;
        if anchor.state_bytes == 0
            || anchor.state_bytes > maximum
            || anchor.state_bytes > self.state_bytes
            || anchor.schema != canonical_state_schema_digest()
        {
            return Err(JournalError::Configuration);
        }
        Ok(())
    }
}

/// Memory for one transfer. Taking it changes nothing else, so it comes before
/// whatever a failure could leave half done.
#[derive(Debug)]
pub(super) struct TransferMemory {
    owner: Option<Owner>,
    metadata: Option<Charge>,
}

impl TransferMemory {
    /// Charge `owner` for what a transfer into the journal at `root` keeps
    /// beside the image. `WouldBlock` while there is no memory for it.
    pub(super) fn take(owner: Option<&Owner>, root: &Path) -> Result<Self, JournalError> {
        // The private file has a short name below the root, and a growing
        // path may take twice its length.
        let paths = 2 * (root.as_os_str().len() + 128);
        let metadata = owner
            .map(|owner| owner.try_charge(size_of::<ReceivingCheckpoint>() + paths))
            .transpose()?;
        Ok(Self {
            owner: owner.cloned(),
            metadata,
        })
    }
}

/// A checkpoint on its way from another copy. Its bytes collect in a private
/// file beside the journal, which selects none of them before `publish`.
#[derive(Debug)]
pub(super) struct ReceivingCheckpoint {
    id: CheckpointId,
    anchor: CheckpointAnchor,
    limits: ImageLimits,
    inbox: CheckpointInbox,
    parser: Option<Restoring>,
    state: Option<CanonicalState>,
    _metadata: Option<Charge>,
    core_charge: Option<Charge>,
}

impl ReceivingCheckpoint {
    /// Open the private file for the image that `anchor` describes. The
    /// journal keeps the image as its checkpoint `id`, new to its store.
    pub(super) async fn open(
        journal: &GroupJournal,
        id: CheckpointId,
        anchor: CheckpointAnchor,
        limits: &ImageLimits,
        memory: TransferMemory,
    ) -> Result<Result<Self, NoRoom>, JournalError> {
        limits.admit(&anchor)?;
        let opened = journal
            .begin_checkpoint_receive(id, anchor.state_bytes, anchor.state_digest)
            .await?;
        let inbox = match opened {
            Ok(inbox) => inbox,
            Err(full) => return Ok(Err(full)),
        };
        let parser = Restoring::new(
            anchor.state_bytes,
            limits.recovery,
            limits.deduplication,
            memory.owner,
        );
        Ok(Ok(Self {
            id,
            anchor,
            limits: *limits,
            inbox,
            parser: Some(parser),
            state: None,
            _metadata: memory.metadata,
            core_charge: None,
        }))
    }

    /// Check that `bytes` at `offset` are the exact next range, and charge the
    /// memory of the image once its header is there. Writes and takes in
    /// nothing: after `WouldBlock` the same range can come again.
    pub(super) fn admit(&mut self, offset: u64, bytes: &[u8]) -> Result<(), JournalError> {
        let end = offset
            .checked_add(bytes.len() as u64)
            .ok_or(JournalError::AppendCapacity)?;
        if offset != self.inbox.through()
            || bytes.is_empty()
            || bytes.len() > self.limits.range_bytes
            || end > self.inbox.state_bytes()
            || self.state.is_some()
        {
            return Err(JournalError::HistorySourceMismatch);
        }
        self.parser
            .as_mut()
            .ok_or(JournalError::HistorySourceMismatch)?
            .reserve(bytes)
    }

    /// Write the range that `admit` accepted and validate it into private
    /// state. Without room only `discard` is left.
    pub(super) async fn receive(
        &mut self,
        bytes: &[u8],
    ) -> Result<Result<CheckpointProgress, NoRoom>, JournalError> {
        for fragment in bytes.chunks(self.inbox.fragment_bytes()) {
            if let Err(full) = self.inbox.push(self.inbox.through(), fragment).await? {
                return Ok(Err(full));
            }
            self.parser
                .as_mut()
                .ok_or(JournalError::HistorySourceMismatch)?
                .push(fragment)?;
            ozzy_io::signal::yield_once().await;
        }
        let revision = if self.inbox.is_complete() {
            let decoded = self
                .parser
                .take()
                .ok_or(JournalError::HistorySourceMismatch)?
                .finish(self.anchor.position.op.0)
                .await?;
            // Keep only bounded metadata here. Normal activation restores the verified
            // identity file; no second long-lived index is retained during adoption.
            let revision = decoded.state.revision();
            self.state = Some(decoded.state);
            self.core_charge = decoded.charge;
            Some(revision)
        } else {
            None
        };
        Ok(Ok(CheckpointProgress {
            through: self.inbox.through(),
            revision,
        }))
    }

    /// Select the complete image together with the history `staging` holds
    /// after it, and remove the private file. Without room both go, and the
    /// journal comes back as it was.
    pub(super) async fn publish(
        self,
        staging: SuffixInstaller,
    ) -> Result<Result<GroupJournal, NoRoom<Box<GroupJournal>>>, JournalError> {
        if self.state.is_none() {
            return Err(JournalError::HistorySourceMismatch);
        }
        let published = Box::pin(staging.finish_with_checkpoint(CanonicalCheckpointImport {
            id: self.id,
            position: position(self.anchor.position),
            image: &self.inbox,
            state_limits: self.limits.recovery.state,
            snapshot_limits: self.limits.recovery.snapshot,
        }))
        .await?;
        let settled = match published {
            Ok(journal) => Ok(journal),
            Err(full) => Err(NoRoom {
                error: full.error,
                left: Box::new(full.left.abort().await?),
            }),
        };
        self.discard().await?;
        Ok(settled)
    }

    /// Remove the private file.
    pub(super) async fn discard(self) -> Result<(), JournalError> {
        Ok(self.inbox.discard().await?)
    }
}
