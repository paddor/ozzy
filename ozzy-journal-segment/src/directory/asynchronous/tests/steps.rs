//! The journal calls an owner makes to checkpoint, retire, and recover, in
//! its order. Tests that need one of these outcomes go through here, so they
//! run what the broker runs.

use super::*;
use crate::{
    CanonicalRecoveryLimits, CanonicalStateRecoveryError, DecodedOperation, IndexedRecord,
    JournalIdentityIndex, JournalIndexError, RetentionFloors, RetiredPrefix, RetirementBudget,
};
use ozzy_core::state::{
    CanonicalImages, CanonicalState, StateSnapshotLimits, canonical_state_schema_digest,
};
use ozzy_proto::{CheckpointId, Offset, PartitionIncarnation};

/// Write `state` as an unselected checkpoint of the published commit.
pub(super) async fn write_checkpoint(
    journal: &Journal,
    id: CheckpointId,
    schema: Digest,
    chunk_bytes: usize,
    state: &[u8],
) -> Result<CheckpointFiles, DirectoryError> {
    let source = journal.prepare_checkpoint_source(id, schema, chunk_bytes)?;
    let mut writer = source.plan(state.len() as u64)?.start().await?;
    for fragment in state.chunks(writer.fragment_bytes()) {
        writer.push(fragment).await?;
    }
    Ok(writer.finish().await?)
}

/// The checkpoint image of `state`, without identity rows.
pub(super) fn encode_image(state: &CanonicalState) -> Vec<u8> {
    let core = state
        .encode_snapshot(StateSnapshotLimits::default())
        .unwrap();
    let mut bytes = ozzy_core::checkpoint::Layout::new(core.len() as u64, None)
        .unwrap()
        .encode()
        .to_vec();
    bytes.extend_from_slice(&core);
    bytes
}

/// As `write_checkpoint`, for canonical state.
pub(super) async fn write_canonical_checkpoint(
    journal: &Journal,
    id: CheckpointId,
    state: &CanonicalState,
) -> Result<CheckpointFiles, DirectoryError> {
    let schema = canonical_state_schema_digest();
    write_checkpoint(journal, id, schema, 4096, &encode_image(state)).await
}

/// Read a whole checkpoint as recovery does.
pub(super) async fn read_state(files: &CheckpointFiles) -> Vec<u8> {
    let mut stream = files.stream();
    let mut state = Vec::new();
    while let Some(fragment) = stream.next(4096).await.unwrap() {
        state.extend(fragment);
    }
    assert!(stream.is_verified());
    state
}

/// Select `files` in the publication of a retirement whose floors still keep
/// every operation.
pub(super) async fn select_checkpoint(
    journal: &mut Journal,
    files: &CheckpointFiles,
) -> Result<(), DirectoryError> {
    let floors = RetentionFloors::new(vec![])?.protect_from(Some(1));
    let budget = RetirementBudget {
        max_segments: 1,
        max_read_bytes: usize::try_from(journal.limits.io.max_segment_bytes).unwrap(),
    };
    let through = files.reference().position;
    let scan = journal.prepare_retirement_scan(floors, through, budget, &[])?;
    let prefix = scan.scan().await?;
    let retired = journal.install_retirement(Some(files), prefix).await?;
    let retired = retired.map_err(|full| full.error)?;
    assert_eq!(retired.unreferenced_segment_ids, [0_u64; 0]);
    Ok(())
}

/// Retire below `floors` through the selected checkpoint, as every pass after
/// the one that selected it does.
pub(super) async fn retire(
    journal: &mut Journal,
    floors: &RetentionFloors,
    budget: RetirementBudget,
) -> Result<RetiredPrefix, DirectoryError> {
    let through = journal.manifest.checkpoint.unwrap().position;
    let scan = journal.prepare_retirement_scan(floors.clone(), through, budget, &[])?;
    let prefix = scan.scan().await?;
    let retired = journal.install_retirement(None, prefix).await?;
    Ok(retired.map_err(|full| full.error)?)
}

/// The verified image of the selected checkpoint, if there is one.
pub(super) async fn checkpoint_state(journal: &Journal) -> Result<Option<Vec<u8>>, DirectoryError> {
    if journal.manifest.checkpoint.is_none() {
        return Ok(None);
    }
    let files = journal.capture_checkpoint()?;
    let mut stream = files.stream();
    let mut state = Vec::new();
    while let Some(bytes) = stream.next(4096).await? {
        state.extend_from_slice(&bytes);
    }
    assert!(stream.is_verified());
    Ok(Some(state))
}

/// Replay the selected history and activate it. The whole tail must have its
/// commit published.
pub(super) async fn recover(
    journal: &mut Journal,
    limits: CanonicalRecoveryLimits,
) -> Result<CanonicalImages<JournalIdentityIndex>, CanonicalStateRecoveryError> {
    let candidate = journal.recover_canonical_candidate(limits).await?;
    candidate.activate(journal)
}

/// Read back every accepted operation after the selected checkpoint, with
/// the replay that recovery uses.
pub(super) async fn replay(
    journal: &Journal,
    mut visit: impl FnMut(&DecodedOperation<'_>),
) -> Result<(), ReplayError<io::Error>> {
    let checkpoint = journal.manifest.checkpoint;
    let start = checkpoint.map_or(LogPosition::GENESIS, |selected| selected.position);
    journal
        .replay_accepted_after_async(start, async |operation| {
            visit(operation);
            Ok(())
        })
        .await
}

/// Read one record and the position of its operation.
pub(super) async fn read_offset(
    snapshot: &crate::JournalIndexSnapshot,
    partition: PartitionIncarnation,
    offset: Offset,
) -> Result<(IndexedRecord, LogPosition), JournalIndexError> {
    let limits = ozzy_journal::ReadLimits {
        max_records: 1,
        max_bytes: usize::MAX,
    };
    let mut records = snapshot
        .read_offsets_with_positions(partition, &[offset], limits)
        .await?;
    assert_eq!(records.len(), 1);
    Ok(records.remove(0))
}

/// Read the records at `offsets`, up to the limits.
pub(super) async fn read_range(
    snapshot: &crate::JournalIndexSnapshot,
    partition: PartitionIncarnation,
    offsets: std::ops::Range<u64>,
    limits: ozzy_journal::ReadLimits,
) -> Result<Vec<IndexedRecord>, JournalIndexError> {
    let offsets: Vec<_> = offsets.map(Offset::new).collect();
    let read = snapshot.read_offsets_with_positions(partition, &offsets, limits);
    Ok(read.await?.into_iter().map(|(record, _)| record).collect())
}

/// Record the synchronized log end and commit in a new manifest.
pub(super) async fn publish_manifest(journal: &mut Journal) -> Result<(), DirectoryError> {
    let mut next = journal.next_manifest()?;
    next.accepted = journal.accepted_position()?;
    next.committed = journal.committed_position()?;
    journal.install_selected(next).await
}
