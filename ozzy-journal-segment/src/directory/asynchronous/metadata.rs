use super::suffix::Unselected;
use super::{DirectoryError, Journal, evidence, position_before};
use crate::directory::{position_regresses, validate_metadata_successor_fields};
use crate::room::room;
use crate::{CurrentReference, Manifest, MetadataLimits, NoRoom, async_metadata};

/// The next manifest generation, a child of `manifest`.
pub(super) fn successor(manifest: &Manifest) -> Result<Manifest, DirectoryError> {
    let mut next = manifest.clone();
    next.generation = next
        .generation
        .checked_add(1)
        .ok_or(DirectoryError::ManifestGeneration)?;
    next.parent_generation = manifest.generation;
    Ok(next)
}

/// A manifest on disk, and the CURRENT that will select it beside the selected
/// one. Everything that needs space is written.
#[derive(Debug)]
pub(super) struct Published {
    manifest: Manifest,
    current: CurrentReference,
}

impl Published {
    /// Publish `next` after `previous` without selecting it.
    pub(super) async fn new(
        directory: &mut async_metadata::Directory,
        previous: &Manifest,
        next: Manifest,
        limits: MetadataLimits,
    ) -> Result<Self, DirectoryError> {
        let (manifest, manifest_digest) =
            directory.publish_manifest(previous, next, limits).await?;
        let current = CurrentReference {
            group_id: manifest.identity.group_id,
            store_id: manifest.identity.store_id,
            generation: manifest.generation,
            manifest_digest,
        };
        directory.prepare_current(current).await?;
        Ok(Self { manifest, current })
    }

    /// Select it as CURRENT. Returns the manifest and the reference to it.
    pub(super) async fn select(
        self,
        directory: &mut async_metadata::Directory,
    ) -> Result<(Manifest, CurrentReference), DirectoryError> {
        directory.select_prepared(self.current.generation).await?;
        Ok((self.manifest, self.current))
    }

    /// Select it for `journal`, which an error fences.
    pub(super) async fn install(self, journal: &mut Journal) -> Result<(), DirectoryError> {
        journal.run.interrupted = true;
        let (manifest, current) = self.select(&mut journal.directory).await?;
        journal.access.retain_read_handles(&manifest.segments);
        journal.manifest = manifest;
        journal.current = current;
        journal.run.interrupted = false;
        Ok(())
    }
}

/// Publish `next` after `previous`, then select it as CURRENT. Returns the
/// published manifest and the reference selecting it.
pub(super) async fn publish_selected(
    directory: &mut async_metadata::Directory,
    previous: &Manifest,
    next: Manifest,
    limits: MetadataLimits,
) -> Result<(Manifest, CurrentReference), DirectoryError> {
    Published::new(directory, previous, next, limits)
        .await?
        .select(directory)
        .await
}

/// Publish `next` and select it for `journal`. Without room `journal` is as it
/// was, with nothing left of `next`. Any other error fences it.
pub(super) async fn offer_selected(
    journal: &mut Journal,
    next: Manifest,
) -> Result<Result<(), NoRoom>, DirectoryError> {
    journal.run.interrupted = true;
    super::opening::validate_headers(
        &journal.access,
        journal.root(),
        &next,
        &journal.manifest.segments,
        journal.limits,
    )
    .await?;
    // A failure fences this handle, not the one that goes on without room.
    let mut directory = journal.directory.detached_publication()?;
    let limits = journal.limits.metadata;
    let published = Published::new(&mut directory, &journal.manifest, next, limits).await;
    match room(published)? {
        Ok(published) => published.install(journal).await?,
        Err(full) => {
            journal.run.interrupted = false;
            Unselected::default().remove(journal).await?;
            return Ok(Err(full));
        }
    }
    Ok(Ok(()))
}

/// CURRENT and its selected manifest on disk must still be exactly
/// `current` and `manifest`.
pub(super) async fn require_current(
    directory: &mut async_metadata::Directory,
    current: CurrentReference,
    manifest: &Manifest,
    configuration: Option<&[u8]>,
    limits: MetadataLimits,
) -> Result<(), DirectoryError> {
    let selected = directory
        .read_selected(manifest.identity, limits, configuration)
        .await?;
    if selected.current != current || selected.manifest != *manifest {
        return Err(DirectoryError::CurrentMismatch);
    }
    Ok(())
}

impl Journal {
    pub(super) fn next_manifest(&self) -> Result<Manifest, DirectoryError> {
        successor(&self.manifest)
    }

    /// As [`offer_selected`], for a step that cannot go on without room.
    pub(super) async fn install_selected(&mut self, next: Manifest) -> Result<(), DirectoryError> {
        let selected = offer_selected(self, next).await?;
        self.run.interrupted = selected.is_err();
        Ok(selected.map_err(|full| full.error)?)
    }

    /// Freeze synchronized progress in a manifest for maintenance or backup.
    pub async fn publish_progress(&mut self) -> Result<(), DirectoryError> {
        self.healthy()?;
        let accepted = self.accepted_position()?;
        let committed = self.committed_position()?;
        let durable = position_before(self.writer.durable_position().next_chain())?;
        if accepted.op_number > durable.op_number {
            return Err(DirectoryError::PositionNotDurable(accepted.op_number));
        }
        if self.manifest.accepted == accepted && self.manifest.committed == committed {
            return Ok(());
        }
        let mut next = self.next_manifest()?;
        next.accepted = accepted;
        next.committed = committed;
        validate_metadata_successor_fields(&self.manifest, &next)?;
        self.install_selected(next).await
    }

    /// Publish only the exact synchronized prefix to fixed durability evidence.
    /// Physical write completion alone never completes this journal operation.
    pub async fn publish_durable_progress(&mut self) -> Result<(), DirectoryError> {
        self.healthy()?;
        if !self.manifest.durable_evidence {
            return self.publish_progress().await;
        }
        let accepted = self.accepted_position()?;
        let durable = position_before(self.writer.durable_position().next_chain())?;
        if accepted.op_number > durable.op_number {
            return Err(DirectoryError::PositionNotDurable(accepted.op_number));
        }
        let evidence = self
            .evidence
            .as_ref()
            .ok_or(DirectoryError::NoDurableEvidence)?;
        let protected = evidence.protected(&self.manifest)?;
        if position_regresses(protected, accepted) {
            return Err(DirectoryError::HardStateRegression);
        }
        if protected == accepted {
            return Ok(());
        }
        let (record, first) = evidence.next(&self.manifest, accepted)?;
        self.run.interrupted = true;
        self.directory.overwrite_evidence(first, &record).await?;
        self.evidence = Some(evidence::Copies::new(&[record; 2], &self.manifest)?);
        self.run.interrupted = false;
        Ok(())
    }

    /// Persist hard state without changing segment/checkpoint ownership.
    /// Without room nothing changed, and it may be tried again.
    pub async fn install_metadata(
        &mut self,
        next: Manifest,
    ) -> Result<Result<(), NoRoom>, DirectoryError> {
        self.healthy()?;
        if next.segments != self.manifest.segments {
            return Err(DirectoryError::ActiveSegmentChangeRequiresRoll);
        }
        validate_metadata_successor_fields(&self.manifest, &next)?;
        self.validate_positions([next.accepted, next.committed])
            .await?;
        offer_selected(self, next).await
    }

    pub(super) async fn validate_positions(
        &self,
        positions: [crate::LogPosition; 2],
    ) -> Result<(), DirectoryError> {
        let durable = position_before(self.writer.durable_position().next_chain())?;
        // The writer already validated and synchronized this exact boundary.
        // Publishing its metadata is not another whole-history scrub. Cold
        // positions still require the physical lineage validation below.
        // The selected committed position was validated when its manifest
        // was installed, and no later change truncates a committed prefix.
        if positions
            .iter()
            .all(|position| *position == durable || *position == self.manifest.committed)
        {
            return Ok(());
        }
        if let Some(position) = positions
            .iter()
            .find(|position| position.op_number > durable.op_number)
        {
            return Err(DirectoryError::PositionNotDurable(position.op_number));
        }
        let mut seen = positions.map(|position| position == crate::LogPosition::GENESIS);
        let segments = &self.manifest.segments;
        for (at, reference) in segments.iter().enumerate() {
            for (found, position) in seen.iter_mut().zip(positions) {
                *found |= reference.first_chain == position.following_chain()?;
            }
            // Read only a segment whose operations could hold a position not
            // found yet; the manifest chains the segments.
            let first = reference.first_chain.next_op_number();
            let next = segments
                .get(at + 1)
                .map_or(u64::MAX, |next| next.first_chain.next_op_number());
            if !seen
                .iter()
                .zip(positions)
                .any(|(found, position)| !found && (first..next).contains(&position.op_number))
            {
                continue;
            }
            let mut groups = self.segment_groups(*reference).await?;
            while let Some(group) = groups.next().await? {
                for operation in &group.operations {
                    for (found, position) in seen.iter_mut().zip(positions) {
                        *found |= operation.op_number == position.op_number
                            && operation.digest == position.digest;
                    }
                }
            }
            groups.finish().await?;
        }
        for (position, found) in positions.into_iter().zip(seen) {
            if !found {
                return Err(DirectoryError::PositionMismatch(position.op_number));
            }
        }
        Ok(())
    }
}
