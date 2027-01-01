//! Copy-on-write repair of sealed files under externally acquired group
//! authority: bounds, fragment salvage and donor-range validation.

use crate::directory::{DirectoryError, validate_operation_bodies};
use crate::{
    CanonicalOperation, DecodeLimits, Digest, JournalLimits, LogPosition, Manifest,
    OperationLimits, SegmentHeader, SegmentReference, TailState,
};
use ozzy_journal::operation::{logical_operation_digest, validate_operation_body};

/// A manifest-authenticated logical range, independent of donor file boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RepairRange {
    /// Physical segment identity.
    pub segment_id: u64,
    /// Exact canonical prefix immediately before this repair range.
    pub after: LogPosition,
    /// Exact inclusive canonical operation prefix captured by this work.
    pub through: LogPosition,
}

/// Donor authority a sealed repair runs under. Every repair range must end
/// within the donor's accepted prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RepairSource {
    /// View the repair promises; never below the selected promised view.
    pub view: u64,
    /// Exact accepted prefix of the donor's selected source generation.
    pub accepted: LogPosition,
}

/// Explicit memory, transfer, and replacement-file bounds.
#[derive(Debug, Clone, Copy)]
pub struct SealedRepairLimits {
    /// Maximum physical segment bytes.
    pub max_segment_bytes: u64,
    /// Maximum canonical operations per repair chunk.
    pub max_chunk_operations: usize,
    /// Maximum combined canonical body bytes per repair chunk.
    pub max_chunk_body_bytes: usize,
    /// Maximum retained physical repair bytes.
    pub max_staged_bytes: u64,
    /// Maximum conflicting unselected physical names probed during repair.
    pub max_orphan_probes: usize,
}

/// Progress of a repair, without file access: one damaged segment at a time is
/// put together from local fragments and donor operations.
#[derive(Debug)]
pub(crate) struct State {
    pub(crate) ranges: Vec<RepairRange>,
    /// Index in `ranges` of the segment in work. All before it are repaired.
    pub(crate) next: usize,
    /// Highest view that a donor operation may have, and the promised view of
    /// the repaired store.
    pub(crate) view: u64,
    pub(crate) decode: DecodeLimits,
    pub(crate) operations: OperationLimits,
    pub(crate) limits: SealedRepairLimits,
    /// One slot for each operation of the segment in work, `None` while it is
    /// missing. Empty before the segment is loaded.
    pub(crate) source: Vec<Option<crate::DecodedOperation<'static>>>,
    /// Body bytes in `source`.
    pub(crate) source_bytes: usize,
    /// The first run of empty slots, up to `missing_end`.
    pub(crate) missing: usize,
    pub(crate) missing_end: usize,
}

impl State {
    pub(crate) fn validate_limits(
        decode: DecodeLimits,
        limits: SealedRepairLimits,
    ) -> Result<(), DirectoryError> {
        if limits.max_chunk_operations == 0
            || limits.max_chunk_operations > decode.max_entries
            || limits.max_chunk_body_bytes == 0
            || limits.max_chunk_body_bytes > decode.max_group_decoded_body_bytes
            || limits.max_orphan_probes == 0
        {
            return Err(DirectoryError::ConfigurationMismatch);
        }
        Ok(())
    }

    pub(crate) fn new(
        manifest: &Manifest,
        ranges: Vec<RepairRange>,
        source: RepairSource,
        journal: JournalLimits,
        limits: SealedRepairLimits,
    ) -> Result<Self, DirectoryError> {
        Self::validate_limits(journal.decode, limits)?;
        for range in &ranges {
            if range.through.op_number > source.accepted.op_number
                || (range.through.op_number == source.accepted.op_number
                    && range.through != source.accepted)
            {
                return Err(DirectoryError::RepairMismatch);
            }
        }
        Ok(Self {
            ranges,
            next: 0,
            view: source.view.max(manifest.promised_view),
            decode: journal.decode,
            operations: journal.operations,
            limits,
            source: Vec::new(),
            source_bytes: 0,
            missing: 0,
            missing_end: 0,
        })
    }
    /// The first missing run of the segment in work, between the positions of
    /// the operations around it. `None` after the last segment.
    pub(crate) fn pending(&self) -> Option<RepairRange> {
        let mut range = self.ranges.get(self.next).copied()?;
        let first = self.missing;
        let end = self.missing_end;
        if first > 0 {
            // Operations around the missing run are present.
            let previous = self.source.get(first - 1)?.as_ref()?;
            range.after = LogPosition {
                op_number: previous.op_number,
                digest: previous.digest,
            };
        }
        if end < self.source.len() {
            let next = self.source.get(end)?.as_ref()?;
            range.through = LogPosition {
                op_number: next.op_number - 1,
                digest: next.previous_digest,
            };
        }
        Some(range)
    }

    /// Put donor operations into the slots of [`Self::pending`], from its
    /// start. They may end before it does; if not, they must end at its exact
    /// position.
    pub(crate) fn append(
        &mut self,
        manifest: &crate::Manifest,
        operations: &[CanonicalOperation<'_>],
    ) -> Result<(), DirectoryError> {
        let range = self.pending().ok_or(DirectoryError::RepairMismatch)?;
        if operations.is_empty() || operations.len() > self.limits.max_chunk_operations {
            return Err(DirectoryError::RepairMismatch);
        }
        let mut after = range.after;
        let mut bytes = 0usize;
        for operation in operations {
            bytes = bytes
                .checked_add(operation.body.len())
                .ok_or(DirectoryError::RepairMismatch)?;
            if bytes > self.limits.max_chunk_body_bytes
                || operation.body.len() > self.decode.max_decoded_body_bytes
                || operation.group_id != manifest.identity.group_id
                || operation.configuration_epoch != manifest.configuration_epoch
                || operation.original_view > self.view
                || Some(operation.op_number) != after.op_number.checked_add(1)
                || operation.previous_digest != after.digest
                || operation.op_number > range.through.op_number
            {
                return Err(DirectoryError::RepairMismatch);
            }
            validate_operation_body(operation.kind, operation.body, self.operations)?;
            after = LogPosition {
                op_number: operation.op_number,
                digest: logical_operation_digest(operation),
            };
        }
        if after.op_number == range.through.op_number && after != range.through {
            return Err(DirectoryError::RepairMismatch);
        }
        if bytes
            > self
                .decode
                .max_segment_decoded_body_bytes
                .saturating_sub(self.source_bytes)
        {
            return Err(DirectoryError::SegmentMismatch(range.segment_id));
        }
        let first = self.ranges[self.next].after.op_number + 1;
        for operation in operations {
            let body_digest = ozzy_journal::operation::canonical_body_digest(operation.body);
            self.source[(operation.op_number - first) as usize] = Some(crate::DecodedOperation {
                entry_offset: 0,
                entry_bytes: 0,
                group_id: operation.group_id,
                configuration_epoch: operation.configuration_epoch,
                original_view: operation.original_view,
                op_number: operation.op_number,
                previous_digest: operation.previous_digest,
                digest: ozzy_journal::operation::logical_operation_digest_with_body_digest(
                    operation,
                    body_digest,
                ),
                body_digest,
                kind: operation.kind,
                body: std::borrow::Cow::Owned(operation.body.to_vec()),
            });
        }
        self.source_bytes += bytes;
        Ok(())
    }

    /// Make an empty slot for each operation of `range`. A range that could not
    /// have fit the segment is refused.
    pub(crate) fn prepare(
        &mut self,
        range: RepairRange,
        reference: SegmentReference,
    ) -> Result<(), DirectoryError> {
        let count = usize::try_from(range.through.op_number - range.after.op_number)
            .map_err(|_| DirectoryError::SegmentMismatch(range.segment_id))?;
        if count as u64 > reference.capacity / crate::ENTRY_HEADER_BYTES as u64 {
            return Err(DirectoryError::SegmentMismatch(range.segment_id));
        }
        self.source.resize_with(count, || None);
        Ok(())
    }

    /// Fill slots with the operations that `image` still holds intact. If they
    /// do not form one history that fits `range`, none is kept.
    pub(crate) fn load(
        &mut self,
        manifest: &Manifest,
        range: RepairRange,
        reference: SegmentReference,
        image: &[u8],
    ) -> Result<(), DirectoryError> {
        // Salvage checks entries against the group and the capacity only, so
        // the header needs no predecessor here.
        let header = SegmentHeader::new(
            manifest.identity.group_id,
            reference.segment_id,
            None,
            Digest::ZERO,
            reference.capacity,
        )?;
        let salvaged = crate::codec::salvage_entries(
            &header,
            image,
            range.after.op_number + 1,
            range.through.op_number,
            self.decode,
        );
        // More than a segment may hold: copies that no order can be told from.
        let Ok(entries) = salvaged else {
            self.discard_local();
            return Ok(());
        };
        for entry in entries {
            if entry.configuration_epoch != manifest.configuration_epoch
                || entry.original_view > manifest.promised_view
                || validate_operation_body(entry.kind, &entry.body, self.operations).is_err()
            {
                continue;
            }
            let slot = &mut self.source[(entry.op_number - range.after.op_number - 1) as usize];
            if slot.is_some() {
                self.discard_local();
                return Ok(());
            }
            self.source_bytes += entry.body.len();
            *slot = Some(entry);
        }
        // Disagreeing independently valid fragments are ambiguous. Ask the donor
        // for the whole range instead of choosing one possible local history.
        let mut previous = Some(range.after.digest);
        for entry in &self.source {
            if let Some(entry) = entry {
                if previous.is_some_and(|digest| digest != entry.previous_digest) {
                    self.discard_local();
                    return Ok(());
                }
                previous = Some(entry.digest);
            } else {
                previous = None;
            }
        }
        if previous.is_some_and(|digest| digest != range.through.digest) {
            self.discard_local();
        }
        Ok(())
    }

    /// Empty all slots, so that the donor sends the whole range.
    fn discard_local(&mut self) {
        self.source.iter_mut().for_each(|slot| *slot = None);
        self.source_bytes = 0;
    }
}

/// Check the image of selected segment `index` as recovery would: header,
/// groups, operations, and the end that the manifest or `protected` requires.
pub(crate) fn validate_image(
    manifest: &Manifest,
    index: usize,
    image: &[u8],
    protected: LogPosition,
    journal: JournalLimits,
) -> Result<(), DirectoryError> {
    let reference = manifest.segments[index];
    // The active segment ends at its first invalid group; bytes after it
    // are unused capacity.
    let scan = crate::codec::scan(
        image,
        reference.first_group_number,
        reference.first_chain,
        journal.decode,
        reference.sealed.is_none(),
    )?;
    if !reference.matches_header(manifest.identity.group_id, &scan.header)
        || (index > 0 && !reference.header_follows(&scan.header, &manifest.segments[index - 1]))
    {
        return Err(DirectoryError::SegmentMismatch(reference.segment_id));
    }
    validate_operation_bodies(
        &scan,
        journal.operations,
        manifest.configuration_epoch,
        manifest.promised_view,
    )?;
    if let Some(sealed) = reference.sealed {
        if scan.valid_bytes != sealed.valid_bytes
            || scan.digest != sealed.digest
            || scan.next_chain != manifest.segments[index + 1].first_chain
            || matches!(scan.tail, TailState::Truncated { .. })
        {
            return Err(DirectoryError::SegmentMismatch(reference.segment_id));
        }
    } else {
        for protected in [protected, manifest.committed] {
            if protected.op_number >= reference.first_chain.next_op_number()
                && !crate::directory::scan_contains_position(
                    &scan,
                    reference.first_chain,
                    protected.following_chain()?,
                )
            {
                return Err(DirectoryError::SegmentMismatch(reference.segment_id));
            }
        }
    }
    Ok(())
}
