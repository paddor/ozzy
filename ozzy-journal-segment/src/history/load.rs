//! Segment loading: one checked full scan, or verified extension of a loaded
//! prefix by newly sealed groups.

use super::{HistoryError, HistoryState, IndexedOperation, LoadedSegment, Source, before};
use crate::codec::GroupWalk;
use crate::{DecodedOperation, LogPosition, SegmentScan, TailState, decode_group, scan_segment};

impl<S: Source> HistoryState<S> {
    pub(super) fn index_segment(
        &self,
        index: usize,
        entries: &mut Vec<IndexedOperation>,
    ) -> Result<LoadedSegment, HistoryError> {
        let scan = self.checked_scan(index)?;
        for operation in scan.groups.iter().flat_map(|group| &group.operations) {
            push_indexed(entries, self.entry_limit, operation)?;
        }
        Ok(LoadedSegment {
            index,
            walk: GroupWalk::after(&scan),
            header: scan.header,
        })
    }

    /// Extend a previously checked, immutable prefix from a newer captured
    /// suffix. The old bytes and group digest state remain the trust anchor;
    /// every new group still gets physical and canonical validation.
    pub(super) fn extend_loaded(&mut self, index: usize) -> Result<(), HistoryError> {
        let mut loaded = self.loaded.take().ok_or(HistoryError::Source)?;
        if loaded.index != index || loaded.walk.offset as usize > self.bytes.len() {
            return Err(HistoryError::Source);
        }
        while (loaded.walk.offset as usize) < self.bytes.len() {
            self.extend_group(&mut loaded)?;
        }
        if loaded.walk.offset != self.seal(index).valid_bytes
            || loaded.walk.digest.finish() != self.seal(index).digest
            || before(loaded.walk.chain) != self.segment_end(index)
        {
            return Err(HistoryError::Source);
        }
        self.loaded = Some(loaded);
        Ok(())
    }

    /// Decode, check, and index the group where `loaded` stands.
    fn extend_group(&mut self, loaded: &mut LoadedSegment) -> Result<(), HistoryError> {
        let start = loaded.walk.next_start(self.decode)?;
        let group = decode_group(
            &loaded.header,
            start,
            &self.bytes[loaded.walk.offset as usize..],
            self.decode,
        )?;
        for operation in &group.operations {
            self.check_operation(operation)?;
            push_indexed(&mut self.entries, self.entry_limit, operation)?;
        }
        loaded.walk.advance(&group, self.decode)?;
        Ok(())
    }

    fn checked_scan(&self, index: usize) -> Result<SegmentScan<'_>, HistoryError> {
        #[cfg(test)]
        self.full_scans.set(self.full_scans.get() + 1);
        let reference = self.pin.references()[index];
        let scan = scan_segment(
            &self.bytes,
            reference.first_group_number,
            reference.first_chain,
            self.decode,
        )?;
        let seal = self.seal(index);
        if scan.header.group_id() != self.identity.group_id
            || scan.header.segment_id() != reference.segment_id
            || scan.header.capacity() != reference.capacity
            || scan.valid_bytes != seal.valid_bytes
            || scan.digest != seal.digest
            || before(scan.next_chain) != self.segment_end(index)
            || scan.tail != TailState::Clean
        {
            return Err(HistoryError::Source);
        }
        for operation in scan.groups.iter().flat_map(|group| &group.operations) {
            self.check_operation(operation)?;
        }
        Ok(scan)
    }
}

/// Index one decoded operation; the entry count stays within `limit`.
fn push_indexed(
    entries: &mut Vec<IndexedOperation>,
    limit: usize,
    operation: &DecodedOperation<'_>,
) -> Result<(), HistoryError> {
    if entries.len() == limit {
        return Err(HistoryError::Capacity);
    }
    entries.push(IndexedOperation {
        offset: usize::try_from(operation.entry_offset).map_err(|_| HistoryError::Capacity)?,
        bytes: usize::try_from(operation.entry_bytes).map_err(|_| HistoryError::Capacity)?,
        position: LogPosition {
            op_number: operation.op_number,
            digest: operation.digest,
        },
        body_bytes: operation.body.len(),
    });
    Ok(())
}
