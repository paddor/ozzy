//! Owned bounded record ranges for reads detached from a mutable journal.

use super::{
    ActiveReadIndex, ActiveReadIndexError, ActiveReadRun, Offset, OffsetIndexEntry,
    PartitionIncarnation,
};
use smallvec::SmallVec;
use std::ops::Range;

/// Exact selected ranges only. No borrowed index, payloads, or later appends.
#[derive(Debug, Clone)]
pub(crate) struct CapturedReadEntries {
    partition: PartitionIncarnation,
    runs: SmallVec<[ActiveReadRun; 2]>,
}

/// Bytes of an operation that may be other than payload. A capture leaves so
/// many out of its count, and rather takes some operations too many.
const FRAMING: u64 = 512;

/// Most records and batches one capture takes. It also ends with the operation
/// that has it reach `bytes` stored payload bytes: the reply it is for is full
/// then, compressed payload only sooner.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CaptureLimits {
    pub(crate) records: usize,
    pub(crate) runs: usize,
    pub(crate) bytes: usize,
}

impl CapturedReadEntries {
    pub(crate) fn ranges(self) -> impl Iterator<Item = (OffsetIndexEntry, usize)> {
        self.runs
            .into_iter()
            .map(move |run| (run.entry_at(self.partition, 0), run.records as usize))
    }

    pub(crate) fn operations(&self) -> impl Iterator<Item = crate::OperationLocation> + '_ {
        self.runs.iter().map(|run| run.operation)
    }

    /// Selected ranges, one for each batch.
    pub(crate) fn len(&self) -> usize {
        self.runs.len()
    }

    /// Keep only the first `runs` ranges.
    pub(crate) fn truncate(&mut self, runs: usize) {
        self.runs.truncate(runs);
    }

    pub(crate) fn entries(self) -> impl Iterator<Item = OffsetIndexEntry> {
        // Capture checked both endpoints and the exact first selector.
        self.runs.into_iter().flat_map(move |run| {
            (0..run.records).map(move |delta| run.entry_at(self.partition, delta))
        })
    }
}

impl ActiveReadIndex {
    /// Copy ranges, not individual index entries. The counts and applied operation
    /// boundary are fixed now; subsequent appends cannot enlarge this read.
    pub(crate) fn capture(
        &self,
        partition: PartitionIncarnation,
        Range { start, end }: Range<Offset>,
        limits: CaptureLimits,
        through_operation: u64,
    ) -> Result<CapturedReadEntries, ActiveReadIndexError> {
        let mut captured = CapturedReadEntries {
            partition,
            runs: SmallVec::new(),
        };
        let count = end
            .get()
            .saturating_sub(start.get())
            .min(u64::try_from(limits.records).unwrap_or(u64::MAX));
        let end = start.get() + count;
        let mut next = start;
        let mut bytes = 0_u64;
        let mut extent = None;
        for run in self.runs_from(partition, start) {
            if next.get() == end {
                break;
            }
            if captured.runs.len() == limits.runs {
                return Ok(captured);
            }
            // Batches of one operation, and operations of one compressed group,
            // share an extent.
            if extent != Some(run.operation.entry_offset) {
                if bytes >= limits.bytes as u64 {
                    return Ok(captured);
                }
                extent = Some(run.operation.entry_offset);
                bytes += run.operation.entry_bytes.saturating_sub(FRAMING);
            }
            let first = run
                .entry(partition, next)
                .ok_or(ActiveReadIndexError::MissingOffset(next))?;
            if run.operation.op_number > through_operation {
                return Ok(captured);
            }
            let stop = run
                .end_offset()
                .ok_or(ActiveReadIndexError::PositionOverflow)?
                .get()
                .min(end);
            let records = u32::try_from(stop - next.get())
                .map_err(|_| ActiveReadIndexError::PositionOverflow)?;
            first
                .location
                .record_index
                .checked_add(records - 1)
                .ok_or(ActiveReadIndexError::PositionOverflow)?;
            captured.runs.push(ActiveReadRun {
                first_offset: next,
                records,
                first_record_index: first.location.record_index,
                ..*run
            });
            next = Offset::new(stop);
        }
        if next.get() != end {
            return Err(ActiveReadIndexError::MissingOffset(next));
        }
        Ok(captured)
    }
}

#[cfg(test)]
mod tests;
