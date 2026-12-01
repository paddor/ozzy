//! Incremental physical and canonical validation under explicit work budgets.

use super::{HistoryError, JournalGeneration, LogPosition};
use crate::codec::GroupWalk;
use crate::{ChainPosition, CodecError, CurrentReference, SEGMENT_HEADER_BYTES, SegmentHeader};
use std::time::{Duration, Instant};

/// Maximum encoded bytes read and cooperative processing time per step.
///
/// A filesystem call or one physical-group decode cannot be interrupted. Time
/// limits are checked between those units; they are not hard latency guarantees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageValidationBudget {
    /// Maximum physical bytes read in this maintenance step.
    pub max_read_bytes: usize,
    /// Cooperative elapsed-time bound between complete decoding or scan units.
    pub max_work: Duration,
}

impl Default for StorageValidationBudget {
    fn default() -> Self {
        Self {
            max_read_bytes: 256 * 1024,
            max_work: Duration::from_millis(2),
        }
    }
}

impl StorageValidationBudget {
    /// Whether the byte and cooperative time bounds permit a validation step.
    pub const fn is_valid(self) -> bool {
        self.max_read_bytes > 0 && !self.max_work.is_zero()
    }
}

/// Cooperative time bound of one validation step: the first unit always
/// runs; later units run while the step's work time remains.
#[derive(Debug, Clone, Copy)]
pub(super) struct StepClock {
    pub(super) started: Instant,
    pub(super) max_work: Duration,
}

impl StepClock {
    fn allows(self, progressed: bool) -> bool {
        !progressed || self.started.elapsed() < self.max_work
    }
}

#[derive(Debug)]
pub(super) struct SegmentWork<F> {
    pub(super) file: F,
    pub(super) length: usize,
    first_group_number: u64,
    first_chain: ChainPosition,
    /// The checked segment header and the walk over its groups, once read.
    decoding: Option<(SegmentHeader, GroupWalk)>,
}

/// Exact source and work completed by one successful validation step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageValidationStep {
    /// Exact captured manifest-selection reference.
    pub current: CurrentReference,
    /// Owning journal generation fencing obsolete physical completions.
    pub generation: JournalGeneration,
    /// Exact inclusive canonical operation prefix captured by this work.
    pub through: LogPosition,
    /// Physical segment identity.
    pub segment_id: u64,
    /// Encoded segment bytes read this step, excluding authority metadata.
    pub checked_bytes: u64,
    /// False while reading or decoding the current segment is incomplete.
    pub segment_complete: bool,
    /// Includes the current segment until its final digest is verified.
    pub remaining_segments: usize,
}

impl<F> SegmentWork<F> {
    pub(super) fn new(file: F, length: usize, reference: crate::SegmentReference) -> Self {
        Self {
            file,
            length,
            first_group_number: reference.first_group_number,
            first_chain: reference.first_chain,
            decoding: None,
        }
    }

    pub(super) fn advance<S: super::Source>(
        &mut self,
        history: &super::HistoryState<S>,
        index: usize,
        clock: StepClock,
        progressed: bool,
    ) -> Result<bool, HistoryError> {
        let reference = history.pin.references()[index];
        let mut progressed = progressed;
        if self.decoding.is_none()
            && history.bytes.len() >= SEGMENT_HEADER_BYTES
            && clock.allows(progressed)
        {
            let header = crate::decode_segment_header(&history.bytes[..SEGMENT_HEADER_BYTES])?;
            if header.group_id() != history.identity.group_id
                || header.segment_id() != reference.segment_id
                || header.capacity() != reference.capacity
            {
                return Err(HistoryError::Source);
            }
            let walk = GroupWalk::new(&header, self.first_group_number, self.first_chain);
            self.decoding = Some((header, walk));
            progressed = true;
        }
        while self
            .decoding
            .as_ref()
            .is_some_and(|(_, walk)| (walk.offset as usize) < history.bytes.len())
            && clock.allows(progressed)
        {
            if !self.decode_next(history)? {
                break;
            }
            progressed = true;
        }
        let Some((_, walk)) = self
            .decoding
            .as_ref()
            .filter(|(_, walk)| walk.offset as usize == self.length)
        else {
            return Ok(false);
        };
        if walk.digest.finish() != history.seal(index).digest
            || super::before(walk.chain) != history.segment_end(index)
        {
            return Err(HistoryError::Source);
        }
        Ok(true)
    }

    fn decode_next<S: super::Source>(
        &mut self,
        history: &super::HistoryState<S>,
    ) -> Result<bool, HistoryError> {
        let Some((header, walk)) = self.decoding.as_mut() else {
            return Ok(false);
        };
        let start = walk.next_start(history.decode)?;
        let group = match crate::decode_group(
            header,
            start,
            &history.bytes[walk.offset as usize..],
            history.decode,
        ) {
            Ok(group) => group,
            Err(CodecError::Truncated { .. }) if history.bytes.len() < self.length => {
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        for operation in &group.operations {
            history.check_operation(operation)?;
        }
        walk.advance(&group, history.decode)?;
        Ok(true)
    }
}
