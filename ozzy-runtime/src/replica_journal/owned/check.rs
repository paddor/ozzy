//! One step of the storage check. It runs beside writes and rolls, and what it
//! finds never stops this copy: that happens where the bytes are needed.

use super::{
    JournalError,
    busy::{Busy, Slot},
};
use crate::replica_journal::StorageCheck;
use ozzy_journal_segment::{
    CheckedBytes, DirectoryError, GroupJournal, SegmentCheck, SegmentReference,
};

#[derive(Debug, Default)]
pub(in crate::replica_journal) struct Check {
    /// The segment that is partly read, and the one its caller had done before.
    cursor: Option<(Option<u64>, SegmentCheck)>,
    busy: Busy,
    /// Segments that did not hold what was written, as the journal selected
    /// them. It may have others in their place by now.
    damaged: Vec<SegmentReference>,
}

impl Check {
    /// Let go of the segment, for the journal is about to select others. A
    /// running step ends without effect.
    pub(super) fn clear(&mut self) {
        self.cursor = None;
        self.busy = Busy::default();
    }

    /// Capture the next part of the first sealed segment past `after`, without
    /// file access. `None` past the last one.
    pub(in crate::replica_journal) fn begin(
        &mut self,
        journal: &GroupJournal,
        after: Option<u64>,
    ) -> Result<Option<PreparedCheck>, JournalError> {
        if self.busy.get() {
            return Err(JournalError::WouldBlock);
        }
        let segments = &journal.manifest().segments;
        self.damaged.retain(|it| segments.contains(it));
        let segment = match self.cursor.take() {
            Some((from, segment)) if from == after => Some(segment),
            _ => SegmentCheck::next(journal, after)?,
        };
        Ok(segment.map(|segment| PreparedCheck {
            after,
            segment,
            slot: self.busy.start(),
        }))
    }

    /// Keep what a step found. An error says that the step did not count.
    pub(in crate::replica_journal) fn complete(
        &mut self,
        done: ReadCheck,
    ) -> Result<StorageCheck, JournalError> {
        let ReadCheck { of, result } = done;
        if !self.busy.issued(&of.slot) {
            return Err(JournalError::CompletionMismatch);
        }
        let segment = of.segment.segment();
        let (bytes, damage) = match result {
            Ok(read) if !read.complete => {
                self.cursor = Some((of.after, of.segment));
                return Ok(StorageCheck::Part { bytes: read.bytes });
            }
            Ok(read) => (read.bytes, None),
            Err(error) if error.is_damage() => (0, Some(error)),
            Err(error) => return Err(error.into()),
        };
        self.damaged.retain(|it| *it != segment);
        if damage.is_some() {
            self.damaged.push(segment);
        }
        let id = segment.segment_id;
        Ok(StorageCheck::Segment { id, bytes, damage })
    }

    /// How many of the segments that `journal` uses are known to be damaged.
    pub(super) fn damaged_segments(&self, journal: &GroupJournal) -> usize {
        let segments = &journal.manifest().segments;
        let damaged = self.damaged.iter();
        damaged.filter(|it| segments.contains(it)).count()
    }
}

/// The next part of a segment, to read without the owner.
#[derive(Debug)]
pub(in crate::replica_journal) struct PreparedCheck {
    after: Option<u64>,
    segment: SegmentCheck,
    slot: Slot,
}

/// A part that was read, or failed.
#[derive(Debug)]
pub(in crate::replica_journal) struct ReadCheck {
    of: PreparedCheck,
    result: Result<CheckedBytes, DirectoryError>,
}

impl PreparedCheck {
    pub(in crate::replica_journal) async fn read(mut self, bytes: u64) -> ReadCheck {
        let result = self.segment.step(bytes).await;
        ReadCheck { of: self, result }
    }
}
