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
    turn: Option<Turn>,
    busy: Busy,
    /// Segments that did not hold what was written, as the journal selected
    /// them. It may have others in their place by now.
    damaged: Vec<SegmentReference>,
}

/// One look at every segment that is sealed when it begins. Those sealed later
/// wait for the next one, or it might never end.
#[derive(Debug)]
struct Turn {
    /// The newest of them.
    last: u64,
    /// The newest one that is done.
    after: Option<u64>,
    /// The one that is partly read.
    reading: Option<SegmentCheck>,
}

impl Turn {
    /// `None` if `segments` has no sealed one.
    fn new(segments: &[SegmentReference]) -> Option<Self> {
        let mut sealed = segments.iter().filter(|it| it.sealed.is_some());
        sealed.next_back().map(|newest| Self {
            last: newest.segment_id,
            after: None,
            reading: None,
        })
    }

    /// Be done with a segment that is no longer among `segments`. What took its
    /// place, if anything did, was written a moment ago.
    fn skip_replaced(&mut self, segments: &[SegmentReference]) {
        let replaced = |it: &mut SegmentCheck| !segments.contains(&it.segment());
        if let Some(gone) = self.reading.take_if(replaced) {
            self.after = Some(gone.segment().segment_id);
        }
    }

    /// The segment to read now, `None` after the last one.
    fn next(&mut self, journal: &GroupJournal) -> Result<Option<SegmentCheck>, DirectoryError> {
        self.skip_replaced(&journal.manifest().segments);
        if let Some(segment) = self.reading.take() {
            return Ok(Some(segment));
        }
        let next = SegmentCheck::next(journal, self.after)?;
        Ok(next.filter(|it| it.segment().segment_id <= self.last))
    }
}

impl Check {
    /// Let go of the segment, for another log may take the place of this one. A
    /// running step ends without effect.
    pub(super) fn clear(&mut self) {
        if let Some(turn) = &mut self.turn {
            turn.reading = None;
        }
        self.busy = Busy::default();
    }

    /// Let go of the segment if it is not among `segments`, those that the
    /// journal selects now.
    pub(super) fn selected(&mut self, segments: &[SegmentReference]) {
        if let Some(turn) = &mut self.turn {
            turn.skip_replaced(segments);
        }
    }

    /// Capture the next part of a turn, or the first one of a new turn, without
    /// file access. `None` at its end.
    pub(in crate::replica_journal) fn begin(
        &mut self,
        journal: &GroupJournal,
        new: bool,
    ) -> Result<Option<PreparedCheck>, JournalError> {
        if self.busy.get() {
            return Err(JournalError::WouldBlock);
        }
        let segments = &journal.manifest().segments;
        self.damaged.retain(|it| segments.contains(it));
        if new || self.turn.is_none() {
            self.turn = Turn::new(segments);
        }
        let Some(turn) = &mut self.turn else {
            return Ok(None);
        };
        let Some(segment) = turn.next(journal)? else {
            self.turn = None;
            return Ok(None);
        };
        let slot = self.busy.start();
        Ok(Some(PreparedCheck { segment, slot }))
    }

    /// Keep what a step found. An error says that the step did not count.
    pub(in crate::replica_journal) fn complete(
        &mut self,
        done: ReadCheck,
        journal: &GroupJournal,
    ) -> Result<StorageCheck, JournalError> {
        let ReadCheck { of, result } = done;
        let turn = self.turn.as_mut().filter(|_| self.busy.issued(&of.slot));
        let turn = turn.ok_or(JournalError::CompletionMismatch)?;
        let segment = of.segment.segment();
        let (bytes, damage) = match result {
            Ok(read) if !read.complete => {
                turn.reading = Some(of.segment);
                return Ok(StorageCheck::Part { bytes: read.bytes });
            }
            Ok(read) => (read.bytes, None),
            Err(error) if error.is_damage() => (0, Some(error)),
            Err(error) => return Err(error.into()),
        };
        let id = segment.segment_id;
        turn.after = Some(id);
        // Nobody needs what a segment held that went meanwhile.
        let damage = damage.filter(|_| journal.manifest().segments.contains(&segment));
        self.damaged.retain(|it| *it != segment);
        if damage.is_some() {
            self.damaged.push(segment);
        }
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
