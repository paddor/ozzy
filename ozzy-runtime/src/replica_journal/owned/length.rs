//! The active segment's file length stays a window ahead of its appends, so
//! they overwrite reserved space instead of extending the file, which ext4
//! runs one write at a time (see `SegmentExtension`). Recovery scans a zero
//! tail up to the length, so the window stays small.

use ozzy_journal::progress::JournalGeneration;
use ozzy_journal_segment::{
    SegmentExtension, SegmentWriter, WRITE_GROUP_ALIGNMENT, WriterPosition,
};
use std::io;

/// Bytes the length runs ahead of the appends. It grows again once less
/// than half remains: one job per 16 MiB appended.
const WINDOW: u64 = 32 << 20;

#[derive(Debug)]
pub(super) struct Length {
    window: u64,
    /// Segment and writer generation the known length belongs to.
    segment: Option<Segment>,
    /// The file length at least, as the last job found it.
    known: u64,
    running: bool,
}

type Segment = (u64, JournalGeneration);

/// Captured length growth for a job beside writes.
#[derive(Debug)]
pub(in crate::replica_journal) struct LengthWork {
    segment: Segment,
    extension: SegmentExtension,
}

/// Finished length growth awaiting its owner.
#[derive(Debug)]
pub(in crate::replica_journal) struct LengthDone {
    segment: Segment,
    result: io::Result<u64>,
}

impl LengthWork {
    pub(in crate::replica_journal) async fn run(self) -> LengthDone {
        LengthDone {
            segment: self.segment,
            result: self.extension.run().await,
        }
    }
}

impl Default for Length {
    fn default() -> Self {
        Self::new(WINDOW)
    }
}

impl Length {
    pub(super) const fn new(window: u64) -> Self {
        Self {
            window,
            segment: None,
            known: 0,
            running: false,
        }
    }

    /// Capture growth of `writer`'s file once less than half the window
    /// remains past its written end and the `queued` bytes after it. The
    /// first job on a segment reads its length; a recycled spare has its
    /// whole capacity already.
    pub(super) fn take(&mut self, writer: &SegmentWriter, queued: u64) -> Option<LengthWork> {
        if self.running {
            return None;
        }
        let position = writer.written_position();
        let active = segment(position);
        if self.segment != Some(active) {
            self.segment = Some(active);
            self.known = 0;
        }
        let ahead = position.end_offset().saturating_add(queued);
        let low = ahead.saturating_add(self.window / 2);
        if self.known >= low.min(writer.header().capacity()) {
            return None;
        }
        let end = ahead
            .saturating_add(self.window)
            .next_multiple_of(WRITE_GROUP_ALIGNMENT as u64);
        let extension = writer.extension(low, end).ok()?;
        self.running = true;
        Some(LengthWork {
            segment: active,
            extension,
        })
    }

    /// Record a finished job against the `active` writer position. A failure
    /// on the active segment is returned; one on a segment a roll or an
    /// installation replaced since is not.
    pub(super) fn complete(
        &mut self,
        done: LengthDone,
        active: Option<WriterPosition>,
    ) -> io::Result<()> {
        self.running = false;
        if active.map(segment) != Some(done.segment) || self.segment != Some(done.segment) {
            return Ok(());
        }
        match done.result {
            Ok(length) => self.known = self.known.max(length),
            // The capacity is reserved, so appends past the length still fit.
            Err(error) if crate::replica_journal::error::storage_full(&error) => {
                crate::profiling::log(
                    crate::profiling::Level::Warn,
                    &format!("replica journal segment length did not grow: {error}"),
                );
                self.known = u64::MAX;
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }
}

fn segment(position: WriterPosition) -> Segment {
    (position.segment_id(), position.generation())
}
