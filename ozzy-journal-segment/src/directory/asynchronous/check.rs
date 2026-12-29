//! Fresh reads of sealed segments. Records nobody reads for months can be
//! damaged on their device meanwhile, and the next to notice would be a
//! recovery that needs them.

use super::groups::{GroupScope, Groups};
use super::{DirectoryError, Journal};
use crate::{SegmentReference, retention::PreparedSegmentLease};
use std::io;

/// Bytes one read takes beyond the next group.
const READ_AHEAD: usize = 256 * 1024;

/// One sealed segment that is read from its device and compared with the digest
/// its journal selected it by. It protects the file from deletion and holds one
/// group and a little more in memory, never the segment.
#[derive(Debug)]
pub struct SegmentCheck {
    segment: SegmentReference,
    state: State,
    _lease: PreparedSegmentLease,
}

#[derive(Debug)]
enum State {
    Captured(Box<GroupScope>),
    Reading(Box<Groups>),
    /// The whole segment matched, or a step failed or was canceled.
    Ended,
}

/// What one step of a check read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckedBytes {
    /// Segment bytes read and found intact.
    pub bytes: u64,
    /// The whole segment is intact.
    pub complete: bool,
}

impl SegmentCheck {
    /// Capture the oldest sealed segment of `journal` past segment `after`,
    /// without file access. The active segment is not among them: writes still
    /// change it.
    pub fn next(journal: &Journal, after: Option<u64>) -> Result<Option<Self>, DirectoryError> {
        let segments = journal.manifest.segments.iter();
        let mut sealed = segments.filter(|it| it.sealed.is_some());
        let Some(reference) = sealed.find(|it| after.is_none_or(|after| it.segment_id > after))
        else {
            return Ok(None);
        };
        let pins = &journal.run.pins;
        Ok(Some(Self {
            segment: *reference,
            state: State::Captured(Box::new(journal.group_scope(*reference)?.stored())),
            _lease: pins.protect_prepared_segment(reference.segment_id)?,
        }))
    }

    /// The segment, as the journal selected it.
    pub const fn segment(&self) -> SegmentReference {
        self.segment
    }

    /// Read whole groups until `bytes` are checked or the segment ends. After an
    /// error or a cancellation the check cannot go on.
    pub async fn step(&mut self, bytes: u64) -> Result<CheckedBytes, DirectoryError> {
        let mut groups = match std::mem::replace(&mut self.state, State::Ended) {
            State::Captured(scope) => scope.open_reading_ahead(None, READ_AHEAD).await?,
            State::Reading(groups) => groups,
            State::Ended => return Err(DirectoryError::SegmentMismatch(self.segment.segment_id)),
        };
        let mut checked = CheckedBytes {
            bytes: 0,
            complete: false,
        };
        while checked.bytes < bytes {
            let Some(group) = groups.next().await? else {
                groups.finish().await?;
                checked.complete = true;
                return Ok(checked);
            };
            checked.bytes += group.consumed_bytes() as u64;
        }
        self.state = State::Reading(groups);
        Ok(checked)
    }
}

impl DirectoryError {
    /// Whether a check that failed with this found damage: bytes that are not
    /// what was written, or that the device cannot read. Otherwise the check
    /// itself could not run, such as without a free file handle.
    pub fn is_damage(&self) -> bool {
        match self {
            Self::Io(error) => unreadable(error),
            Self::Codec(_)
            | Self::Operation(_)
            | Self::Writer(_)
            | Self::SegmentMismatch(_)
            | Self::RetentionScanBudget
            | Self::GroupAuthorityMismatch => true,
            _ => false,
        }
    }
}

/// Whether `error` says that a file or its bytes are lost. Linux reports those
/// as `EIO`, and some filesystems as `ENODATA`, `EBADMSG`, or `EUCLEAN`.
fn unreadable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData
    ) || matches!(error.raw_os_error(), Some(5 | 61 | 74 | 117))
}
