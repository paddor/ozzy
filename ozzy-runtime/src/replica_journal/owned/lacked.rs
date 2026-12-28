//! What an attempt to copy a log had no room for. The same log does not begin
//! again before there is that much, only to be copied and removed.

use super::{GroupJournal, JournalError};
use ozzy_journal_segment::{NoRoom, SuffixInstaller, room_for_log};
use ozzy_replication::{Prefix, recovery::CheckpointAnchor};

/// A log that the device had no room for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::replica_journal) struct Lacked {
    /// What came before its first operation.
    after: Prefix,
    /// What it needs at least, with the image it goes with.
    bytes: u64,
}

impl Lacked {
    /// The log that starts with `anchor`, or else with the first operation. It
    /// ran out of room with this much of it `staged`, and needed `more`.
    pub(super) fn new(anchor: Option<CheckpointAnchor>, staged: u64, more: u64) -> Self {
        let image = anchor.map_or(0, |anchor| anchor.state_bytes);
        Self {
            after: first_missing(anchor),
            bytes: staged.saturating_add(image).saturating_add(more),
        }
    }

    /// As [`Self::new`], when `staging` found no room for `full`. `None` if it
    /// exceeds a limit, as no space helps that.
    pub(super) fn segment(
        anchor: Option<CheckpointAnchor>,
        staging: &SuffixInstaller,
        full: &NoRoom,
        segment_bytes: u64,
    ) -> Option<Self> {
        let room = !full.is_over_limit();
        room.then(|| Self::new(anchor, staging.staged_bytes(), segment_bytes))
    }

    /// Whether the log that starts with `anchor` may begin on the device of
    /// `journal`. Only the one that `lacked` room before may not.
    pub(super) async fn check(
        lacked: Option<Self>,
        anchor: Option<CheckpointAnchor>,
        journal: &GroupJournal,
    ) -> Result<Result<(), NoRoom>, JournalError> {
        match lacked.filter(|lacked| lacked.after == first_missing(anchor)) {
            Some(lacked) => Ok(room_for_log(journal, lacked.bytes).await?),
            None => Ok(Ok(())),
        }
    }
}

/// What a log that starts with `anchor` starts after.
fn first_missing(anchor: Option<CheckpointAnchor>) -> Prefix {
    anchor.map_or(Prefix::GENESIS, |anchor| anchor.predecessor)
}
