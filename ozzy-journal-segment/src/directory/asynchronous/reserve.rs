//! Free space that a voter's replacement log leaves to others on the device.

use super::Journal;
use crate::directory::is_recovery_marker;
use std::io;

/// Bytes that must stay free after each allocation for a replacement, if it
/// can wait for room. The check and the allocation are two operations, so
/// others can take space between them.
#[derive(Clone, Copy, Debug)]
pub(super) struct Reserve(Option<u64>);

impl Reserve {
    /// For a replacement without which the copy cannot go on. It may take the
    /// last space.
    pub(super) const NONE: Self = Self(None);

    /// A voter keeps a whole log until the new one is selected, so its
    /// replacement can wait. Others cannot: a checkpoint without room fences
    /// its owner. So one largest checkpoint stays free, and one segment for
    /// a spare.
    pub(super) fn of(journal: &Journal) -> Self {
        let stored = journal.configuration.as_deref();
        if stored.is_some_and(is_recovery_marker) {
            return Self::NONE;
        }
        let limits = &journal.limits;
        let checkpoint = limits.checkpoint.max_state_bytes;
        Self(Some(checkpoint.saturating_add(limits.io.max_segment_bytes)))
    }

    /// Fail as a full device does unless the reserve stays free beside
    /// `bytes` more.
    pub(super) async fn claim(self, journal: &Journal, bytes: u64) -> io::Result<()> {
        let Some(reserve) = self.0 else {
            return Ok(());
        };
        let root = journal.root().to_path_buf();
        let free = journal.access.free_space(root).await?;
        if free < bytes.saturating_add(reserve) {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "a staged log would take the space kept free on the device",
            ));
        }
        Ok(())
    }
}
