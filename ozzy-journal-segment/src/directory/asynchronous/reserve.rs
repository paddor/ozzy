//! Free space that a replacement log leaves to others on the device.

use super::Limits;
use crate::async_files::Access;
use std::{io, path::Path};

/// Bytes that must stay free after each allocation for a replacement, if it
/// can wait for room. The check and the allocation are two operations, so
/// others can take space between them.
#[derive(Clone, Copy, Debug)]
pub(super) struct Reserve(Option<u64>);

impl Reserve {
    /// For a replacement without which the copy cannot go on. It may take the
    /// last space.
    pub(super) const NONE: Self = Self(None);

    /// A copy that takes a whole log from another one can wait: a voter keeps
    /// its own until then, and a recovering copy has no vote to lose. Others
    /// cannot: a checkpoint without room fences its owner. So one largest
    /// checkpoint stays free, and one segment for a spare.
    pub(super) const fn of(limits: &Limits) -> Self {
        Self(Some(Self::bytes(limits)))
    }

    /// What [`Self::of`] keeps free.
    pub(super) const fn bytes(limits: &Limits) -> u64 {
        let checkpoint = limits.checkpoint.max_state_bytes;
        checkpoint.saturating_add(limits.io.max_segment_bytes)
    }

    /// Fail as a full device does unless the reserve stays free beside
    /// `bytes` more on the device that holds `root`.
    pub(super) async fn claim(self, access: &Access, root: &Path, bytes: u64) -> io::Result<()> {
        let Some(reserve) = self.0 else {
            return Ok(());
        };
        let free = access.free_space(root.to_path_buf()).await?;
        if free < bytes.saturating_add(reserve) {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "a staged log would take the space kept free on the device",
            ));
        }
        Ok(())
    }
}
