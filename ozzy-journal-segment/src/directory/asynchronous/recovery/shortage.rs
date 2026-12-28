//! A recovery on a device without room for it.

use super::RecoveryDirectory;
use crate::async_files::Access;
use crate::directory::asynchronous::{Journal, reserve::Reserve, unselected::withdraw_metadata};
use crate::directory::sealed_source;
use crate::directory::segment_reference_name;
use crate::room::room;
use crate::{DirectoryError, NoRoom, SegmentReference, segment_index_name};
use ozzy_io::{OpenMode, Operation};
use std::io::ErrorKind;
use std::path::Path;

/// The room that a recovery beside the old files needs, and does not have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Shortage {
    /// Free bytes it needs at least, going by the old log. That of another
    /// copy can be larger.
    pub needed: u64,
    /// Free bytes the device has.
    pub free: u64,
}

impl RecoveryDirectory {
    /// Whether the device lacks the room to take the log again beside this
    /// one, which stays until then, or to repair it. Changes nothing. Reads
    /// the segments only when a repair might fit where a log does not.
    pub async fn shortage(&mut self) -> Result<Option<Shortage>, DirectoryError> {
        let free = self.access.free_space(self.root().to_path_buf()).await?;
        let reserve = Reserve::bytes(&self.limits);
        let segments = &self.manifest.segments;
        let written = |segment: &SegmentReference| match segment.sealed {
            Some(sealed) => sealed.valid_bytes,
            None => segment.capacity,
        };
        let log = segments.iter().map(written);
        let indexes = self.index_bytes().await?;
        let mut needed = log.fold(reserve.saturating_add(indexes), u64::saturating_add);
        if free >= needed {
            return Ok(None);
        }
        if segments.len() > 1 {
            let damaged = self.sealed_damage(self.limits.io.max_segment_bytes).await?;
            let damaged = damaged.filter(|damaged| !damaged.is_empty());
            if let Some(damaged) = damaged {
                let segments = self.manifest.segments.iter();
                let lost = segments
                    .filter(|segment| damaged.iter().any(|it| it.segment_id == segment.segment_id))
                    .map(|segment| segment.capacity);
                needed = needed.min(lost.fold(reserve, u64::saturating_add));
            }
        }
        Ok((free < needed).then_some(Shortage { needed, free }))
    }

    /// What the indexes take that this log has. One can be as large as its
    /// segment.
    async fn index_bytes(&self) -> Result<u64, DirectoryError> {
        let group = self.manifest.identity.group_id;
        let mut bytes = 0_u64;
        for pair in self.manifest.segments.windows(2) {
            let name = segment_index_name(sealed_source(group, &pair[0], &pair[1])?);
            let path = self.root().join("indexes").join(name);
            let opened = self.access.open(path, OpenMode::Read, false, false).await;
            let handle = match opened {
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                opened => opened?,
            };
            bytes = bytes.saturating_add(self.access.length(&handle).await?);
            self.access.done(Operation::Close { handle }).await?;
        }
        Ok(bytes)
    }

    /// Remove the `segments` that an attempt wrote, and what it published to
    /// select them. The selection did not change.
    pub(super) async fn withdraw(
        &self,
        segments: &[SegmentReference],
    ) -> Result<(), DirectoryError> {
        for segment in segments {
            let path = self.root().join(segment_reference_name(*segment));
            self.access.remove_staged(path).await?;
        }
        let directory = self.root().join("segments");
        self.access.sync_removals(directory).await?;
        let selected = (self.current, &self.manifest);
        withdraw_metadata(&self.access, self.root(), self.limits, selected).await
    }

    /// The store of the nonvoting `journal`, to recover it anew.
    pub(super) async fn of(journal: Journal) -> Result<Self, DirectoryError> {
        journal.writer.close().await?;
        Ok(Self {
            directory: journal.directory,
            access: journal.access,
            manifest: journal.manifest,
            current: journal.current,
            configuration: journal
                .configuration
                .ok_or(DirectoryError::ConfigurationMismatch)?,
            limits: journal.limits,
        })
    }
}

/// Whether a log of `bytes` from another copy still fits on the device of
/// `journal`. Others can take that space at any time.
pub async fn room_for_log(
    journal: &Journal,
    bytes: u64,
) -> Result<Result<(), NoRoom>, DirectoryError> {
    let reserve = Reserve::of(&journal.limits);
    let claimed = reserve.claim(&journal.access, journal.root(), bytes).await;
    Ok(room(claimed)?)
}

/// Take back a configuration that was written to `temporary` in the store at
/// `root` and not selected.
pub(super) async fn remove_configuration(
    access: &Access,
    root: &Path,
    temporary: String,
) -> Result<(), DirectoryError> {
    for name in [format!(".{temporary}.tmp"), temporary] {
        access.remove_staged(root.join(name)).await?;
    }
    access.sync_removals(root.to_path_buf()).await?;
    Ok(())
}
