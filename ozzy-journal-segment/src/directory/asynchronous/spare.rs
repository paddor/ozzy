//! The spare: one segment file per partition, kept for the next new segment.
//! A retired one keeps its written blocks, like one the device zeroed at
//! allocation, and appends into them skip the metadata commit that the first
//! write into an unwritten extent costs.
//! Preparation allocates the spare ahead, so a roll needs no new space.

use super::Journal;
use crate::async_files::Access;
use crate::directory::{DirectoryError, segment_name, spare_segment_name};
use crate::room::StepError;
use ozzy_io::{Handle, OpenMode, Operation, SyncMode};
use std::{
    io,
    path::{Path, PathBuf},
};

/// Captured spare preparation; it borrows no journal, so it runs beside
/// writes. It must not overlap a roll, an installation, or cleanup.
#[derive(Debug)]
pub struct SparePreparation {
    access: Access,
    root: PathBuf,
    capacity: u64,
}

impl SparePreparation {
    /// Make sure the spare exists and has the active segment's capacity
    /// allocated. A spare this call created and could not allocate is removed
    /// again; an existing one stays. `StorageFull` means the device lacks room
    /// for another segment.
    pub async fn run(self) -> Result<(), DirectoryError> {
        let path = self.root.join(spare_segment_name());
        let created = self
            .access
            .open(path.clone(), OpenMode::CreateNew, false, false)
            .await;
        let (file, created) = match created {
            Ok(file) => (file, true),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (
                self.access
                    .open(path.clone(), OpenMode::ReadWrite, false, false)
                    .await?,
                false,
            ),
            Err(error) => return Err(error.into()),
        };
        // Allocating a segment's space can take long. On the data workers,
        // a roll's publication on the progress workers never waits for it,
        // even when every partition rolls at once.
        let bulk = self.access.bulk();
        let allocated = async {
            bulk.done_transfer(Operation::Allocate {
                handle: file.clone(),
                offset: 0,
                length: self.capacity,
            })
            .await?;
            bulk.done_transfer(Operation::Sync {
                handle: file.clone(),
                mode: SyncMode::Data,
            })
            .await
        }
        .await;
        self.access.done(Operation::Close { handle: file }).await?;
        if let Err(error) = allocated {
            if created {
                self.access.done(Operation::RemoveFile { path }).await?;
            }
            return Err(error.into());
        }
        if created {
            self.access
                .sync_directory(self.root.join("segments"))
                .await?;
        }
        Ok(())
    }
}

/// Create segment file `id` under `root`, refusing an existing one, move the
/// spare over it when there is one, and reserve `capacity` bytes. The spare's
/// old bytes stay unused capacity: groups of an earlier use never validate
/// against the new header. Without room everything is as before.
pub(super) async fn create_segment_file(
    access: &Access,
    root: &Path,
    id: u64,
    capacity: u64,
) -> io::Result<Handle> {
    let path = root.join(segment_name(id));
    let claimed = access
        .open(path.clone(), OpenMode::CreateNew, false, false)
        .await?;
    let moved = access
        .done(Operation::Rename {
            source: root.join(spare_segment_name()),
            destination: path.clone(),
        })
        .await;
    let (file, was_spare) = match moved {
        Ok(()) => {
            access.done(Operation::Close { handle: claimed }).await?;
            let opened = access.open(path.clone(), OpenMode::ReadWrite, false, false);
            (opened.await?, true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => (claimed, false),
        Err(error) => {
            if error.no_room().is_some() {
                access.remove_staged(path).await?;
            }
            return Err(error);
        }
    };
    let Err(error) = reserve(access, &file, capacity).await else {
        return Ok(file);
    };
    if error.no_room().is_some() {
        access.done(Operation::Close { handle: file }).await?;
        if was_spare {
            keep_as_spare(access, root, path).await?;
        } else {
            access.remove_staged(path).await?;
        }
    }
    Err(error)
}

/// Give `file` exactly `capacity` bytes that no other file can take.
async fn reserve(access: &Access, file: &Handle, capacity: u64) -> io::Result<()> {
    if access.length(file).await? > capacity {
        let handle = file.clone();
        let length = capacity;
        access.done(Operation::SetLength { handle, length }).await?;
    }
    access
        .done(Operation::Allocate {
            handle: file.clone(),
            offset: 0,
            length: capacity,
        })
        .await?;
    access.sync(file).await
}

/// Make the unselected segment at `path` the spare. A failure is a fault: it
/// must not look like lack of room.
pub(super) async fn keep_as_spare(access: &Access, root: &Path, path: PathBuf) -> io::Result<()> {
    let spare = Operation::Rename {
        source: path,
        destination: root.join(spare_segment_name()),
    };
    access.done(spare).await.map_err(io::Error::other)?;
    access.sync_removals(root.join("segments")).await
}

/// Remove the spare of `journal`, for room that something else needs more.
/// Returns whether there was one. No job may work on it.
pub async fn discard_spare(journal: &Journal) -> Result<bool, DirectoryError> {
    let path = journal.root().join(spare_segment_name());
    match journal.access.done(Operation::RemoveFile { path }).await {
        Ok(()) => {
            let segments = journal.root().join("segments");
            journal.access.sync_removals(segments).await?;
            Ok(true)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

impl Journal {
    /// Capture preparation of a spare with the active segment's capacity.
    pub fn prepare_spare(&self) -> Result<SparePreparation, DirectoryError> {
        self.healthy()?;
        Ok(SparePreparation {
            access: self.access.clone(),
            root: self.root().to_path_buf(),
            capacity: self.writer.header().capacity(),
        })
    }
}
