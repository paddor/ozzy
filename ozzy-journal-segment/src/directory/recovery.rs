//! Persistent nonvoting configuration marker for explicit lost-store recovery.

use crate::async_files::Access;
use crate::{CanonicalStateRecoveryError, CurrentReference, LogPosition};
use ozzy_io::{Class, Local, Operation};
use ozzy_journal::progress::JournalGeneration;
use std::{io, path::Path};

use super::{DirectoryError, validate_configuration_length};

const MAGIC: &[u8; 8] = b"OZYRECOV";
const MARKER_BYTES: usize = 64;

pub(crate) mod repair;
pub use repair::{RepairRange, RepairSource, SealedRepairLimits};

/// Exact synchronized image authorized by an external nonvoting recovery core.
///
/// These fields assert consensus authority; storage only checks their physical
/// consequences. A stale publication may not change a newer selected image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryPublication {
    /// Complete selected metadata generation, including its digest.
    pub current: CurrentReference,
    /// Fresh local writer incarnation for the installed replacement.
    pub generation: JournalGeneration,
    /// Both the durable promise and last installed normal view.
    pub view: u64,
    /// Full selected accepted history, including uncommitted operations.
    pub accepted: LogPosition,
    /// Primary snapshot's known commit floor, never inferred from sync.
    pub committed: LogPosition,
}

/// A replacement could not be safely admitted as intact disk state.
#[derive(Debug, thiserror::Error)]
pub enum RecoveryPublicationError {
    /// The claimed publication does not match the complete stable local image.
    #[error("recovery publication does not match the synchronized selected image")]
    ImageMismatch,
    /// The exact marker, configuration, metadata, or files could not be published.
    #[error(transparent)]
    Directory(#[from] DirectoryError),
    /// Full private application-history validation failed before publication.
    #[error(transparent)]
    Canonical(#[from] CanonicalStateRecoveryError),
    /// File creation, synchronization, or rename failed; reopen to resolve state.
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Whether the store at `root` was left in the middle of a nonvoting
/// recovery: its `CONFIGURATION` holds the marker in place of the group's
/// configuration. Reads the file directly, for a start that has not yet
/// opened a file backend.
///
/// # Errors
///
/// Fails when the file cannot be read. A missing file is no marker.
pub fn recovery_unfinished(root: &Path) -> io::Result<bool> {
    use io::Read;
    let mut head = [0; MAGIC.len()];
    let mut file = match std::fs::File::open(root.join(super::CONFIGURATION_FILE)) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    let mut read = 0;
    while read < head.len() {
        match file.read(&mut head[read..])? {
            0 => return Ok(false),
            bytes => read += bytes,
        }
    }
    Ok(is_recovery_marker(&head))
}

/// Whether a stop interrupted the creation of a store. Such a store has no
/// `CURRENT`, which comes last, so it is not `made`. It has at most the one
/// segment that comes after the `marker`. It never opened, so it never voted.
fn interrupted(made: bool, segments: usize, marker: bool) -> bool {
    !made && segments <= usize::from(marker)
}

/// Whether a stop interrupted the creation of the store at `root`, which only
/// the caller uses. As [`discard_unmade`], but with a file backend, and it
/// removes nothing.
///
/// # Errors
///
/// Fails when nothing is at `root`, and on any filesystem failure.
pub async fn is_unmade(io: &Local, root: &Path) -> io::Result<bool> {
    let access = Access::new(io.clone(), None);
    let directory = access.open_directory(root.into()).await?;
    access.done(Operation::Close { handle: directory }).await?;
    let absent = |error: &io::Error| error.kind() == io::ErrorKind::NotFound;
    let made = match access.read_head(root.join(super::CURRENT_FILE), 1).await {
        Ok(_) => true,
        Err(error) if absent(&error) => false,
        Err(error) => return Err(error),
    };
    let page = Operation::ReadDirectoryPage {
        path: root.join("segments"),
        after: None,
        max_entries: 2,
        max_name_bytes: 1024,
    };
    let segments = match access.execute(Class::Progress, page).await {
        Ok(mut page) => {
            let entries = page.take_directory().ok_or(io::ErrorKind::InvalidData)?;
            entries.len()
        }
        Err(error) if absent(&error) => 0,
        Err(error) => return Err(error),
    };
    let configuration = root.join(super::CONFIGURATION_FILE);
    let marker = match access.read_head(configuration, MAGIC.len()).await {
        Ok(head) => is_recovery_marker(&head),
        Err(error) if absent(&error) => false,
        Err(error) => return Err(error),
    };
    Ok(interrupted(made, segments, marker))
}

/// Remove the store at `root` if a stop interrupted its creation, and say
/// whether it did. It never opened, so it never voted.
///
/// # Errors
///
/// Fails when another process holds the store, and on any filesystem
/// failure.
pub fn discard_unmade(root: &Path) -> io::Result<bool> {
    let unmade = || {
        let segments = match std::fs::read_dir(root.join("segments")) {
            Ok(segments) => segments.count(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(error) => return Err(error),
        };
        let made = root.join(super::CURRENT_FILE).try_exists()?;
        Ok(interrupted(made, segments, recovery_unfinished(root)?))
    };
    if !root.try_exists()? || !unmade()? {
        return Ok(false);
    }
    let mut options = std::fs::OpenOptions::new();
    let lock = options.write(true).create(true).truncate(false);
    let lock = lock.open(root.join(super::LOCK_FILE))?;
    lock.try_lock()?;
    // Whoever held the lock before may have finished it.
    if !unmade()? {
        return Ok(false);
    }
    // The marker goes last: a stop in between leaves a store that still counts
    // as unmade.
    match std::fs::remove_dir_all(root.join("segments")) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
        _ => std::fs::File::open(root)?.sync_all()?,
    }
    std::fs::remove_dir_all(root)?;
    let parent = root.parent().ok_or(io::ErrorKind::InvalidInput)?;
    std::fs::File::open(parent)?.sync_all()?;
    Ok(true)
}

/// Whether `configuration`, the bytes of a store's `CONFIGURATION` file or
/// their head, hold the marker of an unfinished nonvoting recovery.
pub fn is_recovery_marker(configuration: &[u8]) -> bool {
    configuration.starts_with(MAGIC)
}

pub(crate) fn recovery_marker(configuration: &[u8]) -> Result<[u8; MARKER_BYTES], DirectoryError> {
    validate_configuration_length(configuration.len())?;
    // Reserve this namespace so a marker cannot itself be the intended config.
    if is_recovery_marker(configuration) {
        return Err(DirectoryError::ConfigurationMismatch);
    }
    let mut marker = [0; MARKER_BYTES];
    marker[..8].copy_from_slice(MAGIC);
    marker[8..10].copy_from_slice(&2_u16.to_be_bytes());
    marker[10..12].copy_from_slice(&(MARKER_BYTES as u16).to_be_bytes());
    marker[12..16].copy_from_slice(&(configuration.len() as u32).to_be_bytes());
    marker[16..48].copy_from_slice(
        ozzy_journal::integrity::hash("ozzy unfinished replica configuration v1", configuration)
            .as_bytes(),
    );
    Ok(marker)
}
