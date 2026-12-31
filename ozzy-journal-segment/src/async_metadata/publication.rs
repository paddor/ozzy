//! Crash-safe metadata publication ordering over one directory I/O driver.

use bytes::Bytes;
use std::io;

use super::files::Files;
use crate::DirectoryError;
use crate::directory::{CURRENT_FILE, evidence, manifest_name};

/// Write `next` under its generation, or the first one after it whose name an
/// interrupted publication did not leave. Only `CURRENT` makes a manifest
/// count, so what such a file holds does not matter.
pub(super) async fn publish_manifest(
    files: &mut Files,
    previous: &crate::Manifest,
    mut next: crate::Manifest,
    limits: crate::MetadataLimits,
) -> Result<(crate::Manifest, crate::Digest), DirectoryError> {
    if next.identity != previous.identity
        || next.generation
            != previous
                .generation
                .checked_add(1)
                .ok_or(DirectoryError::ManifestGeneration)?
        || next.parent_generation != previous.generation
    {
        return Err(DirectoryError::ManifestGeneration);
    }
    loop {
        let bytes = Bytes::from(crate::encode_manifest_with_limits(&next, limits)?);
        match install_immutable(files, &manifest_name(next.generation), &bytes).await {
            Ok(()) => return Ok((next, crate::manifest_digest(&bytes, limits)?)),
            Err(error) if exists(&error) => {}
            Err(error) => return Err(error),
        }
        next.generation = next
            .generation
            .checked_add(1)
            .ok_or(DirectoryError::ManifestGeneration)?;
    }
}

fn exists(error: &DirectoryError) -> bool {
    matches!(error, DirectoryError::Io(error) if error.kind() == io::ErrorKind::AlreadyExists)
}

/// Write an unselected temporary. One that an interrupted attempt left goes
/// first: nothing refers to it, and it may hold anything.
pub(super) async fn prepare(
    files: &mut Files,
    name: &str,
    bytes: &Bytes,
) -> Result<(), DirectoryError> {
    match files.create(name, bytes).await {
        Err(error) if exists(&error) => {
            files.remove(name).await?;
            files.create(name, bytes).await
        }
        created => created,
    }
}

/// Create a file that is never changed, with its name.
pub(super) async fn install_immutable(
    files: &mut Files,
    name: &str,
    bytes: &Bytes,
) -> Result<(), DirectoryError> {
    files.create(name, bytes).await?;
    files.sync_directory().await
}

/// Every file that a publication of `generation` can leave without selecting
/// it.
pub(crate) fn unselected_names(generation: u64) -> [String; 2] {
    [current_temporary(generation), manifest_name(generation)]
}

pub(super) fn current_temporary(generation: u64) -> String {
    format!(".CURRENT.{generation}.tmp")
}

/// Put a prepared `CURRENT` in the selected one's place.
pub(super) async fn replace_current(
    files: &mut Files,
    generation: u64,
) -> Result<(), DirectoryError> {
    files
        .rename(&current_temporary(generation), CURRENT_FILE)
        .await?;
    files.sync_directory().await?;
    Ok(())
}

/// Publish one `DURABLE` record into both copies, `first` before the other.
/// `first` never holds the newest intact record, so a failure at any point
/// leaves an intact copy with at least the previous completed publication.
pub(super) async fn overwrite_evidence(
    files: &mut Files,
    first: usize,
    record: &[u8; evidence::RECORD_BYTES],
) -> Result<(), DirectoryError> {
    // Each copy lies inside one sector, and a sector is written whole or not
    // at all. So one barrier cannot tear both copies of the last completed
    // publication, and afterwards both copies hold the new record.
    files.write_evidence(first, true, record).await
}

pub(super) async fn replace_reusable(
    files: &mut Files,
    target: &str,
    temporary: &str,
    bytes: &Bytes,
) -> Result<(), DirectoryError> {
    prepare(files, temporary, bytes).await?;
    files.rename(temporary, target).await?;
    files.sync_directory().await?;
    Ok(())
}
