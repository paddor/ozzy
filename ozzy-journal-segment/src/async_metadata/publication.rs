//! Crash-safe metadata publication ordering over one directory I/O driver.

use bytes::Bytes;
use std::io;

use super::files::Files;
use crate::DirectoryError;
use crate::directory::{CURRENT_FILE, evidence, manifest_name};

async fn exact(files: &mut Files, name: &str, bytes: &[u8]) -> Result<(), DirectoryError> {
    if files.read_exact(name, bytes.len()).await? == bytes {
        Ok(())
    } else {
        Err(DirectoryError::ImmutableConflict)
    }
}

/// Select a free immutable generation after an interrupted publication.
pub(super) async fn prepare_manifest(
    files: &mut Files,
    previous: &crate::Manifest,
    mut next: crate::Manifest,
    limits: crate::MetadataLimits,
) -> Result<(crate::Manifest, Vec<u8>, crate::Digest), DirectoryError> {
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
    let bytes = loop {
        let bytes = crate::encode_manifest_with_limits(&next, limits)?;
        let name = manifest_name(next.generation);
        let occupied = if files.exists(&name).await? {
            name
        } else {
            let temporary = format!(".{name}.tmp");
            if !files.exists(&temporary).await? {
                break bytes;
            }
            temporary
        };
        match exact(files, &occupied, &bytes).await {
            Ok(()) => break bytes,
            Err(DirectoryError::ImmutableConflict | DirectoryError::WrongFileSize { .. }) => {}
            Err(error) => return Err(error),
        }
        next.generation = next
            .generation
            .checked_add(1)
            .ok_or(DirectoryError::ManifestGeneration)?;
    };
    let digest = crate::manifest_digest(&bytes, limits)?;
    Ok((next, bytes, digest))
}

/// Write and synchronize an unselected temporary. An interrupted attempt can
/// leave its name with no, some, or other bytes. Nothing refers to that name,
/// so it is removed and created again. The old file is never written: an
/// interrupted link may share it with an installed target.
async fn prepare(files: &mut Files, name: &str, bytes: &Bytes) -> Result<(), DirectoryError> {
    match files.write_new(name, bytes).await {
        Ok(()) => {}
        Err(DirectoryError::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists => {
            match exact(files, name, bytes).await {
                Ok(()) => {}
                Err(DirectoryError::ImmutableConflict | DirectoryError::WrongFileSize { .. }) => {
                    files.remove(name).await?;
                    files.write_new(name, bytes).await?;
                }
                Err(error) => return Err(error),
            }
        }
        Err(error) => return Err(error),
    }
    files.sync_file(name).await
}

pub(super) async fn install_immutable(
    files: &mut Files,
    name: &str,
    bytes: &[u8],
) -> Result<(), DirectoryError> {
    if files.exists(name).await? {
        exact(files, name, bytes).await?;
        files.sync_directory().await?;
        return Ok(());
    }
    let temporary = format!(".{name}.tmp");
    prepare(files, &temporary, &Bytes::copy_from_slice(bytes)).await?;
    match files.link(&temporary, name).await {
        Ok(()) => {}
        Err(DirectoryError::Io(error)) if error.kind() == io::ErrorKind::AlreadyExists => {
            exact(files, name, bytes).await?;
        }
        Err(error) => return Err(error),
    }
    match files.remove(&temporary).await {
        Ok(()) => {}
        Err(DirectoryError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    files.sync_directory().await?;
    Ok(())
}

/// Every file that a publication of `generation` can leave without selecting
/// it.
pub(crate) fn unselected_names(generation: u64) -> [String; 3] {
    let manifest = manifest_name(generation);
    let temporary = format!(".{manifest}.tmp");
    [current_temporary(generation), temporary, manifest]
}

fn current_temporary(generation: u64) -> String {
    format!(".CURRENT.{generation}.tmp")
}

/// Write the `CURRENT` of `generation` beside the selected one.
pub(super) async fn prepare_current(
    files: &mut Files,
    generation: u64,
    bytes: &[u8; crate::CURRENT_BYTES],
) -> Result<(), DirectoryError> {
    let bytes = Bytes::copy_from_slice(bytes);
    prepare(files, &current_temporary(generation), &bytes).await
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
    bytes: &[u8],
) -> Result<(), DirectoryError> {
    // Each copy lies inside one sector, and a sector is written whole or not
    // at all. So one barrier cannot tear both copies of the last completed
    // publication, and afterwards both copies hold the new record.
    files
        .write_synced(
            evidence::NAME,
            &[
                first * evidence::COPY_STRIDE,
                (1 - first) * evidence::COPY_STRIDE,
            ],
            bytes,
        )
        .await?;
    Ok(())
}

pub(super) async fn replace_reusable(
    files: &mut Files,
    target: &str,
    temporary: &str,
    bytes: &Bytes,
) -> Result<(), DirectoryError> {
    // Only this unselected temporary is reusable. The target is replaced whole.
    if files.exists(temporary).await? {
        files.remove(temporary).await?;
    }
    prepare(files, temporary, bytes).await?;
    files.rename(temporary, target).await?;
    files.sync_directory().await?;
    Ok(())
}
