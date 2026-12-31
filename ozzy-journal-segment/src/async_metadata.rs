//! Asynchronous metadata publication using the segment engine's existing
//! ordering algorithm. This is not a second journal: callers still validate
//! identity, histories and the positions selected by these metadata bytes.

mod files;
mod publication;
mod selected;
pub(crate) use publication::unselected_names;
pub(crate) use selected::Selected;
#[cfg(test)]
mod tests;

use crate::{CurrentReference, Digest, DirectoryError, Manifest, MetadataLimits, WriterError};
use bytes::Bytes;
use ozzy_io::Local;
use std::{io, path::PathBuf};

/// Limits on caller-owned metadata and on each physical transfer. Pending
/// publication bytes remain part of the partition's bounded resident state.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) max_file_bytes: usize,
    pub(crate) chunk_bytes: usize,
}

/// Exclusively locked metadata directory. No OS descriptors live here. Submitted
/// publication jobs retain the lock independently of this object's lifetime.
/// Failed or canceled publication fences this owner until it is reopened.
#[derive(Debug)]
pub(crate) struct Directory {
    files: files::Files,
    faulted: bool,
    /// The configuration and its name were synchronized by this owner and
    /// not replaced since, so later checks only compare its bytes.
    configuration_durable: bool,
}

impl Directory {
    /// Only for an exclusive ownership transition: the caller must make the
    /// original owner read-only until this copy's exact publication settles.
    /// Handles share backend lifetime; this acquires no second file lock.
    pub(crate) fn detached_publication(&self) -> Result<Self, DirectoryError> {
        if self.faulted {
            return Err(WriterError::Faulted.into());
        }
        Ok(Self {
            files: self.files.clone(),
            faulted: false,
            configuration_durable: self.configuration_durable,
        })
    }

    pub(crate) fn access(&self) -> crate::async_files::Access {
        crate::async_files::Access {
            io: self.files.io.clone(),
            protection: Some(self.files.lock.clone()),
            readers: self.files.readers.clone(),
            transfers: ozzy_io::Class::Progress,
            stored: false,
        }
    }

    pub(crate) async fn close(self) -> Result<(), DirectoryError> {
        self.files.close_all().await
    }

    pub(crate) fn root(&self) -> &std::path::Path {
        &self.files.root
    }

    pub(crate) async fn load_evidence(
        &mut self,
        manifest: &Manifest,
    ) -> Result<crate::directory::evidence::Copies, DirectoryError> {
        crate::directory::evidence::Copies::new(&self.files.evidence_records().await?, manifest)
    }

    pub(crate) async fn restore_evidence(
        &mut self,
        manifest: &Manifest,
    ) -> Result<crate::directory::evidence::Copies, DirectoryError> {
        use crate::directory::evidence;
        let copies = self.load_evidence(manifest).await?;
        copies.protected(manifest)?;
        if !copies.mirrored() {
            let (record, copy) = copies.repair();
            self.begin()?;
            let result = self.files.write_evidence(copy, false, &record).await;
            self.finish(result)?;
            return evidence::Copies::new(&[record; 2], manifest);
        }
        Ok(copies)
    }
    /// Acquire a directory for metadata initialization. This may create its lock
    /// file, but never creates identity or journal data. Existing-store startup
    /// must use `open_existing`, which cannot create even a missing lock.
    pub(crate) async fn open(
        root: PathBuf,
        io: Local,
        limits: Limits,
    ) -> Result<Self, DirectoryError> {
        Ok(Self {
            files: files::Files::open(root, io, limits, true).await?,
            faulted: false,
            configuration_durable: false,
        })
    }

    /// Acquire an established store without creating any missing file.
    pub(crate) async fn open_existing(
        root: PathBuf,
        io: Local,
        limits: Limits,
    ) -> Result<Self, DirectoryError> {
        Ok(Self {
            files: files::Files::open(root, io, limits, false).await?,
            faulted: false,
            configuration_durable: false,
        })
    }

    /// The configuration file is about to change outside this object, so
    /// the next check synchronizes it again.
    pub(crate) const fn configuration_replaced(&mut self) {
        self.configuration_durable = false;
    }

    pub(crate) const fn is_faulted(&self) -> bool {
        self.faulted
    }

    fn begin(&mut self) -> Result<(), DirectoryError> {
        if self.faulted {
            return Err(WriterError::Faulted.into());
        }
        self.faulted = true;
        Ok(())
    }

    fn finish<T>(&mut self, result: Result<T, DirectoryError>) -> Result<T, DirectoryError> {
        if result.is_ok() {
            self.faulted = false;
        }
        result
    }

    /// Select an unused immutable generation and publish its exact bytes. The
    /// caller installs this returned manifest only after selecting CURRENT.
    pub(crate) async fn publish_manifest(
        &mut self,
        previous: &Manifest,
        next: Manifest,
        limits: MetadataLimits,
    ) -> Result<(Manifest, Digest), DirectoryError> {
        if limits.max_manifest_bytes > self.files.limits.max_file_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "manifest limit exceeds metadata budget",
            )
            .into());
        }
        self.begin()?;
        let result = publication::publish_manifest(&mut self.files, previous, next, limits).await;
        self.finish(result)
    }

    /// Write `current` beside the selected CURRENT, without selecting it.
    pub(crate) async fn prepare_current(
        &mut self,
        current: CurrentReference,
    ) -> Result<(), DirectoryError> {
        let bytes = Bytes::copy_from_slice(&crate::encode_current(current)?);
        let temporary = publication::current_temporary(current.generation);
        self.prepare(&temporary, &bytes).await
    }

    /// Write a temporary that nothing refers to yet, in place of one that an
    /// interrupted attempt left.
    pub(crate) async fn prepare(
        &mut self,
        temporary: &str,
        bytes: &Bytes,
    ) -> Result<(), DirectoryError> {
        self.files.check(temporary, bytes.len())?;
        self.begin()?;
        let result = publication::prepare(&mut self.files, temporary, bytes).await;
        self.finish(result)
    }

    /// Replace CURRENT by the prepared one of `generation`.
    pub(crate) async fn select_prepared(&mut self, generation: u64) -> Result<(), DirectoryError> {
        self.begin()?;
        let result = publication::replace_current(&mut self.files, generation).await;
        self.finish(result)
    }

    /// Replace CURRENT after its referenced manifest and segments are durable.
    pub(crate) async fn select_current(
        &mut self,
        current: CurrentReference,
    ) -> Result<(), DirectoryError> {
        self.prepare_current(current).await?;
        self.select_prepared(current.generation).await
    }

    /// Install immutable metadata, refusing an existing file.
    pub(crate) async fn install_immutable(
        &mut self,
        name: &str,
        bytes: &[u8],
    ) -> Result<(), DirectoryError> {
        self.files.check(name, bytes.len())?;
        self.begin()?;
        let bytes = Bytes::copy_from_slice(bytes);
        let result = publication::install_immutable(&mut self.files, name, &bytes).await;
        self.finish(result)?;
        // The installation synchronized it with its name.
        self.configuration_durable |= name == crate::directory::CONFIGURATION_FILE;
        Ok(())
    }

    /// Replace mutable metadata through an unselected temporary and directory
    /// barrier. The temporary must be a distinct hidden `.tmp` basename.
    pub(crate) async fn replace(
        &mut self,
        target: &str,
        temporary: &str,
        bytes: &Bytes,
    ) -> Result<(), DirectoryError> {
        self.files.check(target, bytes.len())?;
        self.files.check(temporary, bytes.len())?;
        if temporary == target
            || !temporary.starts_with('.')
            || temporary.strip_suffix(".tmp").is_none()
        {
            return Err(
                io::Error::new(io::ErrorKind::InvalidInput, "invalid metadata temporary").into(),
            );
        }
        if target == crate::directory::CONFIGURATION_FILE {
            self.configuration_durable = false;
        }
        self.begin()?;
        let result = publication::replace_reusable(&mut self.files, target, temporary, bytes).await;
        self.finish(result)
    }

    /// Publish a prevalidated DURABLE record into both copies. The caller owns
    /// sequence/position validation and selects the older copy first.
    pub(crate) async fn overwrite_evidence(
        &mut self,
        first: usize,
        record: &[u8; crate::directory::evidence::RECORD_BYTES],
    ) -> Result<(), DirectoryError> {
        if first > 1 {
            return Err(io::Error::from(io::ErrorKind::InvalidInput).into());
        }
        self.begin()?;
        let result = publication::overwrite_evidence(&mut self.files, first, record).await;
        self.finish(result)
    }
}
