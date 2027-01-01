use super::{ExpectedStore, Journal, Limits, metadata::offer_selected, spare::discard_spare};
use crate::cooperative::Budget;
use crate::directory::{
    DATA_DIRECTORIES, DirectoryError, GROUP_CONFIGURATION_MAX_BYTES, OperationEnvelope, evidence,
    is_checkpoint_staging_name, is_index_staging_name, operation_ends_at, segment_reference_name,
    validate_operation, validate_segment_header,
};
use crate::segment_image::{FileImage, scan_groups, scanner};
use crate::{
    CanonicalRecoveryRequirements, ChainPosition, CommitMode, LogPosition, Manifest,
    SegmentReference, SegmentStart, SegmentWriter, TailState, async_files::Access, async_metadata,
    checkpoint::asynchronous::Checkpoint, checkpoint_name, decode_segment_header,
    metadata::position_before,
};
use ozzy_io::{FileKind, Handle, Local, OpenMode, Operation};
use ozzy_journal::progress::JournalGeneration;
use std::{
    io,
    path::{Path, PathBuf},
};

/// Locked, validated authority metadata before mutable recovery starts.
/// Adapters may reject unsupported histories without touching segment bytes.
#[derive(Debug)]
pub struct Opening {
    directory: async_metadata::Directory,
    selected: async_metadata::Selected,
    limits: Limits,
}

impl Opening {
    /// Exact validated metadata manifest held by this object.
    pub const fn manifest(&self) -> &Manifest {
        &self.selected.manifest
    }

    /// Recover under the same directory lock and exact selected metadata.
    pub async fn recover(self, generation: JournalGeneration) -> Result<Journal, DirectoryError> {
        Journal::recover_selected(self.directory, self.selected, generation, self.limits).await
    }
}

impl Limits {
    /// Most entries and name bytes of a directory.
    pub(super) const fn listing(self) -> (usize, usize) {
        (self.directory_entries, self.directory_name_bytes)
    }

    pub(super) fn validate(self, io: &Local, root: &Path) -> Result<(), DirectoryError> {
        self.validate_backend(io.admission().limits(), io.shard(), root)
    }

    /// Pure startup check against a shared backend lane. Does not open files.
    pub fn validate_backend(
        self,
        limits: ozzy_io::Limits,
        shard: usize,
        root: &Path,
    ) -> Result<(), DirectoryError> {
        self.io.validate_backend(limits, shard)?;
        crate::codec::validate_decode_limits(self.decode)?;
        crate::checkpoint::validate_limits(self.checkpoint)?;
        let listing = Operation::ReadDirectory {
            path: root.join("staging"),
            max_entries: self.directory_entries,
            max_name_bytes: self.directory_name_bytes,
        };
        let listing_bytes = listing
            .retained_bytes()?
            .checked_add(size_of::<Operation>() + size_of::<ozzy_io::Handle>())
            .ok_or_else(|| io::Error::from(io::ErrorKind::InvalidInput))?;
        if self.directory_entries == 0
            || self.directory_name_bytes == 0
            || self.io.chunk_bytes > self.metadata_io().max_file_bytes
            || self.metadata.max_segments == 0
            || self.metadata.max_manifest_bytes
                < crate::MANIFEST_HEADER_BYTES + crate::SEGMENT_REFERENCE_BYTES
            || listing_bytes > limits.share(shard, ozzy_io::Class::Progress)?.bytes
        {
            return Err(
                io::Error::new(io::ErrorKind::InvalidInput, "invalid journal I/O limits").into(),
            );
        }
        Ok(())
    }

    /// Bounds for opening one checkpoint under `checkpoint` codec limits.
    pub(super) const fn checkpoint_bounds(
        self,
        checkpoint: crate::CheckpointLimits,
    ) -> crate::checkpoint::asynchronous::Bounds {
        crate::checkpoint::asynchronous::Bounds {
            limits: checkpoint,
            chunk_bytes: self.io.chunk_bytes,
            listing: self.listing(),
        }
    }

    pub(super) fn metadata_io(self) -> async_metadata::Limits {
        async_metadata::Limits {
            max_file_bytes: self
                .metadata
                .max_manifest_bytes
                .max(evidence::FILE_BYTES)
                .max(GROUP_CONFIGURATION_MAX_BYTES),
            chunk_bytes: self.io.chunk_bytes,
        }
    }
}

impl Journal {
    /// Validate the exact selected store and protected history before reopening
    /// for writes. A missing or damaged established store is never formatted.
    pub async fn open(
        root: PathBuf,
        io: Local,
        expected: ExpectedStore<'_>,
        generation: JournalGeneration,
        limits: Limits,
    ) -> Result<Self, DirectoryError> {
        Self::prepare_open(root, io, expected, limits)
            .await?
            .recover(generation)
            .await
    }

    /// Open authority files without recovering or changing segment history.
    /// The returned value retains the lock through caller validation and recovery.
    pub async fn prepare_open(
        root: PathBuf,
        io: Local,
        expected: ExpectedStore<'_>,
        limits: Limits,
    ) -> Result<Opening, DirectoryError> {
        limits.validate(&io, &root)?;
        let mut directory = async_metadata::Directory::open_existing(
            root.clone(),
            io.clone(),
            limits.metadata_io(),
        )
        .await?;
        let selected = directory
            .read_selected(expected.identity, limits.metadata, expected.configuration)
            .await?;
        Ok(Opening {
            directory,
            selected,
            limits,
        })
    }

    pub(super) async fn recover_selected(
        mut directory: async_metadata::Directory,
        selected: async_metadata::Selected,
        generation: JournalGeneration,
        limits: Limits,
    ) -> Result<Self, DirectoryError> {
        let root = directory.root().to_path_buf();
        let access = directory.access();
        open_data_directories(&access, &root).await?;
        validate_headers(&access, &root, &selected.manifest, &[], limits).await?;
        let checkpoint = selected_checkpoint(&access, &root, &selected.manifest, limits).await?;
        cleanup_staging(&access, &root, limits).await?;
        let evidence = directory.restore_evidence(&selected.manifest).await?;
        let protected = [
            selected.protected.following_chain()?,
            selected.manifest.committed.following_chain()?,
        ];
        let seen = validate_sealed(&access, &root, &selected.manifest, protected, limits).await?;
        let active = *super::active_segment(&selected.manifest.segments)?;
        let mut writer = SegmentWriter::recover(
            access.segment_file(root.join(segment_reference_name(active))),
            SegmentStart {
                generation,
                first_group_number: active.first_group_number,
                initial_chain: active.first_chain,
            },
            limits.io,
            limits.decode,
            active_requirements(&selected.manifest, protected, seen, limits),
        )
        .await?;
        writer.restore_allocation().await?;
        let recovered = position_before(writer.durable_position().next_chain())?;
        let mut journal = Self {
            directory,
            access,
            manifest: selected.manifest,
            current: selected.current,
            configuration: selected.configuration,
            writer,
            evidence,
            checkpoint,
            limits,
            run: super::RunState::default(),
        };
        let sources = journal.sealed_sources()?;
        journal.run.indexes.opened(sources);
        // OPTIMIZE: a reopened replicated copy publishes its manifest up to
        // three times in a row: here when the log ends past the manifest,
        // at the installation of its view, and at activation when the
        // commit moved. Each costs four disk synchronizations. Carrying the
        // recovered end, and the commit where it is known, into the
        // installation's manifest would leave one. It must keep a copy from
        // reporting or acknowledging a log end that no manifest records.
        if let Some(next) = journal.recovered_manifest(recovered)? {
            // Boxed: inline, this publication pushes broker startup past
            // the large-future bound.
            Box::pin(record_end(&mut journal, next)).await?;
        }
        Ok(journal)
    }

    /// The successor manifest selecting the recovered durable prefix as
    /// accepted, and as committed in local-durable mode, unless the manifest
    /// already says so.
    fn recovered_manifest(
        &self,
        recovered: LogPosition,
    ) -> Result<Option<Manifest>, DirectoryError> {
        let committed = if self.manifest.commit_mode == CommitMode::LocalDurable {
            recovered
        } else {
            self.manifest.committed
        };
        if self.manifest.accepted == recovered && self.manifest.committed == committed {
            return Ok(None);
        }
        let mut next = self.next_manifest()?;
        next.accepted = recovered;
        next.committed = committed;
        Ok(Some(next))
    }
}

/// Select `next` for `journal`, which just opened. A full device must not keep
/// a broker from starting, so without room the spare goes.
async fn record_end(journal: &mut Journal, next: Manifest) -> Result<(), DirectoryError> {
    let Err(full) = offer_selected(journal, next.clone()).await? else {
        return Ok(());
    };
    if !discard_spare(journal).await? {
        return Err(full.error.into());
    }
    journal.install_selected(next).await
}

/// Checks the active segment's recovery must pass under the selected
/// authority. It must hold each protected position no sealed segment held.
fn active_requirements(
    manifest: &Manifest,
    protected: [ChainPosition; 2],
    seen: [bool; 2],
    limits: Limits,
) -> CanonicalRecoveryRequirements {
    CanonicalRecoveryRequirements {
        operation_limits: limits.operations,
        protected: std::array::from_fn(|i| (!seen[i]).then_some(protected[i])),
        configuration_epoch: manifest.configuration_epoch,
        promised_view: manifest.promised_view,
        discard_damaged_tail: true,
    }
}

/// Each data directory must exist and open as a directory.
pub(super) async fn open_data_directories(
    access: &Access,
    root: &Path,
) -> Result<(), DirectoryError> {
    for name in DATA_DIRECTORIES {
        let handle = access.open_directory(root.join(name)).await?;
        access.done(Operation::Close { handle }).await?;
    }
    Ok(())
}

pub(super) async fn selected_checkpoint(
    access: &Access,
    root: &Path,
    manifest: &Manifest,
    limits: Limits,
) -> Result<Option<Checkpoint>, DirectoryError> {
    let Some(reference) = manifest.checkpoint else {
        return Ok(None);
    };
    let checkpoint = Checkpoint::open(
        access.clone(),
        root.join("checkpoints")
            .join(checkpoint_name(reference.checkpoint_id)),
        (manifest.identity.group_id, manifest.identity.store_id),
        limits.checkpoint_bounds(limits.checkpoint),
    )
    .await?;
    if checkpoint.manifest.checkpoint_id != reference.checkpoint_id
        || checkpoint.manifest.position != reference.position
        || checkpoint.digest != reference.manifest_digest
        || checkpoint.manifest.configuration_epoch != manifest.configuration_epoch
    {
        return Err(DirectoryError::CheckpointMismatch);
    }
    Ok(Some(checkpoint))
}

/// Check the header of each segment `manifest` selects. A reference that
/// `selected` holds after the same predecessor was checked when it entered
/// the selection, and the journal never rewrites a selected header or
/// shortens its file, so it is not read again. A publication then reads
/// only the segments it adds or changes.
pub(super) async fn validate_headers(
    access: &Access,
    root: &Path,
    manifest: &Manifest,
    selected: &[SegmentReference],
    limits: Limits,
) -> Result<(), DirectoryError> {
    let mut previous = None;
    for reference in &manifest.segments {
        if reference.capacity > limits.io.max_segment_bytes {
            return Err(DirectoryError::SegmentMismatch(reference.segment_id));
        }
        if checked(selected, previous, reference) {
            previous = Some(reference);
            continue;
        }
        let handle = access
            .open(
                root.join(segment_reference_name(reference)),
                OpenMode::Read,
                false,
                false,
            )
            .await?;
        let length = access.length(&handle).await?;
        let bytes = access
            .read_range(
                &handle,
                0,
                crate::SEGMENT_HEADER_BYTES,
                limits.io.chunk_bytes,
            )
            .await?;
        access.done(Operation::Close { handle }).await?;
        let header = decode_segment_header(&bytes)?;
        validate_segment_header(manifest, previous, reference, &header, length)?;
        previous = Some(reference);
    }
    Ok(())
}

/// Whether `selected` holds `reference` after a segment with the ID of
/// `previous`, or holds it at all when it has no predecessor to check.
fn checked(
    selected: &[SegmentReference],
    previous: Option<&SegmentReference>,
    reference: &SegmentReference,
) -> bool {
    let first = reference.first_chain.next_op_number();
    let Ok(at) = selected.binary_search_by_key(&first, |old| old.first_chain.next_op_number())
    else {
        return false;
    };
    selected.get(at) == Some(reference)
        && previous.is_none_or(|previous| {
            at.checked_sub(1)
                .and_then(|before| selected.get(before))
                .is_some_and(|before| before.segment_id == previous.segment_id)
        })
}

/// Check every sealed segment in full. Returns which of the `protected`
/// positions they hold; the active segment must hold the others.
async fn validate_sealed(
    access: &Access,
    root: &Path,
    manifest: &Manifest,
    protected: [ChainPosition; 2],
    limits: Limits,
) -> Result<[bool; 2], DirectoryError> {
    let mut seen = [false; 2];
    for pair in manifest.segments.windows(2) {
        let reference = pair[0];
        let sealed = reference
            .sealed
            .ok_or(DirectoryError::SegmentMismatch(reference.segment_id))?;
        let handle = access
            .open(
                root.join(segment_reference_name(reference)),
                OpenMode::Scan,
                false,
                false,
            )
            .await?;
        let checked = Sealed {
            reference,
            valid_bytes: sealed.valid_bytes,
            digest: sealed.digest,
            next: pair[1].first_chain,
            protected,
        };
        let result = checked.validate(access, &handle, manifest, limits).await;
        let closed = access.done(Operation::Close { handle }).await;
        let found = result?;
        closed?;
        for (seen, found) in seen.iter_mut().zip(found) {
            *seen |= found;
        }
    }
    Ok(seen)
}

/// One sealed segment to check: what the manifest records about it, and the
/// protected positions to look for.
struct Sealed {
    reference: SegmentReference,
    valid_bytes: u64,
    digest: crate::Digest,
    /// Chain position the next segment starts at.
    next: ChainPosition,
    protected: [ChainPosition; 2],
}

impl Sealed {
    /// Check the segment at `handle` a window at a time, so a long one never
    /// sits in memory whole. Returns whether it holds each protected position.
    async fn validate(
        &self,
        access: &Access,
        handle: &Handle,
        manifest: &Manifest,
        limits: Limits,
    ) -> Result<[bool; 2], DirectoryError> {
        let Self {
            reference,
            valid_bytes,
            protected,
            ..
        } = *self;
        access
            .check_prefix(handle, valid_bytes, reference.capacity)
            .await?;
        let mut image = FileImage::new(access, handle, valid_bytes, limits.io.chunk_bytes);
        let start = (reference.first_group_number, reference.first_chain);
        let mut scanner =
            scanner::<DirectoryError>(&mut image, start, limits.decode, false).await?;
        let mut found = protected.map(|target| target == reference.first_chain);
        let mut budget = Budget::default();
        let tail = scan_groups(&mut image, &mut scanner, async |group| {
            for operation in &group.operations {
                validate_operation(
                    OperationEnvelope::of(operation),
                    limits.operations,
                    manifest.configuration_epoch,
                    manifest.promised_view,
                )?;
                for (found, target) in found.iter_mut().zip(protected) {
                    *found |= operation_ends_at(operation, target);
                }
                budget.charge(operation.body.len()).await;
            }
            Ok::<_, DirectoryError>(())
        })
        .await?;
        let scan = scanner.finish(Vec::new(), tail);
        if scan.valid_bytes != valid_bytes
            || scan.digest != self.digest
            || scan.next_chain != self.next
            || matches!(scan.tail, TailState::Truncated { .. })
        {
            return Err(DirectoryError::SegmentMismatch(reference.segment_id));
        }
        Ok(found)
    }
}

/// Remove the checkpoints and indexes that interrupted builds left in
/// `staging/`. Other names stay.
pub(super) async fn cleanup_staging(
    access: &Access,
    root: &Path,
    limits: Limits,
) -> Result<(), DirectoryError> {
    let staging = root.join("staging");
    let entries = access
        .list(
            staging.clone(),
            limits.directory_entries,
            limits.directory_name_bytes,
        )
        .await?;
    let mut changed = false;
    for entry in entries {
        if !is_checkpoint_staging_name(&entry.name) && !is_index_staging_name(&entry.name) {
            continue;
        }
        let path = staging.join(entry.name);
        if entry.kind == FileKind::Directory {
            remove_staged_directory(access, path, limits.listing()).await?;
        } else {
            access.done(Operation::RemoveFile { path }).await?;
        }
        changed = true;
    }
    if changed {
        access.sync_directory(staging).await?;
    }
    Ok(())
}

/// Remove a directory of `staging/` and the files in it.
pub(super) async fn remove_staged_directory(
    access: &Access,
    path: PathBuf,
    (entries, name_bytes): (usize, usize),
) -> Result<(), DirectoryError> {
    let children = access.list(path.clone(), entries, name_bytes).await?;
    for child in children {
        if child.kind != FileKind::File {
            return Err(DirectoryError::NotRegularFile("staging artifact"));
        }
        access
            .done(Operation::RemoveFile {
                path: path.join(child.name),
            })
            .await?;
    }
    access.done(Operation::RemoveDirectory { path }).await?;
    Ok(())
}
