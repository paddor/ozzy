//! Bounded index construction over owned file jobs.

mod runs;
mod stage;
mod workspace;

use super::{
    INDEX_DIGEST_START, INDEX_HASH_CONTEXT, INDEX_HEADER_BYTES, IndexBuildError, IndexBuildLimits,
    IndexCounts, IndexFileError, IndexLimits, IndexSource, OperationLimits, OrderedRun,
    PendingRuns, RowBase, RunKind, SectionRuns, SegmentIndex, StagedBytes, calculate_index_layout,
    derive_index_entries, encode_index_header, segment_index_name, validate_build_limits,
};
use crate::async_files::Access;
use ozzy_io::{OpenMode, Operation};
use runs::{Output, merge_into, reduce};
pub use stage::{IndexStages, StageWork, StagedWork};
pub(crate) use stage::{Sealing, Staged};
use std::{io, path::PathBuf};
use workspace::Workspace;

#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    pub(crate) chunk_bytes: usize,
    pub(crate) directory_entries: usize,
    pub(crate) directory_name_bytes: usize,
}

#[derive(Debug, Clone)]
pub(crate) struct Builder {
    pub(crate) access: Access,
    pub(crate) root: PathBuf,
    pub(crate) io: Limits,
    pub(crate) operations: OperationLimits,
}

/// Each section's last sorted runs in file order, with their entry counts,
/// and the reserved path of the complete file they merge into.
struct Merged {
    path: PathBuf,
    counts: IndexCounts,
    base: RowBase,
    runs: [Vec<PathBuf>; 5],
}

/// A written complete file and the bytes it holds.
struct Complete {
    path: PathBuf,
    image: Vec<u8>,
}

/// Section kinds in file order.
const SECTIONS: [RunKind; 5] = [
    RunKind::Batch,
    RunKind::Operation,
    RunKind::Location,
    RunKind::Schedule,
    RunKind::Filter,
];

pub(crate) async fn open(
    access: &Access,
    path: PathBuf,
    source: IndexSource,
    limits: IndexLimits,
    chunk: usize,
) -> Result<SegmentIndex, IndexBuildError> {
    let file = access.open(path, OpenMode::Read, false, false).await?;
    let length =
        usize::try_from(access.length(&file).await?).map_err(|_| IndexFileError::LengthOverflow)?;
    if length > limits.max_file_bytes {
        return Err(IndexFileError::LimitExceeded {
            kind: "index file bytes",
            actual: length,
            limit: limits.max_file_bytes,
        }
        .into());
    }
    let bytes = access.read_range(&file, 0, length, chunk).await?;
    access.done(Operation::Close { handle: file }).await?;
    SegmentIndex::from_bytes_async(bytes, source, limits).await
}

impl Builder {
    /// Caller exclusively borrows its journal until publication settles. No
    /// workspace destructor touches files; cancellation leaves bounded staging
    /// artifacts for recovery and the caller fences its journal.
    pub(crate) async fn build(
        &self,
        groups: Box<crate::directory::asynchronous::groups::Groups>,
        source: IndexSource,
        limits: IndexBuildLimits,
        repair: bool,
    ) -> Result<SegmentIndex, crate::DirectoryError> {
        self.check(limits)?;
        if let Some(index) = self
            .reuse(self.index_path(source), source, limits.file, repair)
            .await?
        {
            return Ok(index);
        }
        let mut workspace = Workspace::create(
            self.access.clone(),
            self.root.join("staging"),
            source.segment_id,
            self.io,
        )
        .await?;
        let built = match self.stage(groups, source, limits, &mut workspace).await {
            Ok(pending) => self.complete(pending, source, limits, &mut workspace).await,
            Err(error) => Err(error),
        };
        self.finish(workspace, built).await
    }

    /// Publish the index of `source` from rows staged while its segment was
    /// written, without reading the segment. Waiting rows join the last runs.
    pub(crate) async fn finish_staged(
        &self,
        staged: Staged,
        source: IndexSource,
        limits: IndexBuildLimits,
    ) -> Result<SegmentIndex, crate::DirectoryError> {
        let Staged { mut runs, waiting } = staged;
        runs.workspace(self).await?;
        let (mut pending, workspace) = (*runs).into_parts();
        let mut workspace = workspace.ok_or(IndexBuildError::InvalidRun)?;
        let built = async {
            for derived in waiting {
                if pending.requires_flush(&derived)? {
                    pending.flush_async(&mut workspace).await?;
                }
                pending.buffer(derived)?;
            }
            pending.flush_async(&mut workspace).await?;
            self.complete(pending, source, limits, &mut workspace).await
        }
        .await;
        self.finish(workspace, built).await
    }

    /// Merge each section's runs into the complete file and publish it.
    async fn complete(
        &self,
        pending: PendingRuns,
        source: IndexSource,
        limits: IndexBuildLimits,
        workspace: &mut Workspace,
    ) -> Result<SegmentIndex, crate::DirectoryError> {
        let merged = reduce_sections(pending, limits.max_merge_fan_in, workspace).await?;
        let complete = self
            .write_complete(workspace, source, limits, merged)
            .await?;
        Ok(self.publish(complete, source, limits.file).await?)
    }

    /// Remove the build's staging files, also after it failed: a failed
    /// build would otherwise leave them until the next open.
    async fn finish(
        &self,
        workspace: Workspace,
        built: Result<SegmentIndex, crate::DirectoryError>,
    ) -> Result<SegmentIndex, crate::DirectoryError> {
        let cleaned = workspace.cleanup().await;
        let index = built?;
        cleaned?;
        self.access
            .sync_directory(self.root.join("staging"))
            .await
            .map_err(IndexBuildError::from)?;
        Ok(index)
    }

    /// Refuse build limits no build can run under.
    pub(crate) fn check(&self, limits: IndexBuildLimits) -> Result<(), IndexBuildError> {
        validate_build_limits(limits)?;
        if self.io.chunk_bytes < INDEX_HEADER_BYTES || self.io.directory_entries == 0 {
            return Err(IndexBuildError::InvalidBuildLimits);
        }
        Ok(())
    }

    /// A valid published index of `source`, without reading the segment. The
    /// caller validates the segment before trusting it.
    pub(crate) async fn reuse_existing(
        &self,
        source: IndexSource,
        limits: IndexBuildLimits,
    ) -> Result<Option<SegmentIndex>, crate::DirectoryError> {
        validate_build_limits(limits)?;
        Ok(self
            .reuse(self.index_path(source), source, limits.file, false)
            .await?)
    }

    /// Whether an intact index of `source` is there, whose segment the caller
    /// validated. A build finds out again what is wrong with a file.
    pub(crate) async fn holds(&self, source: IndexSource, limits: IndexBuildLimits) -> bool {
        matches!(self.reuse_existing(source, limits).await, Ok(Some(_)))
    }

    fn index_path(&self, source: IndexSource) -> PathBuf {
        self.root.join("indexes").join(segment_index_name(source))
    }

    /// Derive every operation's entries into sorted staging runs, flushing
    /// whenever the bounded entry buffer would overflow.
    async fn stage(
        &self,
        mut groups: Box<crate::directory::asynchronous::groups::Groups>,
        source: IndexSource,
        limits: IndexBuildLimits,
        workspace: &mut Workspace,
    ) -> Result<PendingRuns, crate::DirectoryError> {
        let mut pending = PendingRuns::new(
            source.first_op_number,
            StagedBytes::new(limits.max_entry_buffer_bytes),
            limits.max_run_files,
            limits.max_merge_fan_in,
            limits.file,
        );
        let header = groups.header().clone();
        let mut budget = crate::cooperative::Budget::default();
        while let Some(group) = groups.next().await? {
            for operation in &group.operations {
                let derived = derive_index_entries(&header, operation, self.operations)
                    .map_err(IndexBuildError::from)?;
                if pending.requires_flush(&derived)? {
                    pending.flush_async(workspace).await?;
                }
                pending.buffer(derived)?;
                budget.charge(operation.body.len()).await;
            }
        }
        groups.finish().await?;
        pending.flush_async(workspace).await?;
        Ok(pending)
    }

    /// Validate the complete file's image, then link the file under its final
    /// name. The image is what was written, so the file needs no reading back.
    async fn publish(
        &self,
        Complete { path, image }: Complete,
        source: IndexSource,
        limits: IndexLimits,
    ) -> Result<SegmentIndex, IndexBuildError> {
        let index = SegmentIndex::from_bytes_async(image, source, limits).await?;
        match self
            .access
            .done(Operation::HardLink {
                source: path,
                destination: self.index_path(source),
            })
            .await
        {
            // Another build of this source linked first; derived bytes of one
            // source are identical, and open checks them.
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                open(
                    &self.access,
                    self.index_path(source),
                    source,
                    limits,
                    self.io.chunk_bytes,
                )
                .await?;
            }
            result => {
                result?;
            }
        }
        self.access
            .sync_directory(self.root.join("indexes"))
            .await?;
        Ok(index)
    }

    async fn reuse(
        &self,
        path: PathBuf,
        source: IndexSource,
        limits: IndexLimits,
        repair: bool,
    ) -> Result<Option<SegmentIndex>, IndexBuildError> {
        match open(
            &self.access,
            path.clone(),
            source,
            limits,
            self.io.chunk_bytes,
        )
        .await
        {
            Ok(index) => {
                // A previous canceled build may have linked a valid index but
                // not yet completed its directory barrier.
                self.access
                    .sync_directory(self.root.join("indexes"))
                    .await?;
                Ok(Some(index))
            }
            Err(IndexBuildError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(IndexBuildError::File(_) | IndexBuildError::SourceMismatch) if repair => {
                // Open above already required a regular, non-symlink file.
                self.access.done(Operation::RemoveFile { path }).await?;
                self.access
                    .sync_directory(self.root.join("indexes"))
                    .await?;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    async fn write_complete(
        &self,
        workspace: &Workspace,
        source: IndexSource,
        limits: IndexBuildLimits,
        merged: Merged,
    ) -> Result<Complete, IndexBuildError> {
        let Merged {
            path,
            counts,
            base,
            runs,
        } = merged;
        let layout = calculate_index_layout(counts, limits.file)?;
        let file = self
            .access
            .open(path.clone(), OpenMode::CreateNew, false, false)
            .await?;
        let chunk = self.io.chunk_bytes;
        let mut writer = Output::image(&self.access, &file, chunk, layout.file_bytes);
        let header = encode_index_header(
            source,
            limits.max_entry_buffer_bytes as u64,
            base,
            counts,
            layout,
        )?;
        writer.push(&header).await?;
        let lengths = layout
            .section_lengths()
            .ok_or(IndexFileError::InvalidSectionLayout)?;
        for ((runs, kind), bytes) in runs.into_iter().zip(SECTIONS).zip(lengths) {
            let start = writer.pushed();
            match runs.as_slice() {
                [] => {}
                [run] => self.copy_run(run.clone(), &mut writer).await?,
                runs => merge_into(runs, kind, workspace, &mut writer).await?,
            }
            if writer.pushed() - start != bytes as u64 {
                return Err(IndexBuildError::InvalidRun);
            }
        }
        writer.flush().await?;
        writer.write_behind().await?;
        if writer.position() != layout.file_bytes as u64 {
            return Err(IndexBuildError::InvalidRun);
        }
        let (mut image, digest) = writer.into_image()?;
        let field = INDEX_DIGEST_START..INDEX_DIGEST_START + digest.as_bytes().len();
        image[field].copy_from_slice(digest.as_bytes());
        self.access
            .write_all(&file, INDEX_DIGEST_START as u64, digest.as_bytes())
            .await?;
        // No sync: the index is derived, and the digest refuses a file a
        // crash tore, which the next build then replaces.
        self.access.done(Operation::Close { handle: file }).await?;
        Ok(Complete { path, image })
    }

    /// Push a whole sorted run to `output`.
    async fn copy_run(
        &self,
        path: PathBuf,
        output: &mut Output<'_>,
    ) -> Result<(), IndexBuildError> {
        let file = self.access.open(path, OpenMode::Read, false, false).await?;
        let bytes = usize::try_from(self.access.length(&file).await?)
            .map_err(|_| IndexFileError::LengthOverflow)?;
        let mut offset = 0;
        while offset < bytes {
            let count = (bytes - offset).min(self.io.chunk_bytes);
            let data = self
                .access
                .read_range(&file, offset as u64, count, self.io.chunk_bytes)
                .await?;
            output.push(&data).await?;
            offset += count;
        }
        self.access.done(Operation::Close { handle: file }).await?;
        Ok(())
    }
}

/// Merge each section's runs until at most `fan_in` remain, for the complete
/// file to merge. Its name is reserved after these merges, beside the runs it
/// reads, so the workspace bound counts all of them.
async fn reduce_sections(
    pending: PendingRuns,
    fan_in: usize,
    workspace: &mut Workspace,
) -> Result<Merged, IndexBuildError> {
    let batches = pending.batch_run.finish(&workspace.access).await?;
    let operations = pending.operation_runs.paths;
    let operations = reduce(operations, RunKind::Operation, fan_in, fan_in, workspace).await?;
    let locations = pending.location_run.finish(&workspace.access).await?;
    let schedules = pending.schedule_runs.paths;
    let schedules = reduce(schedules, RunKind::Schedule, fan_in, fan_in, workspace).await?;
    let filters = pending.filter_run.finish(&workspace.access).await?;
    let path = workspace.reserve("complete.idx".into())?;
    Ok(Merged {
        path,
        counts: pending.counts,
        base: pending.base,
        runs: [
            batches.into_iter().collect(),
            operations,
            locations.into_iter().collect(),
            schedules,
            filters.into_iter().collect(),
        ],
    })
}
