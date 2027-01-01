//! Metadata-only access and persistent nonvoting recovery. No damaged payload
//! is scanned, overwritten or made eligible to vote by opening this directory.

use super::metadata::Published;
use super::probe::{UnlessTaken, names_after};
use super::reserve::Reserve;
use super::{Candidate, Format, Journal, Limits};
use crate::directory::{CONFIGURATION_FILE, recovery::recovery_marker, segment_name};
use crate::room::{or_remove, room};
use crate::{
    CanonicalRecoveryLimits, ChainPosition, CommitMode, CurrentReference, Digest, DirectoryError,
    GroupIdentity, LogPosition, Manifest, NoRoom, RecoveryPublication, RecoveryPublicationError,
    SegmentHeader, SegmentReference, SegmentStart, SegmentWriter, async_files::Access,
    async_metadata,
};
use bytes::Bytes;
use ozzy_io::{Local, Operation};
use ozzy_journal::progress::JournalGeneration;
use std::path::{Path, PathBuf};
mod repair;
mod reuse;
mod shortage;
pub use repair::Repair;
use shortage::remove_configuration;
pub use shortage::{Shortage, room_for_log};

/// Locked authority metadata, not a recovered journal or consensus authority.
/// A selected checkpoint remains strict even when segment bytes are damaged.
#[derive(Debug)]
pub struct RecoveryDirectory {
    directory: async_metadata::Directory,
    access: Access,
    manifest: Manifest,
    current: CurrentReference,
    configuration: Vec<u8>,
    limits: Limits,
}

impl RecoveryDirectory {
    /// Release inspected metadata handles before another owner opens the store.
    pub async fn close(self) -> Result<(), DirectoryError> {
        drop(self.access);
        self.directory.close().await
    }

    /// Filesystem directory bound to this owner.
    pub fn root(&self) -> &Path {
        self.directory.root()
    }
    /// Exact validated metadata manifest held by this object.
    pub const fn manifest(&self) -> &Manifest {
        &self.manifest
    }
    /// Validated reference selecting the current manifest generation.
    pub const fn current(&self) -> CurrentReference {
        self.current
    }

    /// Validate all authority metadata without trusting segment payloads.
    pub async fn open_for_repair(
        root: PathBuf,
        io: Local,
        identity: GroupIdentity,
        configuration: &[u8],
        limits: Limits,
    ) -> Result<Self, DirectoryError> {
        recovery_marker(configuration)?;
        Self::open_exact(root, io, identity, configuration, limits).await
    }

    /// Inspect only an explicitly nonvoting directory without changing it.
    pub async fn open_recovering(
        root: PathBuf,
        io: Local,
        identity: GroupIdentity,
        configuration: &[u8],
        limits: Limits,
    ) -> Result<Self, DirectoryError> {
        Self::open_exact(root, io, identity, &recovery_marker(configuration)?, limits).await
    }

    async fn open_exact(
        root: PathBuf,
        io: Local,
        identity: GroupIdentity,
        configuration: &[u8],
        limits: Limits,
    ) -> Result<Self, DirectoryError> {
        limits.validate(&io, &root)?;
        let mut directory =
            async_metadata::Directory::open_existing(root.clone(), io, limits.metadata_io())
                .await?;
        let selected = directory
            .read_selected(identity, limits.metadata, Some(configuration))
            .await?;
        if selected.manifest.commit_mode != CommitMode::External {
            return Err(DirectoryError::ConfigurationMismatch);
        }
        let access = directory.access();
        super::opening::open_data_directories(&access, &root).await?;
        super::opening::selected_checkpoint(&access, &root, &selected.manifest, limits).await?;
        Ok(Self {
            directory,
            access,
            manifest: selected.manifest,
            current: selected.current,
            configuration: configuration.to_vec(),
            limits,
        })
    }

    /// Remove voting eligibility durably before starting replacement. Selected
    /// metadata and all old segment files remain untouched for inspection.
    pub async fn quarantine_for_recovery(
        mut self,
        configuration: &[u8],
    ) -> Result<Self, DirectoryError> {
        if self.configuration != configuration {
            return Err(DirectoryError::ConfigurationMismatch);
        }
        self.require_selected(configuration).await?;
        let marker = recovery_marker(configuration)?;
        self.directory
            .replace(
                CONFIGURATION_FILE,
                ".CONFIGURATION.quarantine.tmp",
                &marker.to_vec().into(),
            )
            .await?;
        self.configuration = marker.to_vec();
        Ok(self)
    }

    async fn require_selected(&mut self, configuration: &[u8]) -> Result<(), DirectoryError> {
        super::metadata::require_current(
            &mut self.directory,
            self.current,
            &self.manifest,
            Some(configuration),
            self.limits.metadata,
        )
        .await
    }

    /// Create a fresh private generation without reading damaged segment bytes.
    /// Old checkpoint and segment generations remain unselected and untouched.
    /// An earlier attempt's selection, which never held anything, serves again,
    /// so attempts take no space from the device beyond the first one's.
    /// Without room this directory comes back, with no file of the attempt.
    /// Fresh external authority must provide state plus its required history.
    pub async fn recover_nonvoting(
        mut self,
        configuration: &[u8],
        generation: JournalGeneration,
        max_orphan_probes: usize,
    ) -> Result<Result<Journal, NoRoom<Box<Self>>>, DirectoryError> {
        let marker = recovery_marker(configuration)?;
        if self.configuration != marker {
            return Err(DirectoryError::ConfigurationMismatch);
        }
        self.require_selected(&marker).await?;
        if let Some(writer) = self.unused_segment(generation).await? {
            return Ok(Ok(self.reuse(writer).await?));
        }
        let created = self
            .create_fresh_segment(generation, max_orphan_probes)
            .await;
        let (segment, writer) = match room(created)? {
            Ok(created) => created,
            Err(full) => return Ok(Err(full.leaving(Box::new(self)))),
        };
        let mut next = super::metadata::successor(&self.manifest)?;
        next.accepted = LogPosition::GENESIS;
        next.committed = LogPosition::GENESIS;
        next.checkpoint = None;
        next.segments = vec![segment];
        if let Err(full) = self.select(next).await? {
            writer.close().await?;
            self.withdraw(&[segment]).await?;
            return Ok(Err(full.leaving(Box::new(self))));
        }
        Ok(Ok(self.into_journal(writer).await?))
    }

    /// Make the segment files durable and select `next`, which names them.
    /// Without room the selection stays, and [`Self::withdraw`] is due.
    async fn select(&mut self, next: Manifest) -> Result<Result<(), NoRoom>, DirectoryError> {
        // A failure fences this handle, not the one that goes on.
        let mut directory = self.directory.detached_publication()?;
        let published = async {
            let segments = self.root().join("segments");
            self.access.sync_directory(segments).await?;
            Published::new(&mut directory, &self.manifest, next, self.limits.metadata).await
        }
        .await;
        let published = match room(published)? {
            Ok(published) => published,
            Err(full) => return Ok(Err(full)),
        };
        (self.manifest, self.current) = published.select(&mut self.directory).await?;
        Ok(Ok(()))
    }

    /// The nonvoting journal over the selected, empty log.
    async fn into_journal(mut self, writer: SegmentWriter) -> Result<Journal, DirectoryError> {
        let evidence = self.directory.restore_evidence(&self.manifest).await?;
        Ok(Journal {
            directory: self.directory,
            access: self.access,
            manifest: self.manifest,
            current: self.current,
            configuration: Some(self.configuration),
            writer,
            evidence,
            checkpoint: None,
            limits: self.limits,
            run: super::RunState::default(),
        })
    }

    /// Create the genesis segment of a fresh generation with the active
    /// segment's capacity. Its id is above every id in the store, so whatever
    /// gets a higher one belongs to an attempt after this. A device without
    /// room for it keeps no file.
    async fn create_fresh_segment(
        &self,
        generation: JournalGeneration,
        max_orphan_probes: usize,
    ) -> Result<(SegmentReference, SegmentWriter), DirectoryError> {
        let previous = self
            .manifest
            .segments
            .last()
            .ok_or(DirectoryError::MissingActiveSegment)?;
        let capacity = previous.capacity;
        let newest = super::unselected::newest_segment(&self.access, self.root(), &self.limits)
            .await?
            .map_or(previous.segment_id, |id| id.max(previous.segment_id));
        for segment_id in names_after(newest, max_orphan_probes) {
            let segment_id = segment_id.ok_or(DirectoryError::SegmentIdExhausted)?;
            let header = SegmentHeader::new(
                self.manifest.identity.group_id,
                segment_id,
                None,
                Digest::ZERO,
                capacity,
            )?;
            let path = self.root().join(segment_name(segment_id));
            Reserve::of(&self.limits)
                .claim(&self.access, self.root(), capacity)
                .await?;
            let created = SegmentWriter::create(
                self.access.segment_file(path.clone()),
                header,
                SegmentStart {
                    generation,
                    first_group_number: 1,
                    initial_chain: ChainPosition::GENESIS,
                },
                self.limits.io,
            )
            .await;
            let created = or_remove(&self.access, path, created).await;
            let Some(writer) = created.unless_taken()? else {
                continue;
            };
            let reference = SegmentReference {
                segment_id,
                file_generation: 0,
                first_group_number: 1,
                first_chain: ChainPosition::GENESIS,
                capacity,
                sealed: None,
            };
            return Ok((reference, writer));
        }
        Err(DirectoryError::RollProbeLimit {
            limit: max_orphan_probes,
        })
    }
}

impl Journal {
    /// Format an absent replacement with a marker, never a voting configuration.
    pub async fn format_recovering(
        root: PathBuf,
        io: Local,
        mut spec: Format,
        generation: JournalGeneration,
        limits: Limits,
    ) -> Result<Self, DirectoryError> {
        if spec.commit_mode != CommitMode::External {
            return Err(DirectoryError::ConfigurationMismatch);
        }
        spec.configuration = recovery_marker(&spec.configuration)?.to_vec();
        Self::format(root, io, spec, generation, limits).await
    }

    /// Validate the exact externally authorized stable image before replacing
    /// its nonvoting marker. The returned tail remains private until activation.
    /// Without room the marker stays, and the journal is as it was.
    /// Errors after publication starts fence this journal until explicit reopen.
    pub async fn publish_recovered_configuration(
        &mut self,
        configuration: &[u8],
        publication: RecoveryPublication,
        limits: CanonicalRecoveryLimits,
    ) -> Result<Result<Candidate, NoRoom>, RecoveryPublicationError> {
        self.publish_configuration(configuration, publication, limits, false)
            .await
    }

    /// See [`Self::publish_recovered_configuration`]. A `physical_repair` keeps
    /// the copy's own last normal view, which then may differ from the
    /// publication's.
    async fn publish_configuration(
        &mut self,
        configuration: &[u8],
        publication: RecoveryPublication,
        limits: CanonicalRecoveryLimits,
        physical_repair: bool,
    ) -> Result<Result<Candidate, NoRoom>, RecoveryPublicationError> {
        self.healthy()?;
        let marker = recovery_marker(configuration)?;
        if self.configuration.as_deref() != Some(marker.as_slice()) {
            return Err(DirectoryError::ConfigurationMismatch.into());
        }
        if self.current != publication.current
            || self.writer.written_position().generation() != publication.generation
            || self.writer.written_position() != self.writer.durable_position()
            || self.manifest.commit_mode != CommitMode::External
            || self.manifest.promised_view != publication.view
            || (!physical_repair && self.manifest.last_normal_view != publication.view)
            || self.manifest.accepted != publication.accepted
            || self.manifest.committed != publication.committed
            || self.accepted_position()? != publication.accepted
        {
            return Err(RecoveryPublicationError::ImageMismatch);
        }
        self.validate_authority_files().await?;
        let temporary = format!(".CONFIGURATION.recovered.{}.tmp", publication.generation.0);
        self.run.interrupted = true;
        let mut directory = self.directory.detached_publication()?;
        // Before the replay, which can take long: others may use the last
        // space meanwhile.
        let written = directory
            .prepare(&temporary, &Bytes::copy_from_slice(configuration))
            .await;
        if let Err(full) = room(written)? {
            remove_configuration(&self.access, self.root(), temporary).await?;
            self.run.interrupted = false;
            return Ok(Err(full));
        }
        self.run.interrupted = false;
        // It may build indexes, as of segments that a repair replaced.
        let candidate = match self.recover_canonical_candidate(limits).await {
            Ok(candidate) => candidate,
            refused => {
                remove_configuration(&self.access, self.root(), temporary).await?;
                return Ok(room(refused)?);
            }
        };
        self.run.interrupted = true;
        self.directory.configuration_replaced();
        self.access
            .done(Operation::Rename {
                source: self.root().join(&temporary),
                destination: self.root().join(CONFIGURATION_FILE),
            })
            .await?;
        self.access
            .sync_directory(self.root().to_path_buf())
            .await?;
        self.configuration = Some(configuration.to_vec());
        self.run.interrupted = false;
        Ok(Ok(candidate))
    }
}
