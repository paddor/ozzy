//! Owned successor preparation and detached roll publication. The live owner
//! stays read-only until its exact completion is installed.

use super::probe::{UnlessTaken, names_after};
use super::roll::{RollBoundary, roll_manifest_after, validate_buffered_roll_state};
use super::spare::keep_as_spare;
use super::{Journal, Limits, metadata::Published, position_before};
use crate::directory::{publication::unselected_names, segment_name};
use crate::retention::{PinRegistry, PreparedSegmentLease};
use crate::room::room;
use crate::{
    CurrentReference, DirectoryError, GroupIdentity, JournalGroupEncoding, LogPosition, Manifest,
    NoRoom, SegmentHeader, SegmentOptions, SegmentStart, SegmentWriter, WriterError,
    async_files::Access, async_metadata, encode_manifest_with_limits,
};
use ozzy_io::{Handle, Operation};
use ozzy_journal::progress::JournalGeneration;
use std::{io, ops::Range, path::PathBuf, rc::Rc, sync::Arc};

/// Captured allocation request. It contains no final predecessor digest, so
/// appends can continue while this request executes on the storage backend.
#[derive(Debug)]
pub struct Preparation {
    access: Access,
    root: PathBuf,
    identity: GroupIdentity,
    predecessor: u64,
    generation: JournalGeneration,
    capacity: u64,
    max_probes: usize,
    chunk_bytes: usize,
    pins: Rc<PinRegistry>,
}

/// Unselected new file, protected from cleanup. Interrupted zeroing fences it.
/// Dropping it leaves an orphan; this object can never select itself.
#[derive(Debug)]
pub struct Segment {
    scope: Preparation,
    id: u64,
    file: Handle,
    /// Kept for its deletion protection.
    lease: PreparedSegmentLease,
    faulted: bool,
}

#[derive(Debug)]
/// Captured successor identity and bounded physical preparation inputs.
pub struct Pending {
    journal: Journal,
    key: Arc<()>,
}

#[derive(Debug)]
#[must_use = "publish and install the exact roll completion"]
/// Prepared successor and selected metadata awaiting asynchronous publication.
pub struct Prepared {
    key: Arc<()>,
    directory: async_metadata::Directory,
    successor: Successor,
    predecessor: Handle,
    boundary: RollBoundary,
    committed: LogPosition,
    manifest: Manifest,
    current: CurrentReference,
    configuration: Option<Vec<u8>>,
    limits: Limits,
}

#[derive(Debug)]
enum Successor {
    Allocate(Preparation),
    Ready(Segment),
}

#[derive(Debug)]
#[must_use = "install on the originating pending owner"]
/// Physical roll publication result awaiting matching owner installation.
pub struct Completed {
    key: Arc<()>,
    result: Result<Result<Rolled, NoRoom>, DirectoryError>,
}

#[derive(Debug)]
struct Rolled {
    directory: async_metadata::Directory,
    writer: SegmentWriter,
    manifest: Manifest,
    current: CurrentReference,
}

impl Journal {
    /// Capture successor preparation inputs without performing file work.
    pub fn prepare_next_segment(
        &self,
        capacity: u64,
        max_probes: usize,
    ) -> Result<Preparation, DirectoryError> {
        self.healthy()?;
        crate::codec::validate_segment_capacity(capacity)?;
        if capacity > self.limits.io.max_segment_bytes || max_probes == 0 {
            return Err(DirectoryError::PreparedSegmentMismatch);
        }
        self.writer
            .header()
            .segment_id()
            .checked_add(1)
            .ok_or(DirectoryError::SegmentIdExhausted)?;
        Ok(Preparation {
            access: self.access.clone(),
            root: self.root().to_path_buf(),
            identity: self.manifest.identity,
            predecessor: self.writer.header().segment_id(),
            generation: self.writer.written_position().generation(),
            capacity,
            max_probes,
            chunk_bytes: self.limits.io.chunk_bytes,
            pins: self.run.pins.clone(),
        })
    }

    /// Freeze physical/metadata mutation while reads and body preparation retain
    /// the old image. Unlike `roll_active`, this may synchronize a buffered tail.
    /// The new manifest also commits `applied`, an exact durable prefix the
    /// owner applied, when it is newer than the published commit.
    pub fn begin_owned_roll(
        self,
        capacity: u64,
        max_probes: usize,
        applied: LogPosition,
    ) -> Result<(Pending, Prepared), DirectoryError> {
        self.begin_owned_roll_with(capacity, max_probes, applied, None)
    }

    /// Reuse a healthy prepared file from this exact owner/segment/generation.
    /// A stale file is abandoned and allocation probes a fresh unoccupied name.
    pub fn begin_owned_roll_with(
        self,
        capacity: u64,
        max_probes: usize,
        applied: LogPosition,
        prepared: Option<Segment>,
    ) -> Result<(Pending, Prepared), DirectoryError> {
        self.healthy()?;
        let boundary = validate_buffered_roll_state(&self.manifest, self.writer.state())?;
        let committed = self.rolled_commit(applied)?;
        let preparation = self.prepare_next_segment(capacity, max_probes)?;
        let successor = match prepared {
            Some(file)
                if !file.faulted
                    && Rc::ptr_eq(&file.scope.pins, &self.run.pins)
                    && file.scope.identity == self.manifest.identity
                    && file.scope.predecessor == self.writer.header().segment_id()
                    && file.scope.generation == self.writer.written_position().generation()
                    && file.scope.capacity == capacity =>
            {
                Successor::Ready(file)
            }
            _ => Successor::Allocate(preparation),
        };
        let key = Arc::new(());
        let work = Prepared {
            key: key.clone(),
            directory: self.directory.detached_publication()?,
            successor,
            predecessor: self.writer.buffered(),
            boundary,
            committed,
            manifest: self.manifest.clone(),
            current: self.current,
            configuration: self.configuration.clone(),
            limits: self.limits,
        };
        Ok((Pending { journal: self, key }, work))
    }

    /// The newer of the published commit and `applied`. An older `applied`
    /// is no error: the commit published at a view promise can lead it.
    pub(super) fn rolled_commit(
        &self,
        applied: LogPosition,
    ) -> Result<LogPosition, DirectoryError> {
        applied.validate()?;
        let published = self.manifest.committed;
        if applied.op_number <= published.op_number {
            if applied.op_number == published.op_number && applied != published {
                return Err(DirectoryError::HardStateRegression);
            }
            return Ok(published);
        }
        let durable = position_before(self.writer.durable_position().next_chain())?;
        if applied.op_number > durable.op_number {
            return Err(DirectoryError::PositionNotDurable(applied.op_number));
        }
        if applied.op_number == durable.op_number && applied != durable {
            return Err(DirectoryError::PositionMismatch(applied.op_number));
        }
        Ok(applied)
    }
}

impl Preparation {
    /// Exclusive-create, take the spare if there is one, allocate and sync
    /// without selecting or writing a header.
    pub async fn prepare(self) -> Result<Segment, DirectoryError> {
        for id in names_after(self.predecessor, self.max_probes) {
            let id = id.ok_or(DirectoryError::SegmentIdExhausted)?;
            let lease = self.pins.protect_prepared_segment(id)?;
            let created =
                super::spare::create_segment_file(&self.access, &self.root, id, self.capacity)
                    .await;
            let Some(file) = created.unless_taken()? else {
                continue;
            };
            return Ok(Segment {
                scope: self,
                id,
                file,
                lease,
                faulted: false,
            });
        }
        Err(DirectoryError::RollProbeLimit {
            limit: self.max_probes,
        })
    }
}

impl Segment {
    /// Configured physical segment capacity in bytes.
    pub const fn capacity(&self) -> u64 {
        self.scope.capacity
    }

    /// Zero and sync a bounded range through chunked backend jobs. A canceled
    /// wait can still change this file; it must never subsequently become selected.
    pub async fn zero_range(&mut self, range: Range<u64>) -> Result<(), DirectoryError> {
        if self.faulted {
            return Err(WriterError::Faulted.into());
        }
        if range.start > range.end || range.end > self.scope.capacity {
            return Err(DirectoryError::PreparedSegmentMismatch);
        }
        self.faulted = true;
        self.scope
            .access
            .zero(&self.file, range, self.scope.chunk_bytes)
            .await?;
        self.scope.access.sync(&self.file).await?;
        self.faulted = false;
        Ok(())
    }
}

impl Prepared {
    /// Execute the prepared metadata publication and return its fenced completion.
    pub async fn publish(self) -> Completed {
        let key = self.key.clone();
        Completed {
            key,
            result: self.execute().await,
        }
    }

    /// Without room for the successor or the manifest nothing is selected, and
    /// the successor's space is the spare again.
    async fn execute(mut self) -> Result<Result<Rolled, NoRoom>, DirectoryError> {
        super::metadata::require_current(
            &mut self.directory,
            self.current,
            &self.manifest,
            self.configuration.as_deref(),
            self.limits.metadata,
        )
        .await?;
        let prepared = match self.successor {
            Successor::Allocate(work) => match room(work.prepare().await)? {
                Ok(file) => file,
                Err(full) => return Ok(Err(full)),
            },
            Successor::Ready(file) => file,
        };
        let next = roll_manifest_after(
            &self.manifest,
            self.boundary,
            self.committed,
            prepared.id,
            prepared.scope.capacity,
        )?;
        encode_manifest_with_limits(&next, self.limits.metadata)?;
        let header = self.boundary.successor_header(
            self.manifest.identity.group_id,
            prepared.id,
            prepared.scope.capacity,
        )?;
        let start = self.boundary.successor_start();
        let started = match Started::new(prepared, header, start, self.limits.io).await? {
            Ok(started) => started,
            Err(full) => return Ok(Err(full)),
        };
        let access = self.directory.access();
        // The successor header names the complete written predecessor. Even
        // buffered predecessor bytes must be stable before selecting that link.
        // Lack of room here would mean that some of them are lost.
        access.sync(&self.predecessor).await?;
        access
            .sync_directory(self.directory.root().join("segments"))
            .await?;
        let limits = self.limits.metadata;
        let published = Published::new(&mut self.directory, &self.manifest, next, limits).await;
        let published = match room(published)? {
            Ok(published) => published,
            Err(full) => {
                started.give_back(&access, self.manifest.generation).await?;
                return Ok(Err(full));
            }
        };
        let (manifest, current) = published.select(&mut self.directory).await?;
        Ok(Ok(Rolled {
            directory: self.directory,
            writer: started.writer,
            manifest,
            current,
        }))
    }
}

/// A successor with its header that nothing selects yet.
struct Started {
    writer: SegmentWriter,
    root: PathBuf,
    path: PathBuf,
    _lease: PreparedSegmentLease,
}

impl Started {
    /// Write `header` to `segment`. Without room it is the spare again.
    async fn new(
        segment: Segment,
        header: SegmentHeader,
        start: SegmentStart,
        limits: SegmentOptions,
    ) -> Result<Result<Self, NoRoom>, DirectoryError> {
        let Preparation { access, root, .. } = segment.scope;
        let path = root.join(segment_name(segment.id));
        let opened = crate::writer::asynchronous::Opened {
            path: path.clone(),
            access: access.clone(),
            buffered: segment.file,
        };
        let writer = SegmentWriter::initialize_prepared(opened, header, start, limits).await;
        Ok(match room(writer)? {
            Ok(writer) => Ok(Self {
                writer,
                root,
                path,
                _lease: segment.lease,
            }),
            Err(full) => {
                keep_as_spare(&access, &root, path).await?;
                Err(full)
            }
        })
    }

    /// Make it the spare again, and remove every manifest after `generation`,
    /// the selected one.
    async fn give_back(self, access: &Access, generation: u64) -> Result<(), DirectoryError> {
        self.writer.close().await?;
        keep_as_spare(access, &self.root, self.path).await?;
        let mut next = generation;
        loop {
            next += 1;
            let mut removed = false;
            for name in unselected_names(next) {
                let path = self.root.join(name);
                match access.done(Operation::RemoveFile { path }).await {
                    Ok(()) => removed = true,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    // It must not look like lack of room.
                    Err(error) => return Err(io::Error::other(error).into()),
                }
            }
            if !removed {
                return Ok(access.sync_removals(self.root).await?);
            }
        }
    }
}

impl Completed {
    /// Whether physical execution completed successfully; owner installation remains separate.
    pub fn succeeded(&self) -> bool {
        matches!(self.result, Ok(Ok(_)))
    }
}

impl Pending {
    /// Borrow the exact journal owner associated with this work.
    pub const fn journal(&self) -> &Journal {
        &self.journal
    }

    /// Freeze old selected files for reads while successor publication runs.
    /// Index jobs touch derived files only; the detached roll still installs
    /// its exact prepared authority and cannot include later application data.
    pub async fn build_index_snapshot(
        &mut self,
        boundary: crate::JournalIndexBoundary,
        limits: crate::IndexBuildLimits,
    ) -> Result<crate::JournalIndexSnapshot, crate::JournalIndexError> {
        self.journal.build_index_snapshot(boundary, limits).await
    }

    /// Body work is independent of file placement and cannot change authority.
    pub fn begin_group_encoding(&mut self) -> Result<JournalGroupEncoding, DirectoryError> {
        self.journal.begin_group_encoding()
    }

    /// Accept only this pending roll's result. Errors consume ownership and
    /// require reopen to resolve a possibly completed CURRENT publication.
    /// Without room the journal is as it was before the roll.
    pub fn complete(
        mut self,
        completed: Completed,
    ) -> Result<Result<Journal, NoRoom<Box<Journal>>>, DirectoryError> {
        if !Arc::ptr_eq(&self.key, &completed.key) {
            return Err(DirectoryError::RollPublicationMismatch);
        }
        let mut rolled = match completed.result? {
            Ok(rolled) => rolled,
            Err(full) => return Ok(Err(full.leaving(Box::new(self.journal)))),
        };
        self.journal.writer.transfer_buffers_to(&mut rolled.writer);
        self.journal.writer = rolled.writer;
        self.journal.run.indexes.forget_active();
        self.journal.directory = rolled.directory;
        self.journal.manifest = rolled.manifest;
        self.journal.current = rolled.current;
        Ok(Ok(self.journal))
    }
}
