//! Bounded staging with one final selection. Transport transfer and consensus
//! authority stay outside this physical installer.

use super::Journal;
use super::probe::{UnlessTaken, names_after};
use super::reserve::Reserve;
use crate::directory::{sealed_source, segment_name};
use crate::room::{or_remove, room};
use crate::suffix::{OwnedOperation, streaming};
use crate::{
    CanonicalOperation, ChainPosition, Digest, LogPosition, NoRoom, PackLimits, SealedSegment,
    SegmentHeader, SegmentReference, SegmentStart, SegmentWriter, SuffixReplacement,
    SuffixReplacementError as Error, SuffixStreamLimits, WRITE_GROUP_ALIGNMENT, WriterError,
    segment_index_name,
};

mod begin;
mod checkpoint;
mod finish;
mod kept;
mod staged;
pub use checkpoint::CanonicalCheckpointImport;
pub(super) use finish::Unselected;
use finish::sealed_and_staged;
use staged::Gathered;

/// Owns the old selected journal plus bounded, unselected replacement files.
/// Dropping/canceling this object leaves originals and selection intact unless
/// final publication started. Reopen resolves any ambiguous final publication.
#[derive(Debug)]
pub struct Installer {
    /// Where the checkpoint to import ends. `None` without one.
    checkpoint_position: Option<LogPosition>,
    /// Whether the staged log holds the operation there, or starts right after
    /// it.
    checkpoint_seen: bool,
    /// The old journal, selected until the last step.
    journal: Journal,
    request: SuffixRequest,
    /// Fills the last of `segments`.
    writer: SegmentWriter,
    /// The selection to install: kept segments, then the staged ones.
    segments: Vec<SegmentReference>,
    /// Those of the chunk in work, in a buffer that every chunk reuses.
    body_digests: Vec<Digest>,
    gathered: Gathered,
    /// Space that this attempt takes: staged segments with their full capacity,
    /// and their indexes.
    staged_bytes: u64,
    /// Whether the staged log holds the operation at the new commit, or starts
    /// right after it.
    committed_seen: bool,
    /// What every allocation must leave free on the device.
    reserve: Reserve,
    state: State,
    /// Publications finishing wrote before it could select them.
    unselected: Option<Unselected>,
}

/// What an installer may still do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Staging,
    /// There was no room for a step. Only an abort is left.
    Full,
    /// A step failed or was canceled, and may still run.
    Faulted,
}

/// One streamed suffix replacement: the selection it installs, the accepted
/// prefix its staged operations must end at, and its bounds.
#[derive(Debug, Clone, Copy)]
pub struct SuffixRequest {
    /// Consensus authorization and resulting hard state.
    pub replacement: SuffixReplacement,
    /// Exact accepted prefix the staged suffix must reach.
    pub accepted: LogPosition,
    /// Memory, work, and disk bounds for this attempt.
    pub limits: SuffixStreamLimits,
}

/// Original checkpoint and predecessor of its required retained operations.
#[derive(Debug, Clone, Copy)]
pub struct CheckpointRecovery {
    /// Original hash anchor before required retained operations.
    pub predecessor: LogPosition,
    /// Original confirmed prefix represented by canonical state.
    pub position: LogPosition,
}

#[derive(Clone, Copy)]
struct Start {
    /// The new segment takes the first free ID after this one.
    after: u64,
    predecessor: Option<u64>,
    predecessor_digest: Digest,
    first_group: u64,
    first_chain: ChainPosition,
}

impl Installer {
    fn healthy(&self) -> Result<(), Error> {
        if self.state == State::Staging {
            Ok(())
        } else {
            Err(Error::StagingFaulted)
        }
    }

    /// Settle a finished step that ran while `Faulted`.
    fn settle<T>(&mut self, step: Result<T, Error>) -> Result<Result<T, NoRoom>, Error> {
        let settled = room(step)?;
        self.state = match settled {
            Ok(_) => State::Staging,
            Err(_) => State::Full,
        };
        Ok(settled)
    }

    /// Stage the operations that stay from the segment where the selection
    /// changes, in chunks within the request's limits.
    async fn copy_retained(
        &mut self,
        retained: &[OwnedOperation],
    ) -> Result<Result<(), NoRoom>, Error> {
        let mut borrowed = Vec::new();
        borrowed
            .try_reserve_exact(self.request.limits.max_group_operations)
            .map_err(|_| Error::Allocation)?;
        let mut bytes = 0usize;
        for operation in retained {
            let operation = operation.borrowed();
            if operation.body.len() > self.request.limits.max_group_body_bytes {
                return Err(Error::InvalidLimits);
            }
            if borrowed.len() == self.request.limits.max_group_operations
                || operation.body.len() > self.request.limits.max_group_body_bytes - bytes
            {
                if let Err(full) = self.append_chunk(&borrowed).await? {
                    return Ok(Err(full));
                }
                borrowed.clear();
                bytes = 0;
            }
            bytes += operation.body.len();
            borrowed.push(operation);
        }
        if borrowed.is_empty() {
            return Ok(Ok(()));
        }
        self.append_chunk(&borrowed).await
    }

    /// Validate one whole bounded chunk before changing the staged prefix. A
    /// small one waits in memory for more, unless the log ends with it.
    /// Bad input remains retryable. File errors/cancellation fence this installer.
    /// After lack of room only [`Self::abort`] is left.
    pub async fn append_chunk(
        &mut self,
        operations: &[CanonicalOperation<'_>],
    ) -> Result<Result<(), NoRoom>, Error> {
        self.healthy()?;
        let chunk = streaming::validate_chunk(
            &self.journal.suffix_source(),
            &self.request,
            self.staged_end(),
            &mut self.body_digests,
            operations,
        )?;
        let checkpoint_seen = checkpoint::holds_checkpoint(self.checkpoint_position, operations)?;
        self.state = State::Faulted;
        let staged = self.stage(operations, &chunk).await;
        if let Err(full) = self.settle(staged)? {
            return Ok(Err(full));
        }
        self.committed_seen |= chunk.committed_seen;
        self.checkpoint_seen |= checkpoint_seen;
        Ok(Ok(()))
    }

    /// End the staged segment in work and go on in a new one. At the segment
    /// limit it packs first, and fails if that frees no segment. It also fails
    /// where the new segment would exceed the staging quota.
    async fn roll(&mut self) -> Result<(), Error> {
        if self.segments.len() >= self.request.limits.max_segments {
            Box::pin(self.pack()).await?;
        }
        if self.segments.len() >= self.request.limits.max_segments {
            return Err(Error::TooManySegments {
                actual: self.segments.len() + 1,
                limit: self.request.limits.max_segments,
            });
        }
        let staged = self
            .staged_bytes
            .checked_add(self.request.replacement.segment_capacity)
            .ok_or(Error::LengthOverflow)?;
        if staged > self.request.limits.max_staged_bytes {
            return Err(Error::StagingQuota {
                actual: staged,
                limit: self.request.limits.max_staged_bytes,
            });
        }
        // Finishing syncs only the last segment, so this one is synced here.
        let position = self.writer.written_position();
        self.writer.sync_through(position).await?;
        let sealed = SealedSegment {
            valid_bytes: position.end_offset(),
            digest: self.writer.state().structural_digest(),
        };
        let start = Start {
            after: self.writer.header().segment_id(),
            predecessor: Some(self.writer.header().segment_id()),
            predecessor_digest: position.next_chain().previous_digest(),
            first_group: position
                .group_number()
                .checked_add(1)
                .ok_or(Error::LengthOverflow)?,
            first_chain: position.next_chain(),
        };
        let mut successor =
            create_segment(&self.journal, &self.request, start, self.reserve).await?;
        self.writer.transfer_buffers_to(&mut successor);
        self.segments
            .last_mut()
            .ok_or(crate::DirectoryError::MissingActiveSegment)?
            .sealed = Some(sealed);
        self.segments.push(active_reference(&successor, start));
        let old = std::mem::replace(&mut self.writer, successor);
        old.close().await?;
        self.staged_bytes = staged;
        Ok(())
    }

    /// At the segment limit, pack the sealed run of the new selection that
    /// frees the most segments per byte rewritten, mostly kept history this
    /// copy wrote in small groups.
    /// A replaced kept segment stays selected until finish and is cleaned
    /// up after; a replaced staged one is removed at once. Without a run
    /// worth packing, the selection stays as it was.
    async fn pack(&mut self) -> Result<(), Error> {
        let capacity = self.request.replacement.segment_capacity;
        let staged = self
            .staged_bytes
            .checked_add(capacity)
            .ok_or(Error::LengthOverflow)?;
        if staged > self.request.limits.max_staged_bytes {
            return Ok(());
        }
        // Reads and groups as large as staging's own, so a pack holds about
        // what staging does.
        let limits = PackLimits {
            max_group_bytes: self
                .request
                .limits
                .max_group_body_bytes
                .max(WRITE_GROUP_ALIGNMENT),
            read_ahead_bytes: self.journal.limits.io.chunk_bytes,
            max_probes: self.request.limits.max_orphan_probes,
        };
        let generation = self.request.replacement.writer_generation;
        let Some(job) = self
            .journal
            .pack_job(&self.segments, limits, generation, capacity)?
        else {
            return Ok(());
        };
        self.reserve
            .claim(&self.journal.access, self.journal.root(), capacity)
            .await?;
        let view = self.request.replacement.promised_view;
        let mut outcome = job.promising(view).run().await?;
        let Some(packed) = outcome.take_packed() else {
            return Ok(());
        };
        let replaced = packed.replaced();
        let at = self
            .segments
            .iter()
            .position(|reference| Some(reference) == replaced.first())
            .ok_or(crate::DirectoryError::PackMismatch)?;
        self.segments
            .splice(at..at + replaced.len(), [packed.merged()]);
        let directory = self.journal.root().join("segments");
        let mut removed = 0;
        for reference in replaced {
            if !self.journal.manifest.segments.contains(reference) {
                let path = directory.join(reference.file_name());
                self.journal.access.remove_staged(path).await?;
                removed += reference.capacity;
            }
        }
        self.staged_bytes = staged - removed;
        Ok(())
    }

    /// What the staged log takes on the device, with its indexes and what the
    /// next one was given room for.
    pub const fn staged_bytes(&self) -> u64 {
        self.staged_bytes
    }

    /// Give the journal back as it was, without any file of this attempt. No
    /// selected or pinned old history is touched. An attempt that ran out of
    /// room can be aborted like a healthy one; a failed or canceled step or
    /// cleanup requires explicit reopen.
    pub async fn abort(self) -> Result<Journal, Error> {
        if self.state == State::Faulted {
            return Err(Error::StagingFaulted);
        }
        Box::pin(self.remove_staged()).await
    }

    async fn remove_staged(self) -> Result<Journal, Error> {
        let Self {
            mut journal,
            writer,
            segments,
            unselected,
            ..
        } = self;
        // A write without room faults its writer. Nothing runs on its handles
        // any more, so dropping them closes the file.
        if writer.is_faulted() {
            drop(writer);
        } else {
            writer.close().await?;
        }
        let group = journal.manifest.identity.group_id;
        let indexes = journal.root().join("indexes");
        for pair in sealed_and_staged(&journal, &segments) {
            let source = sealed_source(group, &pair[0], &pair[1])?;
            let path = indexes.join(segment_index_name(source));
            journal.access.remove_staged(path).await?;
            journal.run.indexes.validated.forget(source.segment_id);
        }
        let directory = journal.root().join("segments");
        for segment in segments {
            if !journal.manifest.segments.contains(&segment) {
                let path = directory.join(segment.file_name());
                journal.access.remove_staged(path).await?;
            }
        }
        journal.access.sync_removals(directory).await?;
        if let Some(unselected) = unselected {
            unselected.remove(&mut journal).await?;
        }
        Ok(journal)
    }
}

fn active_reference(writer: &SegmentWriter, start: Start) -> SegmentReference {
    SegmentReference {
        segment_id: writer.header().segment_id(),
        file_generation: 0,
        first_group_number: start.first_group,
        first_chain: start.first_chain,
        capacity: writer.header().capacity(),
        sealed: None,
    }
}

/// Create the next staged segment file, past IDs that earlier attempts left in
/// use. Without room for it no file stays.
async fn create_segment(
    journal: &Journal,
    request: &SuffixRequest,
    start: Start,
    reserve: Reserve,
) -> Result<SegmentWriter, Error> {
    let SuffixRequest {
        replacement,
        limits,
        ..
    } = *request;
    let capacity = replacement.segment_capacity;
    reserve
        .claim(&journal.access, journal.root(), capacity)
        .await?;
    for id in names_after(start.after, limits.max_orphan_probes) {
        let id = id.ok_or(Error::SegmentIdExhausted)?;
        let header = SegmentHeader::new(
            journal.manifest.identity.group_id,
            id,
            start.predecessor,
            start.predecessor_digest,
            capacity,
        )?;
        let first = SegmentStart {
            generation: replacement.writer_generation,
            first_group_number: start.first_group,
            initial_chain: start.first_chain,
        };
        let created = create_file(journal, header, first).await;
        let path = journal.root().join(segment_name(id));
        let created = or_remove(&journal.access, path, created).await;
        if let Some(writer) = created.unless_taken()? {
            return Ok(writer);
        }
    }
    Err(Error::ReplacementSegmentConflict)
}

/// Create the segment file `header` names, refusing an existing one.
async fn create_file(
    journal: &Journal,
    header: SegmentHeader,
    start: SegmentStart,
) -> Result<SegmentWriter, WriterError> {
    let (id, capacity) = (header.segment_id(), header.capacity());
    let file =
        super::spare::create_segment_file(&journal.access, journal.root(), id, capacity).await?;
    let opened = crate::writer::asynchronous::Opened {
        path: journal.root().join(segment_name(id)),
        access: journal.access.clone(),
        buffered: file,
    };
    SegmentWriter::initialize_prepared(opened, header, start, journal.limits.io).await
}
