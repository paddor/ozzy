//! Frozen history and bounded transfer with backend-owned file operations.

use super::{
    Captured, Frozen, HistoryChunk, HistoryError as Error, HistoryState, before,
    validate_segment_capacities,
};
use crate::{
    Digest, GroupIdentity, JournalLimits, LogPosition, Manifest, SealedSegment, WriterPosition,
    async_files::{Access, Span},
    retention::PinRegistry,
};
use ozzy_io::{Handle, OpenMode, Operation};
use ozzy_journal::progress::JournalGeneration;
use std::{path::PathBuf, rc::Rc};

/// One bounded encoded-segment cache plus exact immutable history anchors.
/// Cold reads await file jobs; cached positions and byte validation stay local.
#[derive(Debug)]
pub struct History {
    state: HistoryState,
    access: Access,
    chunk: usize,
}

/// Immutable segment metadata and temporary deletion protection, without
/// payloads or decoding scratch. Clones share the same file lifetime guards.
/// A donor keeps this while a detached reader is canceled or its cache is lost.
#[derive(Debug, Clone)]
pub struct Metadata {
    frozen: Frozen,
    access: Access,
    chunk: usize,
    max_segment_bytes: usize,
}

impl Metadata {
    /// Allocate one bounded reader of the same frozen source, with empty cache.
    /// Owners must separately limit simultaneously executing reader jobs.
    pub fn reader(&self) -> Result<History, Error> {
        Ok(History {
            state: HistoryState::new(self.frozen.clone(), self.max_segment_bytes)?,
            access: self.access.clone(),
            chunk: self.chunk,
        })
    }
}

/// The journal state one capture freezes: the selected manifest, the
/// written position with its structural digest, and the pins protecting files.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Capture<'a> {
    pub(crate) manifest: &'a Manifest,
    pub(crate) written: (WriterPosition, Digest),
    pub(crate) pins: &'a Rc<PinRegistry>,
}

impl History {
    /// Freeze the selected segments up to the written position, without file
    /// access. They stay protected from deletion until the last clone of this
    /// source drops. `max_segment_bytes` bounds what one reader holds in
    /// memory.
    pub(crate) fn capture(
        access: Access,
        root: PathBuf,
        frozen: Capture<'_>,
        limits: JournalLimits,
        max_segment_bytes: usize,
    ) -> Result<Self, Error> {
        let Capture {
            manifest,
            written,
            pins,
        } = frozen;
        validate_segment_capacities(&manifest.segments, max_segment_bytes)?;
        let active_seal = SealedSegment {
            valid_bytes: written.0.end_offset(),
            digest: written.1,
        };
        let leases = manifest
            .segments
            .iter()
            .map(|r| pins.protect_prepared_segment(r.segment_id))
            .collect::<Result<Vec<_>, _>>()
            .map_err(crate::DirectoryError::from)?;
        let through = before(written.0.next_chain());
        let frozen = Frozen {
            pin: Rc::new(Captured {
                root,
                references: manifest.segments.clone(),
                _leases: leases,
            }),
            identity: manifest.identity,
            generation: written.0.generation(),
            configuration_epoch: manifest.configuration_epoch,
            promised_view: manifest.promised_view,
            through,
            physical_through: through,
            active_seal,
            decode: limits.decode,
            operations: limits.operations,
        };
        Ok(Self {
            state: HistoryState::new(frozen, max_segment_bytes)?,
            access,
            chunk: limits.io.chunk_bytes,
        })
    }

    /// Exact group, node, volume, store, and store-generation binding.
    pub const fn identity(&self) -> GroupIdentity {
        self.state.frozen.identity
    }

    /// Capture metadata only. Retaining this does not retain the encoded-segment
    /// arena, and creating another reader cannot extend the captured prefix.
    pub fn metadata(&self) -> Metadata {
        Metadata {
            frozen: self.state.frozen.clone(),
            access: self.access.clone(),
            chunk: self.chunk,
            max_segment_bytes: self.state.bytes.capacity(),
        }
    }

    /// Reuse an already checked physical prefix when a fresh live capture only
    /// extends the same segment. The next read checks every new group and the
    /// new captured seal before exposing any suffix operation.
    pub fn reuse_checked_prefix(&mut self, previous: &mut Self) -> Result<bool, Error> {
        let Some(index) = previous.state.loaded.as_ref().map(|loaded| loaded.index) else {
            return Ok(false);
        };
        if !self.extends_checked(previous, index) {
            return Ok(false);
        }
        let new = self.state.frozen.pin.references[index];
        let target = usize::try_from(self.state.frozen.seal(index).valid_bytes)
            .map_err(|_| Error::Capacity)?;
        let capacity = usize::try_from(new.capacity).map_err(|_| Error::Capacity)?;
        // Room for the next captures of a segment that still grows.
        let extra = (capacity - target).min(16 * 1024 * 1024);
        previous
            .state
            .bytes
            .try_reserve_exact(target + extra - previous.state.bytes.len())
            .map_err(|_| Error::Capacity)?;
        previous
            .state
            .entries
            .try_reserve(
                256.min(
                    self.state
                        .entry_limit
                        .saturating_sub(previous.state.entries.len()),
                ),
            )
            .map_err(|_| Error::Capacity)?;
        self.state.bytes = std::mem::take(&mut previous.state.bytes);
        self.state.entries = std::mem::take(&mut previous.state.entries);
        self.state.loaded = previous.state.loaded.take();
        Ok(true)
    }
    /// Whether this capture extends `previous` at `index`: the same identity,
    /// fences, limits, and segment, an intact checked prefix that this seal
    /// still covers, and a canonical prefix that does not move backward.
    fn extends_checked(&self, previous: &Self, index: usize) -> bool {
        let (Some(loaded), Some(old), Some(new)) = (
            previous.state.loaded.as_ref(),
            previous.state.frozen.pin.references.get(index),
            self.state.frozen.pin.references.get(index),
        ) else {
            return false;
        };
        let same_source = self.state.frozen.same_source(&previous.state.frozen);
        let same_segment = (
            old.segment_id,
            old.file_generation,
            old.first_group_number,
            old.first_chain,
            old.capacity,
        ) == (
            new.segment_id,
            new.file_generation,
            new.first_group_number,
            new.first_chain,
            new.capacity,
        );
        let seal = self.state.frozen.seal(index);
        let intact_prefix = loaded.walk.offset == previous.state.bytes.len() as u64
            && loaded.walk.digest.finish() == previous.state.frozen.seal(index).digest
            && loaded.walk.offset <= seal.valid_bytes
            && !(loaded.walk.offset == seal.valid_bytes
                && loaded.walk.digest.finish() != seal.digest);
        let (before, after) = (previous.state.frozen.through, self.state.frozen.through);
        let forward = before.op_number < after.op_number || before == after;
        same_source && same_segment && intact_prefix && forward
    }

    /// Journal-owner generation fencing these captured bytes or completions.
    pub const fn generation(&self) -> JournalGeneration {
        self.state.frozen.generation
    }
    /// Exact upper canonical operation prefix visible through this capture.
    pub const fn through(&self) -> LogPosition {
        self.state.frozen.through
    }
    /// Exact canonical prefix immediately before captured history.
    pub fn predecessor(&self) -> LogPosition {
        self.state.predecessor()
    }

    /// Exact history evidence only, never a vote or confirmation decision.
    pub async fn position(&mut self, op: u64) -> Result<Option<LogPosition>, Error> {
        if op > self.predecessor().op_number && op <= self.through().op_number {
            let at = self.state.segment_for(op)?;
            self.load(at).await?;
        }
        self.state.position_loaded(op)
    }

    /// Return a nonempty bounded prefix. A response may stop at a segment
    /// boundary. Wrong anchors and an undersized first-record budget are errors.
    pub async fn read_after(
        &mut self,
        predecessor: LogPosition,
        max_operations: usize,
        max_body_bytes: usize,
    ) -> Result<HistoryChunk<'_>, Error> {
        let at = self
            .state
            .read_index(predecessor, max_operations, max_body_bytes)?;
        self.load(at).await?;
        self.state
            .read_after_loaded(predecessor, max_operations, max_body_bytes)
    }

    /// End the visible history at `through`, which must be a position in it.
    pub(crate) async fn restrict(mut self, through: LogPosition) -> Result<Self, Error> {
        if self.position(through.op_number).await? != Some(through) {
            return Err(Error::Source);
        }
        self.state.frozen.through = through;
        Ok(self)
    }

    /// Make the segment at `at` the loaded one. If a prefix of it is loaded
    /// already, only the rest is read.
    async fn load(&mut self, at: usize) -> Result<(), Error> {
        if let Some(loaded) = self.state.loaded.as_ref()
            && loaded.index == at
        {
            let start = usize::try_from(loaded.walk.offset).map_err(|_| Error::Capacity)?;
            let seal = self.state.frozen.seal(at);
            if loaded.walk.offset == seal.valid_bytes {
                return if loaded.walk.digest.finish() == seal.digest
                    && before(loaded.walk.chain) == self.state.frozen.segment_end(at)
                {
                    Ok(())
                } else {
                    Err(Error::Source)
                };
            }
            return self.extend(at, start).await;
        }
        self.state.loaded = None;
        self.state.entries.clear();
        self.state.bytes.clear();
        let reference = self.state.frozen.pin.references[at];
        let seal = self.state.frozen.seal(at);
        let length = usize::try_from(seal.valid_bytes).map_err(|_| Error::Capacity)?;
        if seal.valid_bytes > reference.capacity || length > self.state.bytes.capacity() {
            return Err(Error::Source);
        }
        let file = self.open_segment(at).await?;
        self.access
            .read_append(
                &file,
                Span { offset: 0, length },
                self.chunk,
                &mut self.state.bytes,
            )
            .await?;
        self.access.done(Operation::Close { handle: file }).await?;
        let mut entries = std::mem::take(&mut self.state.entries);
        let result = self.state.index_segment(at, &mut entries);
        self.state.entries = entries;
        self.state.loaded = Some(result?);
        Ok(())
    }

    /// Read the loaded segment's newly sealed bytes after its checked prefix
    /// of `start` bytes, then check and index only the new groups.
    async fn extend(&mut self, at: usize, start: usize) -> Result<(), Error> {
        let seal = self.state.frozen.seal(at);
        let length = usize::try_from(seal.valid_bytes).map_err(|_| Error::Capacity)?;
        let reference = self.state.frozen.pin.references[at];
        if start > length || seal.valid_bytes > reference.capacity {
            return Err(Error::Source);
        }
        self.state.bytes.truncate(start);
        let file = self.open_segment(at).await?;
        let span = Span {
            offset: start as u64,
            length: length - start,
        };
        let read = self
            .access
            .read_append(&file, span, self.chunk, &mut self.state.bytes)
            .await;
        self.access.done(Operation::Close { handle: file }).await?;
        read?;
        if let Err(error) = self.state.extend_loaded(at) {
            self.state.loaded = None;
            self.state.entries.clear();
            self.state.bytes.clear();
            return Err(error);
        }
        Ok(())
    }

    /// Open a captured segment file whose length covers its seal and stays
    /// within its capacity.
    async fn open_segment(&self, at: usize) -> Result<Handle, Error> {
        let reference = self.state.frozen.pin.references[at];
        let seal = self.state.frozen.seal(at);
        let file = self
            .access
            .open(self.state.frozen.pin.path(at), OpenMode::Read, false, false)
            .await?;
        let actual = self.access.length(&file).await?;
        if actual < seal.valid_bytes || actual > reference.capacity {
            return Err(Error::Source);
        }
        Ok(file)
    }
}
