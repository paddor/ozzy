//! Packing: rewrite a run of sealed segments as one segment of large groups.
//!
//! A replica groups operations on its own timing, so one that wrote many
//! small groups needs more segments than its leader for the same history.
//! A job beside writes first measures the run's packed layout, then writes
//! the packed segment, reading and writing at most [`PACK_CHUNK_BYTES`] at a
//! time. An owner step between writes selects it in one manifest
//! publication. The packed segment keeps the run's last segment ID, so the
//! next segment's header still names its predecessor. It numbers its groups
//! from the run's first; they end before the next segment's first, now with
//! a gap.

mod job;
mod packed;

use super::metadata::offer_selected;
use super::{DirectoryError, Journal, RetirementProof, groups::GroupScope};
use crate::directory::{sealed_source, segment_reference_name};
use crate::retention::PreparedSegmentLease;
use crate::{
    CodecError, DecodeLimits, ENTRY_HEADER_BYTES, GROUP_SEAL_BYTES, NoRoom, SEGMENT_HEADER_BYTES,
    SegmentOptions, SegmentReference, WRITE_GROUP_ALIGNMENT,
    async_files::Access,
    codec::{aligned_group_bytes, encoded_entry_len},
};
use ozzy_journal::progress::JournalGeneration;
use ozzy_proto::GroupId;
use std::{ops::Range, path::PathBuf};

/// The largest read, write, and group of a pack job.
pub const PACK_CHUNK_BYTES: usize = 8 * 1024 * 1024;

/// Bounds for one pack job.
#[derive(Debug, Clone, Copy)]
pub struct PackLimits {
    /// Largest physical group, at most [`PACK_CHUNK_BYTES`]. It must fit
    /// what one segment write may submit.
    pub max_group_bytes: usize,
    /// Largest read past the next source group, at most
    /// [`PACK_CHUNK_BYTES`].
    pub read_ahead_bytes: usize,
    /// File generations tried past leftovers of earlier attempts.
    pub max_probes: usize,
}

/// One sealed segment's operations in packed groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Layout {
    groups: u64,
    bytes: u64,
    decoded: u64,
}

impl Layout {
    /// A segment with an operation too large for one packed group.
    const UNPACKABLE: Self = Self {
        groups: u64::MAX,
        bytes: u64::MAX,
        decoded: u64::MAX,
    };

    /// Count a group `Grouping` closed.
    fn close(&mut self, bytes: Option<usize>) {
        if let Some(bytes) = bytes {
            self.groups += 1;
            self.bytes += bytes as u64;
        }
    }
}

/// Greedy grouping shared by measurement and writing. Measured alone, each
/// segment closes its own last group, so a measured run bounds the written
/// one.
struct Grouping {
    max_group_bytes: usize,
    max_entries: usize,
    max_body_bytes: usize,
    entries: usize,
    count: usize,
    body: usize,
}

impl Grouping {
    fn new(limits: PackLimits, decode: DecodeLimits) -> Self {
        Self {
            max_group_bytes: limits.max_group_bytes.min(PACK_CHUNK_BYTES),
            max_entries: decode.max_entries,
            max_body_bytes: decode.max_group_decoded_body_bytes,
            entries: 0,
            count: 0,
            body: 0,
        }
    }

    /// Add one operation with a `body`-byte body. Returns the physical bytes
    /// of the group it closed first, if any; `None` from `Err` means the
    /// operation fits no group.
    fn push(&mut self, body: usize) -> Result<Option<usize>, Option<CodecError>> {
        let entry = encoded_entry_len(body).map_err(Some)?;
        if aligned_group_bytes(entry).map_err(Some)? > self.max_group_bytes
            || body > self.max_body_bytes
        {
            return Err(None);
        }
        let closed = if self.count != 0
            && (self.count == self.max_entries
                || body > self.max_body_bytes - self.body
                || aligned_group_bytes(self.entries + entry).map_err(Some)? > self.max_group_bytes)
        {
            self.close().map_err(Some)?
        } else {
            None
        };
        self.entries += entry;
        self.count += 1;
        self.body += body;
        Ok(closed)
    }

    /// Close the open group; its physical bytes, if it held anything.
    fn close(&mut self) -> Result<Option<usize>, CodecError> {
        if self.count == 0 {
            return Ok(None);
        }
        let bytes = aligned_group_bytes(self.entries)?;
        self.entries = 0;
        self.count = 0;
        self.body = 0;
        Ok(Some(bytes))
    }
}

impl Journal {
    /// The packed size planning assumes for a sealed segment: its measured
    /// layout, or else a floor. Packing never shrinks entries, and removes
    /// at most each group's padding and seal.
    fn pack_estimate(&self, reference: &SegmentReference, successor: &SegmentReference) -> u64 {
        if let Some(layout) = self.known_layout(reference) {
            return layout.bytes;
        }
        let Some(sealed) = reference.sealed else {
            return u64::MAX;
        };
        let operations = successor
            .first_chain
            .next_op_number()
            .saturating_sub(reference.first_chain.next_op_number());
        let groups = successor
            .first_group_number
            .saturating_sub(reference.first_group_number);
        let used = sealed
            .valid_bytes
            .saturating_sub(SEGMENT_HEADER_BYTES as u64);
        let overhead = (GROUP_SEAL_BYTES + WRITE_GROUP_ALIGNMENT - 1) as u64;
        used.saturating_sub(groups.saturating_mul(overhead))
            .max(operations.saturating_mul(ENTRY_HEADER_BYTES as u64))
    }

    /// Capture the sealed run whose packing frees the most segments per
    /// byte rewritten, or `None` when no run of two or more fits one
    /// segment and frees at least what it rewrites. Reads no files.
    pub fn prepare_pack(&self, limits: PackLimits) -> Result<Option<PackJob>, DirectoryError> {
        self.healthy()?;
        let segments = &self.manifest.segments;
        let capacity = segments
            .last()
            .ok_or(DirectoryError::MissingActiveSegment)?
            .capacity;
        let generation = self.writer.written_position().generation();
        self.pack_job(segments, limits, generation, capacity)
    }

    /// Capture the best sealed run of `segments`, which end with an active
    /// one, as `prepare_pack` does. They may hold staged segments a suffix
    /// installation has not selected yet.
    pub(super) fn pack_job(
        &self,
        segments: &[SegmentReference],
        limits: PackLimits,
        generation: JournalGeneration,
        capacity: u64,
    ) -> Result<Option<PackJob>, DirectoryError> {
        if limits.max_group_bytes < WRITE_GROUP_ALIGNMENT
            || limits.read_ahead_bytes > PACK_CHUNK_BYTES
            || limits.max_probes == 0
        {
            return Err(DirectoryError::PackLimits);
        }
        let estimates: Vec<u64> = segments
            .windows(2)
            .map(|pair| self.pack_estimate(&pair[0], &pair[1]))
            .collect();
        let Some(run) = best_run(&estimates, capacity) else {
            return Ok(None);
        };
        let mut scopes = Vec::with_capacity(run.len());
        let mut leases = Vec::with_capacity(run.len());
        let mut known = Vec::with_capacity(run.len());
        for index in run.clone() {
            let reference = segments[index];
            scopes.push(self.sealed_scope(reference, &segments[index + 1])?);
            leases.push(
                self.run
                    .pins
                    .protect_prepared_segment(reference.segment_id)?,
            );
            known.push(self.known_layout(&reference));
        }
        Ok(Some(PackJob {
            scopes,
            known,
            successor: segments[run.end],
            target: Target {
                access: self.access.clone(),
                root: self.root().to_path_buf(),
                options: self.limits.io,
                decode: self.limits.decode,
                group_id: self.manifest.identity.group_id,
                generation,
                capacity,
                limits,
            },
            leases,
        }))
    }

    /// A selected segment's measured layout. Staged segments reuse IDs of
    /// files an aborted attempt removed, so only selected ones count.
    fn known_layout(&self, reference: &SegmentReference) -> Option<Layout> {
        if !self.manifest.segments.contains(reference) {
            return None;
        }
        self.run.layouts.get(reference)
    }

    /// Memory one pack job holds: its read-ahead window past one source
    /// group, the open packed group's bodies, and that group's encoding.
    pub fn pack_scratch_bytes(&self, limits: PackLimits) -> Result<usize, DirectoryError> {
        let group = limits.max_group_bytes.min(PACK_CHUNK_BYTES);
        self.group_scan_bytes()?
            .checked_add(limits.read_ahead_bytes.min(PACK_CHUNK_BYTES))
            .and_then(|bytes| bytes.checked_add(group.checked_mul(2)?))
            .ok_or(DirectoryError::PackLimits)
    }

    /// Remember the layouts a pack job measured, for later planning.
    pub fn record_pack_layouts(&self, outcome: &PackOutcome) {
        let mut layouts = self.run.layouts.0.borrow_mut();
        for (reference, layout) in &outcome.measured {
            layouts.insert(layout_key(reference), *layout);
        }
    }

    /// Whether `packed` still replaces selected segments exactly as captured.
    /// The run's successor may have been sealed since.
    pub fn pack_selected(&self, packed: &PackedSegments) -> bool {
        self.pack_position(packed).is_some()
    }

    fn pack_position(&self, packed: &PackedSegments) -> Option<usize> {
        let segments = &self.manifest.segments;
        let first = packed.replaced.first()?;
        let at = segments.iter().position(|reference| reference == first)?;
        let end = at.checked_add(packed.replaced.len())?;
        let successor = segments.get(end)?;
        let same = |a: &SegmentReference, b: &SegmentReference| {
            (
                a.segment_id,
                a.file_generation,
                a.first_group_number,
                a.first_chain,
            ) == (
                b.segment_id,
                b.file_generation,
                b.first_group_number,
                b.first_chain,
            )
        };
        (segments.get(at..end)? == &packed.replaced[..] && same(successor, &packed.successor))
            .then_some(at)
    }

    /// Select the packed segment in place of the run it replaces, in one
    /// manifest publication. The run must still be selected as captured.
    /// Without room for the manifest the packed segment goes again.
    pub async fn install_pack(
        &mut self,
        packed: PackedSegments,
    ) -> Result<Result<(), NoRoom>, DirectoryError> {
        self.healthy()?;
        let at = self
            .pack_position(&packed)
            .ok_or(DirectoryError::PackMismatch)?;
        let mut next = self.next_manifest()?;
        next.segments
            .splice(at..at + packed.replaced.len(), [packed.merged]);
        if let Err(full) = offer_selected(self, next).await? {
            let name = segment_reference_name(packed.merged);
            self.access.remove_staged(self.root().join(name)).await?;
            let segments = self.root().join("segments");
            self.access.sync_removals(segments).await?;
            return Ok(Err(full));
        }
        let mut layouts = self.run.layouts.0.borrow_mut();
        let selected = &self.manifest.segments;
        layouts.retain(|key, _| {
            selected
                .iter()
                .any(|reference| layout_key(reference) == *key)
        });
        layouts.insert(layout_key(&packed.merged), packed.layout);
        Ok(Ok(()))
    }
}

/// The best run by segments freed per estimated byte rewritten. A run frees
/// one segment fewer than it holds and must free at least what it rewrites.
fn best_run(estimates: &[u64], capacity: u64) -> Option<Range<usize>> {
    let room = capacity.checked_sub(SEGMENT_HEADER_BYTES as u64)?;
    let mut best: Option<(Range<usize>, u64)> = None;
    for start in 0..estimates.len() {
        let mut bytes = 0_u64;
        for end in start + 1..=estimates.len() {
            bytes = bytes.saturating_add(estimates[end - 1]);
            if bytes > room {
                break;
            }
            let freed = (end - start - 1) as u64;
            if freed == 0 || freed.saturating_mul(capacity) < bytes {
                continue;
            }
            let rewritten = bytes.max(1);
            let better = best.as_ref().is_none_or(|(run, best_bytes)| {
                u128::from(freed) * u128::from(*best_bytes)
                    > (run.len() as u128 - 1) * u128::from(rewritten)
            });
            if better {
                best = Some((start..end, rewritten));
            }
        }
    }
    best.map(|(run, _)| run)
}

fn layout_key(reference: &SegmentReference) -> (u64, u64) {
    (reference.segment_id, reference.file_generation)
}

/// Packed layouts of sealed segments, by segment ID and file generation.
#[derive(Debug, Default)]
pub(super) struct Layouts(std::cell::RefCell<std::collections::BTreeMap<(u64, u64), Layout>>);

impl Layouts {
    fn get(&self, reference: &SegmentReference) -> Option<Layout> {
        self.0.borrow().get(&layout_key(reference)).copied()
    }
}

/// Where and how a pack job writes, captured from the journal so the job
/// borrows none.
#[derive(Debug)]
struct Target {
    access: Access,
    root: PathBuf,
    /// The journal's bounds for file transfers.
    options: SegmentOptions,
    decode: DecodeLimits,
    group_id: GroupId,
    /// Writer generation of the packed segment.
    generation: JournalGeneration,
    /// Of the packed segment, which the whole run must fit.
    capacity: u64,
    limits: PackLimits,
}

impl Target {
    fn grouping(&self) -> Grouping {
        Grouping::new(self.limits, self.decode)
    }
}

/// A captured run of sealed segments to pack, protected from deletion.
#[derive(Debug)]
pub struct PackJob {
    scopes: Vec<GroupScope>,
    /// What earlier jobs measured of these segments.
    known: Vec<Option<Layout>>,
    /// The segment after the run, which may be the active one.
    successor: SegmentReference,
    target: Target,
    leases: Vec<PreparedSegmentLease>,
}

impl PackJob {
    /// Pack segments that an installation staged, for the view it promises.
    pub(super) fn promising(mut self, view: u64) -> Self {
        let scopes = self.scopes.into_iter();
        self.scopes = scopes.map(|scope| scope.promising(view)).collect();
        self
    }
}

/// What a pack job measured, and the packed segment when a run fit.
#[derive(Debug)]
pub struct PackOutcome {
    measured: Vec<(SegmentReference, Layout)>,
    packed: Option<PackedSegments>,
}

impl PackOutcome {
    /// The packed segment to install, if a run of two or more fit.
    pub fn take_packed(&mut self) -> Option<PackedSegments> {
        self.packed.take()
    }
}

/// A written, synchronized packed segment awaiting selection. Its run stays
/// protected from deletion until it is installed or dropped.
#[derive(Debug)]
pub struct PackedSegments {
    group_id: GroupId,
    replaced: Vec<SegmentReference>,
    successor: SegmentReference,
    merged: SegmentReference,
    layout: Layout,
    _leases: Vec<PreparedSegmentLease>,
}

impl PackedSegments {
    /// The sealed segments the packed one replaces, oldest first.
    pub fn replaced(&self) -> &[SegmentReference] {
        &self.replaced
    }

    /// The packed segment's reference.
    pub const fn merged(&self) -> SegmentReference {
        self.merged
    }

    /// The packed segment's retirement proof, from `proofs` of every
    /// segment it replaced, or `None` when one is missing.
    pub fn retirement_proof(&self, proofs: &[RetirementProof]) -> Option<RetirementProof> {
        let mut ends = Vec::new();
        for (index, reference) in self.replaced.iter().enumerate() {
            let next = self.replaced.get(index + 1).unwrap_or(&self.successor);
            let source = sealed_source(self.group_id, reference, next).ok()?;
            let proof = proofs.iter().find(|proof| proof.source == source)?;
            ends.extend_from_slice(&proof.ends);
        }
        ends.sort_unstable_by_key(|(partition, _, _)| *partition);
        ends.dedup_by(|later, kept| {
            let same = later.0 == kept.0;
            if same {
                kept.1 = kept.1.max(later.1);
                kept.2 = kept.2.max(later.2);
            }
            same
        });
        Some(RetirementProof {
            source: sealed_source(self.group_id, &self.merged, &self.successor).ok()?,
            capacity: self.merged.capacity,
            ends,
        })
    }
}
