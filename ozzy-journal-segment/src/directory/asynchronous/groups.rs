//! Lending physical-group reader. Payloads expire before the next bounded read.

use super::{
    DirectoryError, Journal, Limits, OperationEnvelope, SegmentReference, validate_operation,
};
use crate::{
    ChainPosition, CodecError, DecodedGroup, Digest, SEGMENT_HEADER_BYTES, SealedSegment,
    SegmentHeader, WRITE_GROUP_ALIGNMENT, async_files::Access, codec::GroupWalk,
};
use ozzy_io::{Handle, OpenMode, Operation};

#[derive(Debug)]
pub(crate) struct Groups {
    resumed: bool,
    access: Access,
    handle: Handle,
    header: SegmentHeader,
    reference: SegmentReference,
    limits: Limits,
    /// Where the walk must arrive.
    expected: End,
    walk: GroupWalk,
    /// Bytes read from the file; the unread group starts at `start`.
    bytes: Vec<u8>,
    start: usize,
    /// Bytes one read takes beyond the next group, or zero to read each
    /// group alone.
    read_ahead: usize,
    configuration_epoch: u64,
    promised_view: u64,
    /// The walk arrived there, and everything matched.
    ended: bool,
    work: crate::cooperative::Budget,
}

/// Validated end of a segment.
#[derive(Debug, Clone, Copy)]
struct End {
    offset: u64,
    digest: Digest,
    chain: ChainPosition,
    /// Number after the last group. For a sealed segment it is the first one of
    /// the next segment, which can be higher.
    group_number: u64,
}

/// Validated reader state at the end of an active-segment scan. A later scan of
/// the same active segment resumes here and validates only appended groups.
#[derive(Clone)]
pub(crate) struct Resume {
    reference: SegmentReference,
    walk: GroupWalk,
}

/// Validation inputs for one segment's groups, captured from the owner so the
/// scan itself borrows no journal. Deletion protection belongs to the caller.
#[derive(Debug, Clone)]
pub(crate) struct GroupScope {
    access: Access,
    path: std::path::PathBuf,
    reference: SegmentReference,
    expected: End,
    /// `None` for a sealed segment.
    active_header: Option<SegmentHeader>,
    group_id: ozzy_proto::GroupId,
    limits: Limits,
    configuration_epoch: u64,
    promised_view: u64,
}

impl Journal {
    pub(crate) async fn segment_groups(
        &self,
        reference: SegmentReference,
    ) -> Result<Box<Groups>, DirectoryError> {
        self.segment_groups_from(reference, None).await
    }

    /// Resume only within the same active segment and its written prefix;
    /// otherwise scan from the header. `Groups::resumed` reports the choice.
    pub(crate) async fn segment_groups_from(
        &self,
        reference: SegmentReference,
        resume: Option<Resume>,
    ) -> Result<Box<Groups>, DirectoryError> {
        self.group_scope(reference)?.open(resume).await
    }

    /// Capture a selected segment's expected end without file access.
    pub(crate) fn group_scope(
        &self,
        reference: SegmentReference,
    ) -> Result<GroupScope, DirectoryError> {
        self.healthy()?;
        if reference.sealed.is_some() {
            let at = self
                .manifest
                .segments
                .iter()
                .position(|entry| *entry == reference)
                .ok_or(DirectoryError::SegmentMismatch(reference.segment_id))?;
            let next = self
                .manifest
                .segments
                .get(at + 1)
                .ok_or(DirectoryError::SegmentMismatch(reference.segment_id))?;
            return self.sealed_scope(reference, next);
        }
        let position = self.writer.written_position();
        let expected = End {
            offset: position.end_offset(),
            digest: self.writer.state().structural_digest(),
            chain: position.next_chain(),
            group_number: position
                .group_number()
                .checked_add(1)
                .ok_or(CodecError::InvalidGroupNumber)?,
        };
        Ok(self.scope(
            reference,
            expected,
            Some(self.writer.state().header().clone()),
        ))
    }

    /// Capture a sealed segment's expected end before `next`, which need
    /// not be selected yet.
    pub(crate) fn sealed_scope(
        &self,
        reference: SegmentReference,
        next: &SegmentReference,
    ) -> Result<GroupScope, DirectoryError> {
        let sealed = reference
            .sealed
            .ok_or(DirectoryError::SegmentMismatch(reference.segment_id))?;
        let expected = End {
            offset: sealed.valid_bytes,
            digest: sealed.digest,
            chain: next.first_chain,
            group_number: next.first_group_number,
        };
        Ok(self.scope(reference, expected, None))
    }

    fn scope(
        &self,
        reference: SegmentReference,
        expected: End,
        active_header: Option<SegmentHeader>,
    ) -> GroupScope {
        GroupScope {
            access: self.access.clone(),
            path: self.root().join(super::segment_reference_name(reference)),
            reference,
            expected,
            active_header,
            group_id: self.manifest.identity.group_id,
            limits: self.limits,
            configuration_epoch: self.manifest.configuration_epoch,
            promised_view: self.manifest.promised_view,
        }
    }

    pub(crate) fn group_scan_bytes(&self) -> Result<usize, DirectoryError> {
        group_bytes(self.limits)
    }
}

impl GroupScope {
    /// Admit operations up to `view`, which the installation that staged them
    /// promises with its selection.
    pub(super) const fn promising(mut self, view: u64) -> Self {
        self.promised_view = view;
        self
    }

    /// Read the segment from its device, not from the page cache.
    pub(super) fn stored(mut self) -> Self {
        self.access = self.access.stored();
        self
    }

    pub(crate) const fn reference(&self) -> SegmentReference {
        self.reference
    }

    pub(crate) const fn limits(&self) -> Limits {
        self.limits
    }

    /// Open with reads of up to one I/O chunk past the next group.
    pub(crate) async fn open(self, resume: Option<Resume>) -> Result<Box<Groups>, DirectoryError> {
        let read_ahead = self.limits.io.chunk_bytes;
        self.open_reading_ahead(resume, read_ahead).await
    }

    /// Open with reads of up to `read_ahead` bytes past the next group, so a
    /// scan of many small groups takes few large reads.
    pub(crate) async fn open_reading_ahead(
        self,
        resume: Option<Resume>,
        read_ahead: usize,
    ) -> Result<Box<Groups>, DirectoryError> {
        let Self {
            access,
            path,
            reference,
            expected,
            active_header,
            group_id,
            limits,
            configuration_epoch,
            promised_view,
        } = self;
        let handle = access.open(path, OpenMode::Scan, false, false).await?;
        let length = access.length(&handle).await?;
        let bytes = access
            .read_range(&handle, 0, SEGMENT_HEADER_BYTES, limits.io.chunk_bytes)
            .await?;
        let header = crate::decode_segment_header(&bytes)?;
        if active_header.is_some_and(|active| header != active)
            || length > reference.capacity
            || length < expected.offset
            || length > limits.io.max_segment_bytes
            || !reference.matches_header(group_id, &header)
        {
            return Err(DirectoryError::SegmentMismatch(reference.segment_id));
        }
        let resume = resume.filter(|resume| {
            reference.sealed.is_none()
                && resume.reference == reference
                && resume.walk.offset <= expected.offset
        });
        let resumed = resume.is_some();
        let walk = resume.map_or_else(
            || GroupWalk::new(&header, reference.first_group_number, reference.first_chain),
            |resume| resume.walk,
        );
        Ok(Box::new(Groups {
            resumed,
            access,
            handle,
            header,
            reference,
            limits,
            expected,
            walk,
            bytes: Vec::new(),
            start: 0,
            read_ahead,
            configuration_epoch,
            promised_view,
            ended: false,
            work: crate::cooperative::Budget::default(),
        }))
    }
}

fn group_bytes(limits: Limits) -> Result<usize, DirectoryError> {
    limits
        .decode
        .max_entries
        .checked_mul(crate::ENTRY_HEADER_BYTES + 7)
        .and_then(|bytes| bytes.checked_add(limits.decode.max_group_decoded_body_bytes))
        .and_then(|bytes| bytes.checked_add(2 * WRITE_GROUP_ALIGNMENT))
        .ok_or(DirectoryError::RetentionScanBudget)
}

impl Groups {
    pub(crate) fn header(&self) -> &SegmentHeader {
        &self.header
    }

    /// The validated prefix this reader must end at.
    pub(crate) fn boundary(&self) -> SealedSegment {
        SealedSegment {
            valid_bytes: self.expected.offset,
            digest: self.expected.digest,
        }
    }

    /// Whether this reader started after a previously validated prefix.
    pub(crate) const fn resumed(&self) -> bool {
        self.resumed
    }

    /// Validated end state, available once the reader reached its end.
    pub(crate) fn resume(&self) -> Option<Resume> {
        self.ended.then(|| Resume {
            reference: self.reference,
            walk: self.walk.clone(),
        })
    }

    /// Each yielded group has canonical metadata, payload and chain validation.
    /// End authority is checked before returning None; later bytes are unused
    /// capacity.
    pub(crate) async fn next(&mut self) -> Result<Option<DecodedGroup<'_>>, DirectoryError> {
        if self.ended {
            return Ok(None);
        }
        if self.walk.offset == self.expected.offset {
            self.reach_end()?;
            return Ok(None);
        }
        if self.walk.offset > self.expected.offset {
            return Err(DirectoryError::SegmentMismatch(self.reference.segment_id));
        }
        let start = self.walk.next_start(self.limits.decode)?;
        self.read_group().await?;
        let group = crate::decode_group(
            &self.header,
            start,
            &self.bytes[self.start..],
            self.limits.decode,
        )?;
        for operation in &group.operations {
            validate_operation(
                OperationEnvelope {
                    kind: operation.kind,
                    body: &operation.body,
                    op_number: operation.op_number,
                    configuration_epoch: operation.configuration_epoch,
                    original_view: operation.original_view,
                },
                self.limits.operations,
                self.configuration_epoch,
                self.promised_view,
            )?;
            self.work.charge(operation.body.len()).await;
        }
        self.work.charge(group.consumed_bytes()).await;
        self.walk.advance(&group, self.limits.decode)?;
        self.start += group.consumed_bytes();
        Ok(Some(group))
    }

    /// At the expected end, what was read must match the end authority.
    fn reach_end(&mut self) -> Result<(), DirectoryError> {
        if !self.matches_end() {
            return Err(DirectoryError::SegmentMismatch(self.reference.segment_id));
        }
        self.ended = true;
        Ok(())
    }

    /// Whether the digest, chain, and group number read so far are the
    /// expected end authority. A sealed segment's groups may end before its
    /// successor's first: a pack writes fewer groups than the run it
    /// replaced. The sealed digest still binds every group's number.
    fn matches_end(&self) -> bool {
        let groups = if self.reference.sealed.is_some() {
            self.walk.group_number <= self.expected.group_number
        } else {
            self.walk.group_number == self.expected.group_number
        };
        self.walk.digest.finish() == self.expected.digest
            && self.walk.chain == self.expected.chain
            && groups
    }

    /// Hold the whole next group from `start`. Without read-ahead each group
    /// is read alone; with it, one read also takes the groups after it.
    async fn read_group(&mut self) -> Result<(), DirectoryError> {
        let remaining = (self.expected.offset - self.walk.offset) as usize;
        if self.read_ahead == 0 || self.start == self.bytes.len() {
            self.bytes.clear();
            self.start = 0;
        }
        if self.bytes.is_empty() {
            self.read_more(remaining.min(WRITE_GROUP_ALIGNMENT.max(self.read_ahead)))
                .await?;
        }
        let maximum = group_bytes(self.limits)?;
        loop {
            match crate::codec::group_extent(
                &self.header,
                self.walk.group_number,
                self.walk.offset,
                &self.bytes[self.start..],
                self.limits.decode,
            ) {
                Ok(_) => return Ok(()),
                Err(CodecError::Truncated {
                    needed, available, ..
                }) => {
                    let extra = needed
                        .checked_sub(available)
                        .filter(|bytes| *bytes > 0)
                        .ok_or(DirectoryError::RetentionScanBudget)?;
                    if needed > maximum || needed > remaining {
                        return Err(DirectoryError::RetentionScanBudget);
                    }
                    // Keep only the unread bytes, then read past the group.
                    self.bytes.drain(..self.start);
                    self.start = 0;
                    let held = self.bytes.len();
                    self.read_more(extra.max(self.read_ahead).min(remaining - held))
                        .await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Append `length` bytes from the end of what is held.
    async fn read_more(&mut self, length: usize) -> Result<(), DirectoryError> {
        let held = (self.bytes.len() - self.start) as u64;
        self.access
            .read_append(
                &self.handle,
                crate::async_files::Span {
                    offset: self.walk.offset + held,
                    length,
                },
                self.limits.io.chunk_bytes,
                &mut self.bytes,
            )
            .await?;
        Ok(())
    }

    pub(crate) async fn finish(self: Box<Self>) -> Result<(), DirectoryError> {
        if !self.ended || self.walk.offset != self.expected.offset || !self.matches_end() {
            return Err(DirectoryError::SegmentMismatch(self.reference.segment_id));
        }
        self.access
            .done(Operation::Close {
                handle: self.handle,
            })
            .await?;
        Ok(())
    }
}
