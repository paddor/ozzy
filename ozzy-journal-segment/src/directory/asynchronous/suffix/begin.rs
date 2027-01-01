//! Starting a suffix replacement from the selected journal: request checks,
//! the retained prefix, and the first staged segment.

use super::{
    CheckpointRecovery, Gathered, Installer, Journal, Start, State, SuffixRequest,
    active_reference, create_segment,
};
use crate::directory::asynchronous::{active_segment, reserve::Reserve};
use crate::directory::recovery::recovery_marker;
use crate::metadata::position_before;
use crate::room::room;
use crate::suffix::state::Source;
use crate::suffix::{
    OwnedOperation, enforce_limit, retained_image, rewrite_segment_index, streaming,
    validate_common_request,
};
use crate::{
    ChainPosition, Digest, DirectoryError, ENTRY_HEADER_BYTES, GROUP_SEAL_BYTES, LogPosition,
    NoRoom, SegmentReference, SuffixReplacement, SuffixReplacementError as Error,
    SuffixReplacementLimits, SuffixStreamLimits, WRITE_GROUP_ALIGNMENT,
};

/// An installer, or the journal as it was when the device has no room for the
/// first segment and the operations it copies.
type Begun = Result<Installer, NoRoom<Box<Journal>>>;

impl Journal {
    pub(super) fn suffix_source(&self) -> Source<'_> {
        Source {
            manifest: &self.manifest,
            current: self.current,
            header: self.writer.header(),
            written: self.writer.written_position(),
            durable: self.writer.durable_position(),
            healthy: !self.is_faulted(),
            decode: self.limits.decode,
            operations: self.limits.operations,
            max_segments: self.limits.metadata.max_segments,
        }
    }

    /// Keep the exact retained prefix and stage a selected suffix. Copies at
    /// most one bounded source segment; older sealed predecessors stay shared.
    pub async fn begin_suffix_replacement(
        mut self,
        request: SuffixRequest,
    ) -> Result<Begun, Error> {
        let SuffixRequest {
            replacement,
            limits,
            ..
        } = request;
        streaming::validate_stream_request(&self.suffix_source(), &request)?;
        self.validate_authority_files().await?;
        let index = rewrite_segment_index(&self.manifest, replacement.retained)?;
        let reference = self.manifest.segments[index];
        if reference.capacity > limits.max_source_segment_bytes {
            return Err(Error::InvalidLimits);
        }
        let image = self.segment_image(reference).await?;
        let retained = retained_image(
            &self.suffix_source(),
            reference,
            replacement.retained,
            SuffixReplacementLimits {
                max_operations: usize::try_from(reference.capacity / ENTRY_HEADER_BYTES as u64)
                    .map_err(|_| Error::LengthOverflow)?,
                max_body_bytes: self.limits.decode.max_segment_decoded_body_bytes,
                max_segment_bytes: limits.max_source_segment_bytes,
            },
            &image,
        )?;
        drop(image);
        let origin = Origin {
            index,
            source: reference,
            retained: &retained,
            checkpoint: None,
            reserve: Reserve::NONE,
        };
        Box::pin(Installer::start(self, &request, origin)).await
    }

    /// Replace an unfinished nonvoting store from genesis under fresh external
    /// authority. Final selection leaves its marker intact. Private replay and
    /// configuration publication remain separate required gates.
    pub async fn begin_recovery_replacement(
        self,
        configuration: &[u8],
        request: SuffixRequest,
    ) -> Result<Begun, Error> {
        Installer::begin_anchored(self, configuration, &request, None).await
    }

    /// Replace the whole log by an externally authorized checkpoint and the
    /// retained operations after its original predecessor.
    ///
    /// A nonvoting target stays nonvoting until checkpoint state, complete
    /// retained chain and accepted suffix are privately validated. An intact
    /// voter keeps its configuration, and with it its vote: its own commit
    /// must end before the predecessor, so that its source cannot continue
    /// its log, and its views must not fall. The old log stays selected until
    /// the checkpoint and the suffix replace it in one step. Refused while a
    /// cleanup capture lives, which could remove the new checkpoint.
    pub async fn begin_checkpoint_replacement(
        self,
        configuration: &[u8],
        request: SuffixRequest,
        anchor: CheckpointRecovery,
    ) -> Result<Begun, Error> {
        self.require_no_cleanup()?;
        anchor.validate(request.replacement.committed)?;
        Installer::begin_anchored(self, configuration, &request, Some(anchor)).await
    }
}

impl CheckpointRecovery {
    /// The predecessor, the checkpoint, and `committed` follow each other in
    /// one history.
    fn validate(&self, committed: LogPosition) -> Result<(), Error> {
        let follows = |earlier: LogPosition, later: LogPosition| {
            earlier.op_number < later.op_number || earlier == later
        };
        for position in [self.predecessor, self.position] {
            position.validate().map_err(DirectoryError::from)?;
        }
        if self.position.op_number == 0
            || !follows(self.predecessor, self.position)
            || !follows(self.position, committed)
        {
            return Err(Error::ProtectedCommitMismatch);
        }
        Ok(())
    }
}

/// Where staging starts: at the first chain of `source`, whose own staged
/// segment replaces the selection from `index` on.
struct Origin<'a> {
    index: usize,
    source: SegmentReference,
    /// Operations of the source segment to copy first.
    retained: &'a [OwnedOperation],
    checkpoint: Option<CheckpointRecovery>,
    reserve: Reserve,
}

impl Installer {
    /// Start replacing the whole log. The staged one starts after the
    /// checkpoint's predecessor, or at genesis without a checkpoint.
    async fn begin_anchored(
        mut journal: Journal,
        configuration: &[u8],
        request: &SuffixRequest,
        checkpoint: Option<CheckpointRecovery>,
    ) -> Result<Begun, Error> {
        let SuffixRequest {
            replacement,
            limits,
            ..
        } = *request;
        validate_common_request(
            &journal.suffix_source(),
            replacement,
            SuffixReplacementLimits {
                max_operations: limits.max_group_operations,
                max_body_bytes: limits.max_group_body_bytes,
                max_segment_bytes: limits.max_staged_bytes,
            },
        )?;
        let predecessor = checkpoint.map_or(LogPosition::GENESIS, |anchor| anchor.predecessor);
        check_replaced(&journal, configuration, replacement, checkpoint)?;
        streaming::validate_stream_limits(&journal.suffix_source(), request)?;
        journal.validate_authority_files().await?;
        let origin = Origin {
            index: 0,
            source: SegmentReference {
                first_group_number: 1,
                first_chain: predecessor.following_chain()?,
                ..journal.manifest.segments[0]
            },
            retained: &[],
            checkpoint,
            reserve: Reserve::of(&journal.limits),
        };
        Box::pin(Self::start(journal, request, origin)).await
    }

    /// Create the first staged segment after the kept ones and copy the
    /// retained operations into it. Without room for that the attempt is
    /// aborted, and the journal comes back as it was.
    async fn start(
        journal: Journal,
        request: &SuffixRequest,
        origin: Origin<'_>,
    ) -> Result<Begun, Error> {
        let SuffixRequest {
            replacement,
            limits,
            ..
        } = *request;
        let Origin {
            index,
            source,
            retained,
            checkpoint,
            reserve,
        } = origin;
        enforce_limit("selected manifest segments", index + 1, limits.max_segments)?;
        if replacement.segment_capacity > journal.limits.io.max_segment_bytes {
            return Err(Error::InvalidLimits);
        }
        let mut segments = reserved(limits.max_segments)?;
        segments.extend_from_slice(&journal.manifest.segments[..index]);
        let start = Start::of(&journal.manifest.segments, segments.last(), source)?;
        let body_digests = reserved(limits.max_group_operations)?;
        let encoded = group_reserve(limits)?;
        let mut writer = match room(create_segment(&journal, request, start, reserve).await)? {
            Ok(writer) => writer,
            Err(full) => return Ok(Err(full.leaving(Box::new(journal)))),
        };
        writer.reserve_encode_buffer(encoded)?;
        segments.push(active_reference(&writer, start));
        let mut installer = Self {
            checkpoint_position: checkpoint.map(|anchor| anchor.position),
            checkpoint_seen: checkpoint.is_some_and(|anchor| anchor.predecessor == anchor.position),
            journal,
            request: *request,
            writer,
            segments,
            body_digests,
            gathered: Gathered::default(),
            staged_bytes: replacement.segment_capacity,
            committed_seen: replacement.committed == position_before(start.first_chain)?,
            reserve,
            state: State::Staging,
            unselected: None,
        };
        if let Err(full) = installer.copy_retained(retained).await? {
            let journal = installer.abort().await?;
            return Ok(Err(full.leaving(Box::new(journal))));
        }
        if !retained.is_empty() || source.first_chain == ChainPosition::GENESIS {
            debug_assert_eq!(
                position_before(installer.staged_end())?,
                replacement.retained
            );
        }
        Ok(Ok(installer))
    }
}

/// Whether the stored configuration lets `replacement` drop the whole log of
/// `journal`: that of an unfinished recovery, which holds nothing yet, or
/// that of an intact voter a checkpoint takes past its own commit.
fn check_replaced(
    journal: &Journal,
    configuration: &[u8],
    replacement: SuffixReplacement,
    checkpoint: Option<CheckpointRecovery>,
) -> Result<(), Error> {
    let marker = recovery_marker(configuration)?;
    let stored = journal.configuration.as_deref();
    let manifest = &journal.manifest;
    let replaceable = if stored == Some(marker.as_slice()) {
        replacement.protected_committed == LogPosition::GENESIS
            && manifest.checkpoint.is_none()
            && manifest.segments[0].first_chain == ChainPosition::GENESIS
    } else if let Some(anchor) = checkpoint
        && stored == Some(configuration)
    {
        if replacement.promised_view < manifest.promised_view {
            return Err(Error::InvalidView);
        }
        replacement.protected_committed == manifest.committed
            && manifest.committed.op_number < anchor.predecessor.op_number
    } else {
        return Err(DirectoryError::ConfigurationMismatch.into());
    };
    if !replaceable || replacement.retained != replacement.protected_committed {
        return Err(Error::ProtectedCommitMismatch);
    }
    if replacement.promised_view != replacement.last_normal_view {
        return Err(Error::InvalidView);
    }
    Ok(())
}

impl Start {
    /// Where the first staged segment starts: after the newest id `selected`
    /// holds, linked to the retained `predecessor`, if any.
    fn of(
        selected: &[SegmentReference],
        predecessor: Option<&SegmentReference>,
        source: SegmentReference,
    ) -> Result<Self, Error> {
        let (predecessor, predecessor_digest) =
            predecessor.map_or((None, Digest::ZERO), |segment| {
                (
                    Some(segment.segment_id),
                    source.first_chain.previous_digest(),
                )
            });
        Ok(Self {
            after: active_segment(selected)?.segment_id,
            predecessor,
            predecessor_digest,
            first_group: source.first_group_number,
            first_chain: source.first_chain,
        })
    }
}

fn reserved<T>(count: usize) -> Result<Vec<T>, Error> {
    let mut items = Vec::new();
    items
        .try_reserve_exact(count)
        .map_err(|_| Error::Allocation)?;
    Ok(items)
}

/// Encode buffer bytes that hold one largest staged group.
fn group_reserve(limits: SuffixStreamLimits) -> Result<usize, Error> {
    limits
        .max_group_operations
        .checked_mul(ENTRY_HEADER_BYTES + 7)
        .and_then(|overhead| overhead.checked_add(limits.max_group_body_bytes))
        .and_then(|bytes| bytes.checked_add(GROUP_SEAL_BYTES + WRITE_GROUP_ALIGNMENT))
        .ok_or(Error::LengthOverflow)
}
