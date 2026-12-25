//! Selected-history staging and activation on the owning application shard.

use super::{AppendBuffer, GroupJournal, JournalError, JournalOwner, OwnedJournal, prefix};
use crate::replica_journal::{
    InstallationConfig, InstalledChunk, InstalledJournal,
    authority::{position, successor},
};
use ozzy_journal::operation::{CanonicalOperation, canonical_body_digest};
use ozzy_journal_segment::{
    NoRoom, SegmentReference, SuffixInstaller, SuffixReplacement, SuffixRequest, SuffixStreamLimits,
};
use ozzy_replication::{InstallTicket, PreparedOperation, driver::ActivationTicket};

/// Stage `operations` in physical groups within the stream's count and body
/// bounds. An operation larger than one group's body bound is refused.
/// Without room only an abort of `staging` is left.
pub(super) async fn stage_chunks(
    staging: &mut SuffixInstaller,
    limits: SuffixStreamLimits,
    operations: &[CanonicalOperation<'_>],
) -> Result<Result<(), NoRoom>, JournalError> {
    let mut first = 0;
    let mut bytes = 0;
    for (index, operation) in operations.iter().enumerate() {
        if operation.body.len() > limits.max_group_body_bytes {
            return Err(JournalError::AppendCapacity);
        }
        if index - first == limits.max_group_operations
            || bytes > limits.max_group_body_bytes - operation.body.len()
        {
            if let Err(full) = staging.append_chunk(&operations[first..index]).await? {
                return Ok(Err(full));
            }
            first = index;
            bytes = 0;
        }
        bytes += operation.body.len();
    }
    Ok(staging.append_chunk(&operations[first..]).await?)
}

/// How an installation holds the journal until it finishes.
#[derive(Debug)]
enum Staging {
    /// The selection follows staged segments.
    Segments(Box<SuffixInstaller>),
    /// The selection ends at the copy's own end: its segments stay.
    Kept(Box<(GroupJournal, SuffixRequest)>),
}

#[derive(Debug)]
pub(super) struct PendingInstallation {
    pub(super) ticket: InstallTicket,
    staging: Staging,
    limits: SuffixStreamLimits,
    /// The old selection, to forget summaries of segments it replaces.
    selected: Vec<SegmentReference>,
}

impl PendingInstallation {
    /// Remove what is staged and give the journal back as it was.
    pub(super) async fn give_up(self) -> Result<GroupJournal, JournalError> {
        Ok(match self.staging {
            Staging::Segments(staging) => staging.abort().await?,
            Staging::Kept(kept) => kept.0,
        })
    }
}

impl OwnedJournal {
    /// Stage a selected replacement after this writer's exact durable promise.
    /// The old selection and its protected prefix remain intact until finish.
    /// Cancellation fences this owner, even if a backend job later succeeds.
    pub async fn begin_installation(
        &mut self,
        ticket: InstallTicket,
        config: InstallationConfig,
    ) -> Result<InstallTicket, JournalError> {
        self.healthy()?;
        self.configuration.replicated()?;
        self.writeback.require_idle()?;
        self.faulted = true;
        let journal = self.journal.ready()?;
        let manifest = journal.manifest();
        if self.images.is_some()
            || self.selected.is_some()
            || ticket.scope() != self.scope
            || ticket.scope().view != manifest.promised_view
            || ticket.previous_generation() != journal.writer().durable_position().generation()
            || ticket.generation() == ticket.previous_generation()
            || ticket.protected_committed() != prefix(manifest.committed)
        {
            return Err(JournalError::InstallationMismatch);
        }
        let limits = config.stream_limits(&self.limits, self.arenas.pool().limits())?;
        let selected = manifest.segments.clone();
        if ticket.source().voter == manifest.identity.replica_node_id
            && self.history.source() != Some(ticket.source())
        {
            return Err(JournalError::HistorySourceMismatch);
        }
        let replacement = SuffixReplacement {
            expected_current: journal.current(),
            protected_committed: position(ticket.protected_committed()),
            retained: position(ticket.retained()),
            promised_view: ticket.scope().view,
            last_normal_view: ticket.scope().view,
            committed: position(ticket.committed()),
            writer_generation: ticket.generation(),
            segment_capacity: config.segment_capacity,
            body_encoding: config.body_encoding,
        };
        let request = SuffixRequest {
            replacement,
            accepted: position(ticket.accepted()),
            limits,
        };
        let kept = journal.keeps_suffix(&request)?;
        let journal = self.journal.take_ready()?;
        let staging = if kept {
            Staging::Kept(Box::new((journal, request)))
        } else {
            // A staged segment may take the spare's file.
            self.space.spare.changed();
            Staging::Segments(Box::new(journal.begin_suffix_replacement(request).await??))
        };
        self.journal = JournalOwner::Installing(Box::new(PendingInstallation {
            ticket,
            staging,
            limits,
            selected,
        }));
        self.faulted = false;
        Ok(ticket)
    }

    /// Validate and stage a bounded canonical chunk. The result is not a vote,
    /// durable installation, or application completion. Reuse its leased arena.
    pub async fn install_chunk(
        &mut self,
        ticket: InstallTicket,
        mut buffer: AppendBuffer,
    ) -> Result<InstalledChunk, JournalError> {
        self.healthy()?;
        self.faulted = true;
        let installing = self.journal.installing_mut()?;
        if installing.ticket != ticket || buffer.is_empty() || !self.arenas.pool().owns(&buffer) {
            return Err(JournalError::InstallationMismatch);
        }
        // Bounded descriptors only. Payloads stay in the existing arena and file
        // jobs retain their backing independently of this future's observation.
        let mut prepared = std::mem::take(&mut buffer.prepared);
        prepared.clear();
        let operations: Vec<_> = buffer.operations().collect();
        // A rejoining copy restages operations of the view itself, and so
        // does a backup that installs a resumed primary's log.
        let view = ticket.scope().view;
        if operations.iter().any(|operation| {
            operation.original_view > view
                || (operation.original_view == view && !ticket.admits_view_tail())
        }) {
            return Err(JournalError::InstallationMismatch);
        }
        // A kept log already holds these operations: the selection ends at
        // its own end, digest included.
        if let Staging::Segments(staging) = &mut installing.staging {
            stage_chunks(staging, installing.limits, &operations).await??;
        }
        for operation in &operations {
            prepared.push(PreparedOperation::from_verified(
                operation,
                canonical_body_digest(operation.body),
            ));
        }
        let end = prepared
            .last()
            .ok_or(JournalError::InstallationMismatch)?
            .prefix();
        drop(operations);
        buffer.prepared = prepared;
        self.faulted = false;
        Ok(InstalledChunk {
            ticket,
            end,
            buffer,
        })
    }

    /// Remove this healthy unpublished attempt without changing old authority.
    /// Exact ticket matching prevents a stale abandonment from aborting another.
    pub async fn abort_installation(
        &mut self,
        ticket: InstallTicket,
    ) -> Result<InstallTicket, JournalError> {
        self.healthy()?;
        self.faulted = true;
        if self.journal.installing_mut()?.ticket != ticket {
            return Err(JournalError::InstallationMismatch);
        }
        self.journal.give_up().await?;
        self.faulted = false;
        Ok(ticket)
    }

    /// Publish selected bytes and rebuild canonical state privately. The existing
    /// replica driver must still establish new-view agreement before activation.
    pub async fn finish_installation(
        &mut self,
        ticket: InstallTicket,
    ) -> Result<InstalledJournal, JournalError> {
        self.healthy()?;
        self.faulted = true;
        if self.journal.installing_mut()?.ticket != ticket {
            return Err(JournalError::InstallationMismatch);
        }
        let pending = self.journal.take_installing()?;
        let mut journal = match pending.staging {
            Staging::Segments(staging) => Box::pin(staging.finish()).await??,
            Staging::Kept(kept) => Box::pin(kept.0.keep_suffix(kept.1)).await?,
        };
        // Staging may have packed kept segments into new files under their
        // IDs, so cached summaries hold only for unchanged references.
        let segments = &journal.manifest().segments;
        self.retention.retain_segments(|id| {
            let find = |list: &[SegmentReference]| {
                list.iter()
                    .find(|reference| reference.segment_id == id)
                    .copied()
            };
            find(&pending.selected).is_some_and(|old| find(segments) == Some(old))
        });
        // Installation keeps the applied prefix, so replay starts from its
        // state instead of the checkpoint.
        let base = self
            .committed_base
            .take()
            .filter(|state| state.revision() == self.applied.op.0);
        let candidate = match base {
            Some(base) => {
                journal
                    .recover_canonical_candidate_after(self.recovery, position(self.applied), base)
                    .await?
            }
            None => journal.recover_canonical_candidate(self.recovery).await?,
        };
        if candidate.accepted_position() != position(ticket.accepted())
            || candidate.committed_images().committed().revision() != ticket.committed().op.0
        {
            return Err(JournalError::InstallationMismatch);
        }
        self.applied = ticket.committed();
        let committed = candidate.committed_images().committed();
        let ends = committed
            .partitions()
            .map(|(partition, state)| (partition, state.next_offset))
            .collect();
        self.installed_ends = Some((ticket.scope().view, ends));
        self.selected = Some(candidate);
        self.journal = JournalOwner::Ready(Box::new(journal));
        self.faulted = false;
        Ok(InstalledJournal {
            ticket,
            applied: self.applied,
        })
    }

    /// The next offset of `partition` at the commit point `view` was
    /// installed with. `None` when this journal did not install `view`, as
    /// in a bootstrap view.
    pub fn installed_end(
        &self,
        view: u64,
        partition: ozzy_proto::PartitionIncarnation,
    ) -> Option<ozzy_proto::Offset> {
        let (installed, ends) = self.installed_ends.as_ref()?;
        (*installed == view)
            .then(|| ends.iter().find(|(known, _)| *known == partition))
            .flatten()
            .map(|&(_, end)| end)
    }

    /// Publish the whole-tail commit before exposing its canonical state. Recheck
    /// returned evidence with the driver; I/O completion alone grants no role.
    pub async fn activate_installed(
        &mut self,
        ticket: ActivationTicket,
    ) -> Result<ActivationTicket, JournalError> {
        self.healthy()?;
        self.faulted = true;
        let journal = self.journal.ready()?;
        let manifest = journal.manifest();
        let candidate = self
            .selected
            .as_ref()
            .ok_or(JournalError::InstallationMismatch)?;
        if ticket.local() != manifest.identity.replica_node_id
            || ticket.scope() != self.scope
            || ticket.scope().view != manifest.last_normal_view
            || ticket.scope().view != manifest.promised_view
            || ticket.generation() != journal.writer().durable_position().generation()
            || ticket.through() != prefix(candidate.accepted_position())
            || ticket.applied() != self.applied
        {
            return Err(JournalError::InstallationMismatch);
        }
        let mut next = successor(manifest).ok_or(JournalError::InstallationMismatch)?;
        next.accepted = position(ticket.through());
        next.committed = next.accepted;
        self.journal.ready_mut()?.install_metadata(next).await?;
        let candidate = self
            .selected
            .take()
            .ok_or(JournalError::InstallationMismatch)?;
        self.indexing.reset();
        self.reader = Some(
            ozzy_journal_segment::JournalPartitionIndex::open(
                self.journal.ready()?,
                self.read_limits,
            )
            .await?,
        );
        self.retention.abandon();
        self.images = Some(candidate.activate(self.journal.ready()?)?);
        self.committed_base = None;
        self.applied = ticket.through();
        self.pending.clear();
        self.restore_dedup().await?;
        self.restore_held().await?;
        self.faulted = false;
        Ok(ticket)
    }
}
