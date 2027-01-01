//! Selected-history staging and activation on the owning application shard.

mod staging;

use super::lacked::Lacked;
use super::receiving_checkpoint::{ImageLimits, ReceivingCheckpoint, TransferMemory};
use super::served::{self, Selected, Serving, Standing, Stopped};
use super::tail::Tail;
use super::{AppendBuffer, GroupJournal, JournalError, JournalOwner, OwnedJournal, prefix};
use crate::replica_journal::{
    CheckpointProgress, InstallationConfig, InstalledChunk, InstalledJournal,
    authority::{position, successor},
};
use ozzy_core::state::CanonicalState;
use ozzy_journal::operation::{CanonicalOperation, canonical_body_digest};
use ozzy_journal_segment::{
    CanonicalRecoveryLimits, JournalPartitionIndex, NoRoom, SegmentReference, SuffixInstaller,
    SuffixReplacement, SuffixRequest, SuffixStreamLimits,
};
use ozzy_proto::{Offset, PartitionIncarnation};
use ozzy_replication::{InstallTicket, Prefix, PreparedOperation, driver::ActivationTicket};
use staging::{Means, Staged, Staging};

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

#[derive(Debug)]
pub(super) struct PendingInstallation {
    ticket: InstallTicket,
    staging: Staging,
    limits: SuffixStreamLimits,
    /// The old selection, to forget summaries of segments it replaces.
    selected: Vec<SegmentReference>,
}

impl PendingInstallation {
    /// Begin what `ticket` installs in place of the log that `journal`
    /// selects.
    async fn begin(
        journal: GroupJournal,
        request: &SuffixRequest,
        ticket: &InstallTicket,
        means: Means,
    ) -> Result<Staged<Self>, JournalError> {
        let selected = journal.manifest().segments.clone();
        let begun = Box::pin(Staging::begin(journal, request, ticket, means));
        Ok(begun.await?.map(|staging| Self {
            ticket: *ticket,
            staging,
            limits: request.limits,
            selected,
        }))
    }

    /// The journal if its segments stay and nothing is staged.
    pub(super) fn kept(&self) -> Option<&GroupJournal> {
        self.staging.kept()
    }

    pub(super) async fn give_up(self) -> Result<GroupJournal, JournalError> {
        self.staging.give_up().await
    }

    /// The checkpoint `ticket` installs, if it takes `bytes` at `offset` now.
    fn admit_range(
        &mut self,
        ticket: &InstallTicket,
        offset: u64,
        bytes: &[u8],
    ) -> Result<&mut ReceivingCheckpoint, JournalError> {
        match &mut self.staging {
            Staging::Whole(whole) if self.ticket == *ticket => {
                whole.1.admit(offset, bytes)?;
                Ok(&mut whole.1)
            }
            _ => Err(JournalError::InstallationMismatch),
        }
    }
}

/// The view last installed and each partition's next offset at its commit
/// point.
#[derive(Debug)]
pub(in crate::replica_journal) struct InstalledEnds {
    view: u64,
    partitions: Vec<(PartitionIncarnation, Offset)>,
}

impl InstalledEnds {
    /// The ends in `committed`, the state that `view` was installed with.
    fn of(view: u64, committed: &ozzy_core::state::CanonicalState) -> Self {
        let partitions = committed.partitions();
        Self {
            view,
            partitions: partitions
                .map(|(partition, state)| (partition, state.next_offset))
                .collect(),
        }
    }

    /// The next offset of `partition` at the commit point `view` was
    /// installed with. `None` when another view was installed last.
    pub(in crate::replica_journal) fn end(
        &self,
        view: u64,
        partition: PartitionIncarnation,
    ) -> Option<Offset> {
        let mut known = self.partitions.iter().filter(|_| self.view == view);
        known
            .find(|(known, _)| *known == partition)
            .map(|&(_, end)| end)
    }
}

/// Whether `ticket` replaces exactly what `journal` selects.
fn replaces(ticket: &InstallTicket, journal: &GroupJournal) -> bool {
    let manifest = journal.manifest();
    let committed = prefix(manifest.committed);
    let protected = ticket.protected_committed();
    // A running copy knows of commits before its manifest does.
    let ahead = ticket.anchor().is_some() && committed.op < protected.op;
    (committed == protected || ahead)
        && ticket.scope().view == manifest.promised_view
        && ticket.previous_generation() == journal.writer().durable_position().generation()
        && ticket.generation() != ticket.previous_generation()
}

/// The replacement of what `journal` selects by what `ticket` installs.
fn suffix_request(
    ticket: &InstallTicket,
    config: InstallationConfig,
    journal: &GroupJournal,
    limits: SuffixStreamLimits,
) -> SuffixRequest {
    let committed = journal.manifest().committed;
    let retained = match ticket.anchor() {
        Some(_) => committed,
        None => position(ticket.retained()),
    };
    SuffixRequest {
        replacement: SuffixReplacement {
            expected_current: journal.current(),
            protected_committed: committed,
            retained,
            promised_view: ticket.scope().view,
            last_normal_view: ticket.scope().view,
            committed: position(ticket.committed()),
            writer_generation: ticket.generation(),
            segment_capacity: config.segment_capacity,
        },
        accepted: position(ticket.accepted()),
        limits,
    }
}

/// Read and validate the log that `journal` selects now: the operations after
/// `applied` if `base` is the state through it, or all after the checkpoint.
async fn read_selected(
    journal: &mut GroupJournal,
    limits: CanonicalRecoveryLimits,
    applied: Prefix,
    base: Option<CanonicalState>,
) -> Result<Selected, JournalError> {
    let candidate = match base {
        Some(base) => {
            let applied = position(applied);
            journal
                .recover_canonical_candidate_after(limits, applied, base)
                .await?
        }
        None => journal.recover_canonical_candidate(limits).await?,
    };
    Ok(Selected::Read(Box::new(candidate)))
}

impl OwnedJournal {
    /// Stage a selected replacement after this writer's exact durable promise.
    /// The old selection and its protected prefix remain intact until finish.
    /// Cancellation fences this owner, even if a backend job later succeeds.
    ///
    /// With [`NoRoom`] nothing is staged, and the same or another ticket may
    /// begin later.
    ///
    /// A ticket with an anchor replaces the whole log within its view, so it
    /// needs no promise. It also replaces an installation that is under way,
    /// and a running copy stops with it. It can also be refused with
    /// [`JournalError::WouldBlock`] while a cleanup runs or memory is short.
    /// A running copy that is refused still has all it served with.
    pub async fn begin_installation(
        &mut self,
        ticket: InstallTicket,
        config: InstallationConfig,
    ) -> Result<Result<InstallTicket, NoRoom>, JournalError> {
        self.healthy()?;
        self.configuration.replicated()?;
        self.writeback.require_idle()?;
        let anchored = ticket.anchor().is_some();
        let mut memory = None;
        if anchored {
            self.faulted = true;
            self.journal.give_up().await?;
            self.faulted = false;
            // A cleanup could remove what the installation writes.
            if self.retention.cleaning() {
                return Err(JournalError::WouldBlock);
            }
            let root = self.journal.ready()?.root();
            memory = Some(TransferMemory::take(self.arenas.memory(), root)?);
        }
        self.faulted = true;
        let journal = self.journal.ready()?;
        // A promise stopped the copy that installs another view.
        let stopped = matches!(self.standing, Standing::Stopped(_));
        if !(stopped || anchored) || ticket.scope() != self.scope || !replaces(&ticket, journal) {
            return Err(JournalError::InstallationMismatch);
        }
        let manifest = journal.manifest();
        if ticket.source().voter == manifest.identity.replica_node_id
            && self.history.source() != Some(ticket.source())
        {
            return Err(JournalError::HistorySourceMismatch);
        }
        if anchored {
            let room = Lacked::check(self.space.lacked, ticket.anchor(), journal);
            if let Err(full) = room.await? {
                self.faulted = false;
                return Ok(Err(full));
            }
        }
        let limits = config.stream_limits(&self.limits, self.arenas.pool().limits())?;
        let request = suffix_request(&ticket, config, journal, limits);
        let means = Means::of(self, memory);
        let journal = self.journal.take_ready()?;
        let begun = PendingInstallation::begin(journal, &request, &ticket, means);
        let begun = Box::pin(begun).await?;
        // A staged segment or a leftover may have taken the spare's file.
        if !matches!(&begun, Ok(pending) if pending.kept().is_some()) {
            self.space.spare.changed();
        }
        let begun = match begun {
            Ok(pending) => {
                if anchored {
                    served::leave(self);
                }
                self.journal = JournalOwner::Installing(Box::new(pending));
                Ok(ticket)
            }
            Err(full) => Err(self.journal.go_on(full)),
        };
        self.faulted = false;
        Ok(begun)
    }

    /// Write the exact next range of the checkpoint that `ticket` installs,
    /// and validate it into private state. Ranges and chunks may come in any
    /// order. `WouldBlock`, for lack of memory, takes nothing: bring the
    /// range again. `UnfitCheckpoint` takes nothing either: this copy cannot
    /// take the image, so abort. Without room the installation is given up.
    pub async fn install_range(
        &mut self,
        ticket: InstallTicket,
        offset: u64,
        bytes: &[u8],
    ) -> Result<Result<CheckpointProgress, NoRoom>, JournalError> {
        self.healthy()?;
        let admitted = self
            .journal
            .installing_mut()
            .and_then(|installing| installing.admit_range(&ticket, offset, bytes));
        self.faulted = !matches!(
            admitted,
            Err(JournalError::WouldBlock | JournalError::UnfitCheckpoint(_))
        );
        let received = admitted?.receive(bytes).await?;
        if received.is_err() {
            self.journal.give_up().await?;
        }
        self.faulted = false;
        Ok(received)
    }

    /// Validate and stage a bounded canonical chunk. The result is not a vote,
    /// durable installation, or application completion. Reuse its leased arena.
    /// Without room the installation is given up, and the arena comes back.
    pub async fn install_chunk(
        &mut self,
        ticket: InstallTicket,
        mut buffer: AppendBuffer,
    ) -> Result<Result<InstalledChunk, NoRoom<AppendBuffer>>, JournalError> {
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
        if let Some(segments) = installing.staging.segments_mut()
            && let Err(full) = stage_chunks(segments, installing.limits, &operations).await?
        {
            if ticket.anchor().is_some() {
                let segment = self.limits.io.max_segment_bytes;
                let lacked = Lacked::segment(ticket.anchor(), segments, &full, segment);
                self.space.lacked = lacked.or(self.space.lacked);
            }
            self.journal.give_up().await?;
            self.faulted = false;
            drop(operations);
            buffer.prepared = prepared;
            return Ok(Err(NoRoom {
                error: full.error,
                left: buffer,
            }));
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
        Ok(Ok(InstalledChunk {
            ticket,
            end,
            buffer,
        }))
    }

    /// Remove this healthy unpublished attempt without changing old authority.
    /// Exact ticket matching prevents a stale abandonment from aborting another.
    /// It needs no room. An installation of a checkpoint that was already
    /// given up for lack of room is no mismatch.
    pub async fn abort_installation(
        &mut self,
        ticket: InstallTicket,
    ) -> Result<InstallTicket, JournalError> {
        self.healthy()?;
        self.faulted = true;
        let unpublished = match &self.journal {
            JournalOwner::Installing(installing) => installing.ticket == ticket,
            JournalOwner::Ready(journal) => {
                ticket.anchor().is_some()
                    && ticket.scope() == self.scope
                    && ticket.previous_generation()
                        == journal.writer().durable_position().generation()
            }
            _ => false,
        };
        if !unpublished {
            return Err(JournalError::InstallationMismatch);
        }
        self.journal.give_up().await?;
        self.faulted = false;
        Ok(ticket)
    }

    /// Publish selected bytes and rebuild canonical state privately. The existing
    /// replica driver must still establish new-view agreement before activation.
    /// Without room to publish it the installation is given up.
    pub async fn finish_installation(
        &mut self,
        ticket: InstallTicket,
    ) -> Result<Result<InstalledJournal, NoRoom>, JournalError> {
        self.healthy()?;
        self.faulted = true;
        if self.journal.installing_mut()?.ticket != ticket {
            return Err(JournalError::InstallationMismatch);
        }
        let pending = self.journal.take_installing()?;
        let lacked = pending.staging.lacks_if_unpublished(&ticket);
        let replaced = pending.kept().is_none();
        let mut journal = match Box::pin(pending.staging.publish(self.recovery.index)).await? {
            Ok(journal) => journal,
            Err(full) => {
                self.space.lacked = lacked.or(self.space.lacked);
                let full = self.journal.go_on(full);
                self.faulted = false;
                return Ok(Err(full));
            }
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
        // Nobody elects from the log that a checkpoint replaced. It would
        // keep its files until the next election.
        let released = ticket.anchor().and_then(|_| self.history.release());
        let Standing::Stopped(stopped) = std::mem::take(&mut self.standing) else {
            return Err(JournalError::InstallationMismatch);
        };
        let mut selected = match stopped {
            Stopped::Served(served) if !replaced => {
                self.indexing.rebind(&journal);
                served.select(&journal, ticket.accepted())?
            }
            stopped => {
                self.indexing.reset();
                // Any other installation keeps the applied prefix, so replay
                // starts from its state instead of the checkpoint.
                let base = stopped.committed(self.tail.applied());
                let base = base.filter(|_| ticket.anchor().is_none());
                read_selected(&mut journal, self.recovery, self.tail.applied(), base).await?
            }
        };
        if selected.accepted() != ticket.accepted() {
            return Err(JournalError::InstallationMismatch);
        }
        selected.commit_through(ticket.committed())?;
        self.tail = Tail::applied_through(ticket.committed());
        self.installed_ends = Some(InstalledEnds::of(ticket.scope().view, selected.committed()));
        self.standing = Standing::Selected(selected);
        self.journal = JournalOwner::Ready(Box::new(journal));
        self.faulted = false;
        Ok(Ok(InstalledJournal {
            ticket,
            applied: self.tail.applied(),
            released,
            replaced,
        }))
    }

    /// Publish the whole-tail commit before exposing its canonical state. Recheck
    /// returned evidence with the driver; I/O completion alone grants no role.
    /// [`JournalError::NoRoom`] changed nothing: try it again later.
    pub async fn activate_installed(
        &mut self,
        ticket: ActivationTicket,
    ) -> Result<ActivationTicket, JournalError> {
        self.healthy()?;
        self.faulted = true;
        let journal = self.journal.ready()?;
        let manifest = journal.manifest();
        let selected = self
            .standing
            .selected()
            .ok_or(JournalError::InstallationMismatch)?;
        if ticket.local() != manifest.identity.replica_node_id
            || ticket.scope() != self.scope
            || ticket.scope().view != manifest.last_normal_view
            || ticket.scope().view != manifest.promised_view
            || ticket.generation() != journal.writer().durable_position().generation()
            || ticket.through() != selected.accepted()
            || ticket.applied() != self.tail.applied()
        {
            return Err(JournalError::InstallationMismatch);
        }
        let through = position(ticket.through());
        // A view that had nothing left to confirm was installed with this.
        if (manifest.accepted, manifest.committed) != (through, through) {
            let mut next = successor(manifest).ok_or(JournalError::InstallationMismatch)?;
            next.accepted = through;
            next.committed = through;
            let journal = self.journal.ready_mut()?;
            if let Err(full) = journal.install_metadata(next, None).await? {
                self.faulted = false;
                return Err(JournalError::refused(full));
            }
        }
        let standing = std::mem::take(&mut self.standing);
        self.retention.abandon();
        let candidate = match standing {
            Standing::Selected(Selected::Read(candidate)) => candidate,
            Standing::Selected(Selected::Served(served)) => {
                served.resume(self, ticket.through())?;
                self.faulted = false;
                return Ok(ticket);
            }
            _ => return Err(JournalError::InstallationMismatch),
        };
        let journal = self.journal.ready()?;
        self.standing = Standing::Serving(Box::new(Serving {
            reader: JournalPartitionIndex::open(journal, self.read_limits).await?,
            images: candidate.activate(journal)?,
        }));
        self.tail = Tail::applied_through(ticket.through());
        super::identities::restore_windows(self).await?;
        self.faulted = false;
        Ok(ticket)
    }
}
