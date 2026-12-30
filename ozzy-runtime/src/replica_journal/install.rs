//! Bounded, owner-run selected-history installation and application activation.

use bytes::Bytes;
use ozzy_journal_segment::{JournalLimits, NoRoom, SuffixStreamLimits};
use ozzy_replication::driver::ActivationTicket;
use ozzy_replication::{InstallTicket, LogSource, PipelineLimits, Prefix, PreparedOperation};
use std::{io::ErrorKind, sync::Arc};

use super::commands::Gate;
use super::{
    AppendBuffer, CheckpointProgress, JournalCompletion, JournalError, Rejected, ReplicaJournal,
    SubmitError,
};
use crate::memory::Arena;

/// Physical staging policy. Source, chunk, and manifest bounds come from the owning partition configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstallationConfig {
    /// Capacity of each new segment, at most the configured history-reader bound.
    pub segment_capacity: u64,
    /// Local physical representation; canonical identity is unchanged.
    /// Total capacity of newly allocated segments in this attempt, excluding old pins.
    pub max_staged_bytes: u64,
    /// Maximum exclusive-create probes per segment around unselected orphan files.
    pub max_orphan_probes: usize,
}

impl InstallationConfig {
    /// Staging bounds of this policy within an owner's segment, group and
    /// manifest `limits` and its arena `append` limits.
    pub(super) fn stream_limits(
        self,
        limits: &JournalLimits,
        append: PipelineLimits,
    ) -> Result<SuffixStreamLimits, JournalError> {
        if self.segment_capacity > limits.io.max_segment_bytes
            || self.max_staged_bytes < self.segment_capacity
            || self.max_orphan_probes == 0
        {
            return Err(JournalError::Configuration);
        }
        Ok(SuffixStreamLimits {
            max_group_operations: append.max_operations.min(limits.decode.max_entries),
            max_group_body_bytes: append
                .max_body_bytes
                .min(limits.decode.max_group_decoded_body_bytes),
            max_segments: limits.metadata.max_segments,
            max_staged_bytes: self.max_staged_bytes,
            max_source_segment_bytes: limits.io.max_segment_bytes,
            max_orphan_probes: self.max_orphan_probes,
        })
    }
}

/// A staged chunk, not a durable installation, commit, or application completion.
#[derive(Debug)]
pub struct InstalledChunk {
    pub(super) ticket: InstallTicket,
    pub(super) end: Prefix,
    pub(super) buffer: AppendBuffer,
}

impl InstalledChunk {
    /// Exact installation to which these bytes belong.
    pub const fn ticket(&self) -> InstallTicket {
        self.ticket
    }
    /// Complete staged prefix after this chunk.
    pub const fn end(&self) -> Prefix {
        self.end
    }
    /// Owner-verified metadata strictly after the effective committed floor.
    /// After a checkpoint it starts where the staged log does, since the log
    /// must prove the checkpoint and the commit. Feed this bounded slice to
    /// `ReplicaDriver::validate_install_suffix` when nonempty. Application
    /// semantics are checked by `finish_installation`.
    pub fn prepared(&self) -> &[PreparedOperation] {
        let floor = match self.ticket.anchor() {
            Some(anchor) => anchor.predecessor,
            None => self.ticket.committed(),
        };
        let first = self
            .buffer
            .prepared
            .partition_point(|op| op.prefix().op <= floor.op);
        &self.buffer.prepared[first..]
    }
    /// Reclaim the same leased arena for the next chunk or later normal appends.
    pub fn into_buffer(self) -> AppendBuffer {
        self.buffer
    }
}

/// Durable selected publication plus semantic history validation and commit-floor recovery.
/// No new-view quorum or fresh-append authority is supplied by this evidence alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InstalledJournal {
    pub(super) ticket: InstallTicket,
    pub(super) applied: Prefix,
    pub(super) released: Option<LogSource>,
    pub(super) replaced: bool,
}

impl InstalledJournal {
    /// Exact core-issued action completed by the owner.
    pub const fn ticket(self) -> InstallTicket {
        self.ticket
    }
    /// Rebuilt committed application boundary, excluding the private accepted-only tail.
    pub const fn applied(self) -> Prefix {
        self.applied
    }
    /// This copy's own election source, which it no longer holds since a
    /// checkpoint replaced that log. Do not release it again.
    pub const fn released(self) -> Option<LogSource> {
        self.released
    }
    /// Whether staged files took the place of others, which can go now.
    pub const fn replaced(self) -> bool {
        self.replaced
    }
}

/// An installation can find no room without a fault, and one of a checkpoint,
/// for a ticket with an [`anchor`](InstallTicket::anchor), no memory. The caller
/// learns which by one rule:
///
/// - [`NoRoom`] from any step: nothing is staged any more, and the old log
///   stays selected. Tell the core with `ReplicaDriver::suspend_installation`.
///   There is nothing to abort; a later view may persist its promise at once.
/// - [`JournalError::WouldBlock`]: the step changed nothing. Try it again, or
///   abort. From `begin_installation` it also means that nothing is staged.
///
/// Either way `begin_installation` is open for the same ticket or a new one.
impl ReplicaJournal {
    /// Start selected-generation staging after the exact durable view promise.
    /// Old history remains selected until finish. Keep any advertised source pinned;
    /// a selected local source must already have been captured. Disk work, including
    /// protected-prefix copying, stays on the owner. No normal writes during staging.
    ///
    /// A ticket with an anchor also stops a running copy, and replaces an
    /// installation whose chunk and range commands completed. It drops donations
    /// and prepared reads of the old log.
    pub fn begin_installation(
        &mut self,
        ticket: InstallTicket,
        config: InstallationConfig,
    ) -> Result<JournalCompletion<Result<InstallTicket, NoRoom>>, SubmitError> {
        self.command(Gate::Settled, async move |state, done, _| {
            done.finish_or_wait(Box::pin(state.owner.begin_installation(ticket, config)).await)
        })
    }

    /// Write and validate the next range of the ticket's checkpoint, which the
    /// caller matched to its request. All of it must arrive before
    /// `finish_installation`. Fails with [`SubmitError::Full`] when there is no
    /// memory for a copy, so that the transport gets its own back at once.
    /// With [`JournalError::UnfitCheckpoint`] nothing changed, but only an
    /// abort is left.
    pub fn install_range(
        &mut self,
        ticket: InstallTicket,
        offset: u64,
        bytes: &[u8],
    ) -> Result<JournalCompletion<Result<CheckpointProgress, NoRoom>>, SubmitError> {
        let copy = match &self.append_memory {
            Some(memory) => match memory.try_arena(bytes.len()) {
                Ok(mut copy) => {
                    copy.bytes_mut().extend_from_slice(bytes);
                    Ok(Arena::share(&Arc::new(copy)))
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    return Err(SubmitError::Full);
                }
                // No memory will ever do.
                Err(error) => Err(std::io::Error::new(
                    error.kind(),
                    format!("no memory for a checkpoint range of {} bytes", bytes.len()),
                )),
            },
            None => Ok(Bytes::copy_from_slice(bytes)),
        };
        self.command(Gate::Free, async move |state, done, _| {
            let copy = match copy {
                Ok(copy) => copy,
                Err(error) => return done.finish(Err(error.into())),
            };
            let received = state.owner.install_range(ticket, offset, &copy);
            done.finish_or_wait(Box::pin(received).await)
        })
    }

    /// Stage the next contiguous canonical chunk strictly after `protected_committed`.
    /// The transport actor must first validate request/source correlation. The owner
    /// validates body syntax, original views, hashes, bounds, and selected lineage.
    /// A dropped completion does not cancel staging. Any action error fences the
    /// owner; do not retry ambiguous writes into the same installation.
    #[expect(
        clippy::result_large_err,
        reason = "return arena ownership on queue backpressure"
    )]
    pub fn install_chunk(
        &mut self,
        ticket: InstallTicket,
        buffer: AppendBuffer,
    ) -> Result<
        JournalCompletion<Result<InstalledChunk, NoRoom<AppendBuffer>>>,
        Rejected<AppendBuffer>,
    > {
        self.submit(
            buffer,
            |_| Gate::Free,
            async move |state, (buffer, done), _| {
                done.finish(Box::pin(state.owner.install_chunk(ticket, buffer)).await)
            },
        )
    }

    /// Abort healthy unpublished staging after all earlier chunk commands settle.
    /// Do not submit after `finish_installation` or after any uncertain I/O error.
    /// The old selected journal and promise remain intact. Cleanup removes only
    /// this attempt's unselected files on the owner. Complete driver abandonment
    /// only after success; failure fences the owner and requires reopen.
    pub fn abort_installation(
        &mut self,
        ticket: InstallTicket,
    ) -> Result<JournalCompletion<InstallTicket>, SubmitError> {
        self.command(Gate::Settled, async move |state, done, _| {
            done.finish(Box::pin(state.owner.abort_installation(ticket)).await)
        })
    }

    /// Sync all staged bytes, atomically publish the exact selected tail, and replay
    /// its application semantics privately. Only success permits core installation
    /// completion. Historical plans are discarded as replay advances, not retained
    /// in the live pipeline. Failed publication/replay requires reopen/recovery.
    pub fn finish_installation(
        &mut self,
        ticket: InstallTicket,
    ) -> Result<JournalCompletion<Result<InstalledJournal, NoRoom>>, SubmitError> {
        self.command(Gate::Settled, async move |state, done, _| {
            done.finish(Box::pin(state.owner.finish_installation(ticket)).await)
        })
    }

    /// Publish the whole-tail quorum commit and activate its privately rebuilt image.
    /// Recheck the returned ticket with `ReplicaDriver::complete_activation` before
    /// exposing readiness. A newer view may arrive while this admitted I/O settles.
    /// [`JournalError::NoRoom`] changed nothing.
    pub fn activate_installed(
        &mut self,
        ticket: ActivationTicket,
    ) -> Result<JournalCompletion<ActivationTicket>, SubmitError> {
        self.command(Gate::Settled, async move |state, done, _| {
            done.finish_or_wait(state.owner.activate_installed(ticket).await)
        })
    }
}
