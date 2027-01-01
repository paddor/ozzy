//! Owned write/image actions and one independently progressing data barrier.

mod observe;
mod progress;
mod writes;
use progress::StorageProgress;
use writes::Writes;

use futures::future::LocalBoxFuture;
use ozzy_journal_segment::NoRoom;
use ozzy_proto::NodeId;
use ozzy_replication::driver::{ActivationTicket, ValidationTicket};
use ozzy_replication::{InstallTicket, LogSource, PromiseTicket, SyncTicket};

use super::CheckpointWait;
use crate::replica_journal::{
    AppendBuffer, CheckpointProgress, FetchedHistory, HistoryPosition, InstalledChunk,
    InstalledJournal, JournalCompletion, JournalError, PinnedRecovery, ReadyJournalSync,
    ReplicationPositions,
};

/// Await work that is present. Each select branch guards the absent case,
/// which would never resolve.
async fn present<F: std::future::Future>(work: Option<F>) -> F::Output {
    match work {
        Some(work) => work.await,
        None => std::future::pending().await,
    }
}

#[derive(Debug)]
pub(super) enum PendingSync {
    Barrier(JournalCompletion<ReadyJournalSync>),
    Install(JournalCompletion<SyncTicket>),
}

#[derive(Debug)]
pub(super) enum SyncEvent {
    Ready(ReadyJournalSync),
    Installed(SyncTicket),
}

/// The storage work of one actor that has yet to complete.
#[derive(Debug, Default)]
pub(super) struct Jobs {
    /// The one command that uses the journal as a whole.
    command: Option<PendingIo>,
    /// One primary history read replayed to a lagging peer. It starts only
    /// while `command` is empty, and a command may start beside it. It holds
    /// the transfer arena until it completes.
    replay: Option<PendingReplay>,
    /// Writes and their sync go on beside both.
    pub(super) writes: Writes,
    progress: StorageProgress,
}

impl Jobs {
    /// Follow `command`. Only one runs at a time.
    pub(super) fn start(&mut self, command: PendingIo) {
        assert!(self.command.is_none());
        self.command = Some(command);
    }

    /// Whether a command runs, so that no other may start.
    pub(super) const fn running(&self) -> bool {
        self.command.is_some()
    }

    /// Follow the read that repairs a peer. Only one runs at a time.
    pub(super) fn start_replay(&mut self, replay: PendingReplay) {
        assert!(self.replay.is_none());
        self.replay = Some(replay);
    }

    /// Whether a replay has yet to complete.
    pub(super) const fn replays(&self) -> bool {
        self.replay.is_some()
    }

    /// Whether a replay still reads, and does not only wait for memory.
    pub(super) fn reads_replay(&self) -> bool {
        self.replay.as_ref().is_some_and(PendingReplay::reads)
    }

    /// End a replay that only waits for memory, and take its arena.
    pub(super) fn give_up_replay(&mut self) -> Option<AppendBuffer> {
        debug_assert!(!self.reads_replay());
        self.replay.take()?.give_up()
    }

    /// Whether any command, replay, write, or sync has yet to complete.
    pub(super) fn unsettled(&self) -> bool {
        self.running() || self.replays() || self.writes.unsettled()
    }

    /// Whether the command persists a promise or an installation, which the
    /// view waits for.
    fn decides_view(&self) -> bool {
        matches!(
            self.command,
            Some(
                PendingIo::Promise(_)
                    | PendingIo::Begin(_)
                    | PendingIo::Range(_)
                    | PendingIo::Chunk(_)
                    | PendingIo::Finish(_)
            )
        )
    }

    /// Whether the storage lane, with `completed` jobs by now, did any since
    /// the last round.
    pub(super) const fn moved(&self, completed: u64) -> bool {
        self.progress.moved(completed)
    }
}

/// A read that repairs the peer `to`, and then the wait for memory if there
/// was none for what it read.
pub(super) struct PendingReplay {
    to: NodeId,
    completion: JournalCompletion<FetchedHistory>,
    short: Option<(FetchedHistory, LocalBoxFuture<'static, ()>)>,
}

impl std::fmt::Debug for PendingReplay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PendingReplay")
            .field("to", &self.to)
            .field("short", &self.short.is_some())
            .finish_non_exhaustive()
    }
}

impl PendingReplay {
    pub(super) const fn new(to: NodeId, completion: JournalCompletion<FetchedHistory>) -> Self {
        Self {
            to,
            completion,
            short: None,
        }
    }

    async fn wait(&mut self) -> Result<Completed, JournalError> {
        if self.short.is_none() {
            let fetched = (&mut self.completion).await?;
            let Some(memory) = fetched.memory_returned() else {
                return Ok(Completed::Replay(fetched, self.to));
            };
            self.short = Some((fetched, memory));
        }
        if let Some((_, memory)) = &mut self.short {
            memory.await;
        }
        let (fetched, _) = self.short.take().ok_or(JournalError::CompletionMismatch)?;
        Ok(Completed::Replay(fetched, self.to))
    }

    /// Whether the read still runs, and does not only wait for memory.
    const fn reads(&self) -> bool {
        self.short.is_none()
    }

    /// Take the arena of a read that only waits for memory.
    fn give_up(mut self) -> Option<AppendBuffer> {
        self.short.take().map(|(fetched, _)| fetched.into_buffer())
    }
}

impl PendingSync {
    pub(super) async fn wait(&mut self) -> Result<SyncEvent, JournalError> {
        Ok(match self {
            Self::Barrier(future) => SyncEvent::Ready(future.await?),
            Self::Install(future) => SyncEvent::Installed(future.await?),
        })
    }
}

impl super::ReplicaActor {
    pub(super) fn complete_sync_event(
        &mut self,
        event: SyncEvent,
        now: super::Duration,
    ) -> Result<(), super::ActorError> {
        match event {
            SyncEvent::Ready(ready) => {
                let install = self
                    .journal
                    .finish_pipelined_sync(ready)
                    .map_err(|rejected| rejected.reason)?;
                self.jobs.writes.sync(PendingSync::Install(install));
            }
            SyncEvent::Installed(ticket) => self.complete_normal(Completed::Sync(ticket), now)?,
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum FetchPurpose {
    Recovery(NodeId, ozzy_proto::RequestId),
    Serve(NodeId),
    Install,
}

/// What `done` completed, or why that step of an installation did
/// not happen. `arena` takes back what a step without room left.
fn step<T, L>(
    done: Result<Result<T, NoRoom<L>>, JournalError>,
    completed: impl FnOnce(T) -> Completed,
    arena: impl FnOnce(L) -> Option<AppendBuffer>,
) -> Result<Completed, JournalError> {
    Ok(match done {
        Ok(Ok(value)) => completed(value),
        Ok(Err(full)) => {
            let wait = if full.is_over_limit() {
                CheckpointWait::Unfit
            } else {
                CheckpointWait::Room
            };
            Completed::Refused(wait, arena(full.left))
        }
        Err(JournalError::WouldBlock) => Completed::Refused(CheckpointWait::Memory, None),
        Err(JournalError::UnfitCheckpoint(_)) => Completed::Refused(CheckpointWait::Unfit, None),
        Err(error) => return Err(error),
    })
}

/// What `done` published, unless its manifest found no room.
fn published<T>(
    done: Result<T, JournalError>,
    completed: impl FnOnce(T) -> Completed,
) -> Result<Completed, JournalError> {
    match done {
        Ok(ticket) => Ok(completed(ticket)),
        Err(JournalError::NoRoom(_)) => Ok(Completed::Unpublished),
        Err(error) => Err(error),
    }
}

#[derive(Debug)]
pub(super) enum PendingIo {
    RetiredLookup(
        JournalCompletion<ReplicationPositions>,
        NodeId,
        ozzy_replication::wire::FetchOps,
    ),
    Retention(JournalCompletion<crate::replica_journal::RetentionTurn>),
    IdentityRetention(JournalCompletion<crate::replica_journal::IdentityRetention>),
    RecoveryCheckpoint(
        JournalCompletion<crate::replica_journal::RecoveryCheckpointRead>,
        NodeId,
    ),
    RecoveryPin(JournalCompletion<PinnedRecovery>),
    RecoveryRelease(JournalCompletion<PinnedRecovery>),
    Promise(JournalCompletion<PromiseTicket>),
    Capture(JournalCompletion<LogSource>),
    Release(JournalCompletion<LogSource>),
    Position(JournalCompletion<HistoryPosition>),
    Fetch(JournalCompletion<FetchedHistory>, FetchPurpose),
    Begin(JournalCompletion<Result<InstallTicket, NoRoom>>),
    Range(JournalCompletion<Result<CheckpointProgress, NoRoom>>),
    Chunk(JournalCompletion<Result<InstalledChunk, NoRoom<AppendBuffer>>>),
    Finish(JournalCompletion<Result<InstalledJournal, NoRoom>>),
    Abort(JournalCompletion<InstallTicket>),
    Activate(JournalCompletion<ActivationTicket>),
    Sync(JournalCompletion<SyncTicket>),
    Apply(JournalCompletion<ValidationTicket>),
    Turn(JournalCompletion<Box<crate::replica_journal::TurnResult>>),
    FlowPositions(
        JournalCompletion<ReplicationPositions>,
        usize,
        ozzy_replication::flow::OpenRequest,
    ),
}

#[derive(Debug)]
pub(super) enum Completed {
    RetiredLookup(
        ReplicationPositions,
        NodeId,
        ozzy_replication::wire::FetchOps,
    ),
    Retention(crate::replica_journal::RetentionTurn),
    IdentityRetention(crate::replica_journal::IdentityRetention),
    /// No chunk when there was no memory for one.
    RecoveryCheckpoint(
        Option<crate::replica_journal::RecoveryCheckpointRead>,
        NodeId,
    ),
    RecoveryPin(PinnedRecovery),
    RecoveryRelease(PinnedRecovery),
    Promise(PromiseTicket),
    Capture(LogSource),
    Release(LogSource),
    Position(HistoryPosition),
    Fetch(FetchedHistory, FetchPurpose),
    Begin(InstallTicket),
    Range(CheckpointProgress),
    Chunk(InstalledChunk),
    Finish(InstalledJournal),
    /// A step of an installation did not happen. Without room nothing is
    /// staged any more, and a chunk gives its arena back. Otherwise the step
    /// changed nothing.
    Refused(CheckpointWait, Option<AppendBuffer>),
    /// There was no room for the manifest of a promise or an activation.
    /// Nothing changed.
    Unpublished,
    Abort(InstallTicket),
    Activate(ActivationTicket),
    Sync(SyncTicket),
    Apply(ValidationTicket),
    Turn(Box<crate::replica_journal::TurnResult>),
    Replay(FetchedHistory, NodeId),
    FlowPositions(
        ReplicationPositions,
        usize,
        ozzy_replication::flow::OpenRequest,
    ),
}

impl PendingIo {
    pub(super) async fn wait(&mut self) -> Result<Completed, JournalError> {
        Ok(match self {
            Self::RetiredLookup(future, to, request) => {
                Completed::RetiredLookup(future.await?, *to, *request)
            }
            Self::Retention(future) => Completed::Retention(future.await?),
            Self::IdentityRetention(future) => Completed::IdentityRetention(future.await?),
            Self::RecoveryCheckpoint(future, to) => {
                let chunk = match future.await {
                    Err(JournalError::AppendCapacity) => None,
                    read => Some(read?),
                };
                Completed::RecoveryCheckpoint(chunk, *to)
            }
            Self::RecoveryPin(future) => Completed::RecoveryPin(future.await?),
            Self::RecoveryRelease(future) => Completed::RecoveryRelease(future.await?),
            Self::Promise(future) => published(future.await, Completed::Promise)?,
            Self::Capture(future) => Completed::Capture(future.await?),
            Self::Release(future) => Completed::Release(future.await?),
            Self::Position(future) => Completed::Position(future.await?),
            Self::Fetch(future, purpose) => Completed::Fetch(future.await?, *purpose),
            Self::Begin(future) => step(future.await, Completed::Begin, |()| None)?,
            Self::Range(future) => step(future.await, Completed::Range, |()| None)?,
            Self::Chunk(future) => step(future.await, Completed::Chunk, Some)?,
            Self::Finish(future) => step(future.await, Completed::Finish, |()| None)?,
            Self::Abort(future) => Completed::Abort(future.await?),
            Self::Activate(future) => published(future.await, Completed::Activate)?,
            Self::Sync(future) => Completed::Sync(future.await?),
            Self::Apply(future) => Completed::Apply(future.await?),
            Self::Turn(future) => Completed::Turn(future.await?),
            Self::FlowPositions(future, voter, request) => {
                Completed::FlowPositions(future.await?, *voter, *request)
            }
        })
    }
}
