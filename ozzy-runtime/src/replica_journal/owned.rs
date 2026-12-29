//! Journal and canonical state owned directly by an application-shard actor.
//! No command lane, task, file descriptor or execution pool is created here.

mod busy;
mod config;
pub use config::{DedupLimits, DelayLimits, OwnedConfig, dedup_limits, retry_span_snapshot_bytes};
pub(in crate::replica_journal) mod dedup;
mod facts;
pub use facts::{GroupSource, PartitionFacts};
mod groups;
mod held;
mod local;
mod mode;
use mode::Mode;
mod donor;
mod history;
mod identities;
mod indexing;
pub use donor::{
    CompletedCheckpointRead, CompletedRecoveryRead, PreparedCheckpointRead, PreparedRecoveryRead,
};
mod install;
mod maintenance;
pub use maintenance::{
    CleanedStorage, CompletedStorageValidation, PreparedStorageValidation, StorageCleanup,
};
mod assignment;
mod ownership;
mod producer_session;
mod progress;
mod proposal;
mod read;
pub(in crate::replica_journal) mod seek;
pub use read::{CompletedDelivery, CompletedRead, PartitionDelivery, PreparedRead};
mod lacked;
mod length;
mod replay;
mod retention;
pub(super) use retention::Reclaimed;
mod room;
mod space;
mod spare;
pub use replay::{CompletedReplay, PreparedReplay, ReplayRequest};
mod receiving;
mod receiving_checkpoint;
pub(in crate::replica_journal) use receiving_checkpoint::ImageLimits;
pub(in crate::replica_journal) mod release;
pub use receiving::{RecoveringJournal, RecoveryGenerations, RecoveryOpen};
pub use release::{MemoryWait, ReleaseTurn};
mod validation;
mod writeback;
pub use writeback::{
    CompletedRoll, CompletedSync, CompletedWrite, PreparedRoll, PreparedSync, PreparedWrite,
    WriteStep, WrittenRecords,
};

use std::sync::Arc;

use ownership::JournalOwner;

use ozzy_core::state::CanonicalImages;
use ozzy_io::Local;
use ozzy_journal_segment::{
    CanonicalRecoveryCandidate, CanonicalRecoveryLimits, CommitMode, GroupJournal, JournalFormat,
    JournalHistory, JournalIdentityIndex, JournalLimits, SegmentHeader,
};
use ozzy_replication::{
    Digest, FrozenLog, JournalGeneration, PipelineLimits, Prefix, PromiseTicket, RecoveredState,
    Scope,
};
use tokio::sync::Semaphore;

use super::{
    AppendBuffer, JournalError, JournalStartup, MAX_APPEND_OPERATIONS, SubmitError, authority,
};

/// Exclusive shard-local storage state. Futures borrow this owner while disk
/// jobs execute elsewhere. Poll them alongside unrelated actors and timers.
/// Failed or canceled mutations fence further use until reopen.
///
/// Storage work is prepared on this owner, executed as independent futures,
/// then installed here. `into_shard_journal` makes the existing `ReplicaActor`
/// poll these operations locally through its bounded command contract.
#[derive(Debug)]
pub struct OwnedJournal {
    retention: retention::Retention,
    journal: JournalOwner,
    configuration: Mode,
    scope: Scope,
    images: Option<CanonicalImages<JournalIdentityIndex>>,
    indexing: indexing::Indexing,
    /// Committed state through `applied` while an election holds no images.
    /// An installation replays only after it.
    committed_base: Option<ozzy_core::state::CanonicalState>,
    room: room::Room,
    space: space::Space,
    dedup: dedup::State,
    delay: Option<DelayLimits>,
    held: Option<held::Held>,
    selected: Option<CanonicalRecoveryCandidate>,
    history: history::ElectionSource,
    replay: replay::Replay,
    storage_validation: maintenance::Validation,
    donors: [Option<donor::Source>; 3],
    applied: Prefix,
    pending: std::collections::VecDeque<Prefix>,
    writeback: writeback::Writeback,
    reader: Option<ozzy_journal_segment::JournalPartitionIndex>,
    read_limits: ozzy_journal_segment::PartitionReadLimits,
    read_key: std::rc::Rc<()>,
    pub(in crate::replica_journal) installed_ends: Option<install::InstalledEnds>,
    limits: JournalLimits,
    recovery: CanonicalRecoveryLimits,
    arenas: super::arenas::OwnedArenas,
    faulted: bool,
}

impl OwnedJournal {
    /// Transfer this owner into an actor-polled adapter. No journal task or
    /// thread is spawned. The caller supplies wall-clock timestamps; tests can
    /// inject a deterministic clock. Backend workers remain shared by shards.
    pub fn into_shard_journal<T: Into<super::ClockReading>>(
        self,
        config: super::ShardJournalConfig,
        timestamp: impl Fn() -> T + 'static,
    ) -> Result<super::ReplicaJournal, JournalError> {
        self.healthy()?;
        self.writeback.require_idle()?;
        self.journal.ready()?;
        if config.commands < 2
            || config.commands > 65536
            || config.write_depth == 0
            || config.write_depth > 64
            || config.turn_steps == 0
            || config.turn_steps > 1024
            || config.roll_probes == 0
            // The index takes identities in once half the room is used. Until
            // then the next batch has to fit.
            || self.recovery.retained_identities / 2 < self.arenas.pool().limits().max_operations
        {
            return Err(JournalError::Configuration);
        }
        let journal = super::ReplicaJournal {
            backlog: self.writeback.limits,
            unapplied: self
                .dedup
                .limits
                .map_or(self.recovery.accepted_transitions, |limits| {
                    limits
                        .pending_operations
                        .min(self.recovery.accepted_transitions)
                }),
            dedup_window_millis: self.dedup.limits.map(|limits| limits.window_millis),
            slots: super::commands::CommandSlots::new(config.commands),
            read_capacity: Arc::new(Semaphore::new(self.read_limits.concurrent_reads)),
            arenas: self.arenas.pool().clone(),
            append_memory: self.arenas.memory().map(crate::memory::Owner::allocator),
            operations: self.limits.operations,
            io: self.journal.ready()?.backend(),
            execution: super::execution::Execution::Normal(super::ShardJournal::new(
                self, config, timestamp,
            )),
        };
        Ok(journal)
    }

    /// Format an absent store and establish fresh bootstrap evidence. The
    /// caller injects a fresh writer generation; simulation need not use UUIDs.
    pub async fn format_new(
        config: OwnedConfig,
        io: Local,
        generation: JournalGeneration,
        capacity: u64,
    ) -> Result<(Self, JournalStartup), JournalError> {
        config.validate(generation)?;
        let journal = GroupJournal::format(
            config.root.clone(),
            io,
            config.journal_format(capacity)?,
            generation,
            config.limits,
        )
        .await?;
        Box::pin(Self::start(config, journal, generation, true)).await
    }

    /// Open exact existing authority. Reject unsupported history before mutable
    /// segment recovery. Even an empty intact restart remains fenced for election.
    pub async fn open(
        config: OwnedConfig,
        io: Local,
        generation: JournalGeneration,
    ) -> Result<(Self, JournalStartup), JournalError> {
        config.validate(generation)?;
        let bytes = config.configuration.encode();
        let opening = GroupJournal::prepare_open(
            config.root.clone(),
            io,
            ozzy_journal_segment::ExpectedStore {
                identity: config.identity,
                configuration: Some(&bytes),
            },
            config.limits,
        )
        .await?;
        config.validate_manifest(opening.manifest())?;
        let journal = opening.recover(generation).await?;
        Box::pin(Self::start(config, journal, generation, false)).await
    }

    async fn start(
        config: OwnedConfig,
        mut journal: GroupJournal,
        generation: JournalGeneration,
        fresh: bool,
    ) -> Result<(Self, JournalStartup), JournalError> {
        let configuration = config.configuration.configuration();
        let index = config.recovery.index;
        Box::pin(ozzy_journal_segment::index_reopened(&mut journal, index)).await?;
        let candidate = journal.recover_canonical_candidate(config.recovery).await?;
        let accepted = prefix(journal.accepted_position()?);
        // A restarted replica holds no images until an election installs. Its
        // installation replays only after the recovered committed state.
        let (images, committed_base) = if fresh {
            (Some(candidate.activate(&journal)?), None)
        } else {
            (None, Some(candidate.committed_images().committed().clone()))
        };
        let manifest = journal.manifest();
        let scope = Scope {
            view: manifest.promised_view,
            ..configuration.scope()
        };
        let startup = JournalStartup {
            rebuilt: false,
            resumes: None,
            expansion: false,
            configuration,
            local: config.identity.replica_node_id,
            generation,
            recovered: (!fresh).then_some(RecoveredState {
                scope,
                log: FrozenLog {
                    last_normal_view: manifest.last_normal_view,
                    accepted,
                    committed: prefix(journal.committed_position()?),
                },
            }),
        };
        let reader = if fresh {
            Some(ozzy_journal_segment::JournalPartitionIndex::open(&journal, config.reads).await?)
        } else {
            None
        };
        let mut owner = Self::from_open(
            &config,
            Mode::Replicated(configuration),
            journal,
            images,
            reader,
        )?;
        owner.committed_base = committed_base;
        if fresh {
            owner.restore_dedup().await?;
            owner.restore_held().await?;
        }
        Ok((owner, startup))
    }

    fn from_open<C>(
        config: &OwnedConfig<C>,
        configuration: Mode,
        journal: GroupJournal,
        images: Option<CanonicalImages<JournalIdentityIndex>>,
        reader: Option<ozzy_journal_segment::JournalPartitionIndex>,
    ) -> Result<Self, JournalError> {
        let scope = Scope {
            view: journal.manifest().promised_view,
            ..configuration.scope()
        };
        let applied = prefix(journal.committed_position()?);
        let generation = journal.writer().durable_position().generation();
        Ok(Self {
            retention: retention::Retention::new(config.producer_idle),
            journal: JournalOwner::Ready(Box::new(journal)),
            configuration,
            scope,
            images,
            committed_base: None,
            room: room::Room::default(),
            space: space::Space::default(),
            indexing: indexing::Indexing::default(),
            dedup: dedup::State::new(config.deduplication),
            delay: config.delay,
            held: None,
            selected: None,
            history: history::ElectionSource::default(),
            replay: replay::Replay::default(),
            storage_validation: maintenance::Validation::default(),
            donors: std::array::from_fn(|_| None),
            applied,
            pending: std::collections::VecDeque::new(),
            writeback: writeback::Writeback::new(config.writeback, config.write_group_bytes),
            reader,
            read_limits: config.reads,
            read_key: std::rc::Rc::new(()),
            installed_ends: None,
            limits: config.limits,
            recovery: config.recovery,
            arenas: super::arenas::OwnedArenas::new(
                generation,
                config.append_limits,
                config.append_buffers,
            ),
            faulted: false,
        })
    }

    /// Installed scope only. Pending metadata publication cannot advance it.
    pub const fn scope(&self) -> Scope {
        self.scope
    }

    /// Lease a bounded reusable arena. Leases remain valid across installation
    /// generations of this owner, never across an owner restart.
    pub fn lease_append_buffer(&self) -> Result<AppendBuffer, SubmitError> {
        if self.is_faulted() {
            return Err(SubmitError::Stopped);
        }
        self.arenas.lease()
    }

    /// Bind canonical arenas to a shard's shared payload owner before leasing.
    /// Leases are lazy. Storage and transport aliases keep physical bytes charged.
    pub fn bind_append_memory(
        &mut self,
        memory: &crate::memory::Owner,
    ) -> Result<(), JournalError> {
        self.bind_append_source(memory.clone())
    }

    pub(in crate::replica_journal) fn bind_append_source(
        &mut self,
        memory: crate::memory::Owner,
    ) -> Result<(), JournalError> {
        self.arenas.bind(memory)
    }

    /// Inspect recovered canonical state only after this owner has activated it.
    /// Intact restart and election promises expose no old normal authority.
    pub fn images(&self) -> Result<&CanonicalImages<JournalIdentityIndex>, JournalError> {
        self.healthy()?;
        self.images
            .as_ref()
            .ok_or(JournalError::InstallationMismatch)
    }

    /// A canceled mutation is uncertain even if its physical work later succeeds.
    pub fn is_faulted(&self) -> bool {
        self.faulted || self.journal.is_faulted() || self.writeback.is_faulted()
    }

    fn healthy(&self) -> Result<(), JournalError> {
        if self.is_faulted() {
            Err(JournalError::Faulted)
        } else {
            Ok(())
        }
    }

    /// Persist only this writer's exact frozen history and promised view.
    /// The returned ticket, after all barriers, may complete the replica driver.
    /// With [`JournalError::NoRoom`] the old promise stands. The copy left its
    /// old role all the same. Try it again later.
    pub async fn persist_promise(
        &mut self,
        ticket: PromiseTicket,
    ) -> Result<PromiseTicket, JournalError> {
        self.healthy()?;
        self.configuration.replicated()?;
        self.writeback.require_idle()?;
        self.faulted = true;
        let journal = self.journal.ready()?;
        let next = authority::promise_manifest(self.scope, journal, ticket)?;
        if let Some(next) = next {
            self.leave_normal();
            if let Err(full) = self.journal.ready_mut()?.install_metadata(next).await? {
                self.faulted = false;
                return Err(JournalError::refused(full));
            }
            self.scope = ticket.scope();
        }
        self.faulted = false;
        Ok(ticket)
    }

    /// Forget everything that serves the selected log, which another one is
    /// about to replace. Readers keep the files they hold.
    fn leave_normal(&mut self) {
        self.retention.abandon();
        // Committed state never rolls back; keep it for the installation.
        let base = self
            .images
            .as_ref()
            .map(CanonicalImages::committed)
            .or_else(|| {
                self.selected
                    .as_ref()
                    .map(|candidate| candidate.committed_images().committed())
            })
            .cloned();
        if base.is_some() {
            self.committed_base = base;
        }
        self.images = None;
        self.dedup.clear();
        self.held = None;
        self.reader = None;
        self.indexing.reset();
        self.replay.clear();
        self.storage_validation.clear();
        self.donors = std::array::from_fn(|_| None);
        self.selected = None;
        self.pending.clear();
    }

    /// Write up to `bytes` zeros ahead in the active segment, where a freshly
    /// formatted store's first appends land, so they overwrite written blocks.
    /// A replicated store keeps that segment through its first view change.
    pub async fn zero_first_segment(&mut self, bytes: u64) -> Result<(), JournalError> {
        self.healthy()?;
        self.journal.ready_mut()?.zero_ahead(bytes).await?;
        Ok(())
    }

    /// After the actor stops voting and admission, synchronize its installed
    /// history and close asynchronously. The shared backend remains available
    /// to other partitions. Dropping this future supplies no shutdown evidence.
    pub fn shutdown(mut self) -> impl std::future::Future<Output = Result<(), JournalError>> {
        // Cold consuming transition. Keep the owner's canonical images out of
        // every caller's inline future layout; normal operations stay unboxed.
        Box::pin(async move {
            self.healthy()?;
            self.writeback.require_idle()?;
            Box::pin(self.journal.give_up()).await?;
            // Release derived readers before draining directory protection.
            self.history.release();
            self.reader = None;
            self.indexing.reset();
            self.replay.clear();
            self.storage_validation.clear();
            self.donors = std::array::from_fn(|_| None);
            self.images = None;
            self.held = None;
            self.committed_base = None;
            self.selected = None;
            self.journal.take_ready()?.close().await?;
            Ok(())
        })
    }
}

fn prefix(position: ozzy_journal_segment::LogPosition) -> Prefix {
    Prefix {
        op: ozzy_replication::OpNumber(position.op_number),
        digest: position.digest,
    }
}

#[cfg(test)]
mod tests;
