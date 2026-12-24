//! Nonvoting recovery owned by the application shard. All file work uses the
//! supplied backend; no normal append API or implicit formatting is available.

mod checkpoint;
mod transfer;

use super::{
    AppendBuffer, GroupJournal, JournalError, JournalGeneration, JournalStartup, Local,
    OwnedConfig, OwnedJournal, SubmitError,
};
use crate::replica_journal::arenas::{Arenas, OwnedArenas};
use crate::replica_journal::{PublishedRecovery, RecoveryStartup, receiving::RecoveryPlan};
use ozzy_journal_segment::{RecoveryDirectory, SealedRepair, SuffixInstaller, SuffixStreamLimits};
use ozzy_replication::recovery::{Recovery, RecoveryError, RecoveryTicket};

/// Explicit startup intent. Existing broker data is never silently reformatted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveryOpen {
    /// Create an absent, marker-backed replacement store.
    FormatNew {
        /// Fixed capacity of the first, nonvoting segment file.
        segment_capacity: u64,
    },
    /// Resume an exact nonvoting marker, preferring bounded sealed-file repair.
    Resume,
    /// Resume the marker but discard selective repair in favor of full transfer.
    ResumeFull,
    /// Durably remove an existing store's voting eligibility; preserve old files.
    Quarantine,
    /// Quarantine a copy that fell behind. Nothing is known to be damaged, so
    /// a full replacement removes the old files. A copy that keeps falling
    /// behind recovers again before it settles, so no retention turn would.
    Withdraw,
}

/// Caller-supplied fresh identities. Simulation need not generate wall-clock UUIDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryGenerations {
    /// Binds the recovery core, transfer arenas and externally authorized writer.
    pub attempt: JournalGeneration,
    /// Distinct temporary writer used before fresh group authority arrives.
    pub temporary: JournalGeneration,
}

#[derive(Debug)]
enum State {
    Journal(Box<GroupJournal>),
    Directory(Box<RecoveryDirectory>),
    Repair(Box<SealedRepair>),
    Installing(Box<(SuffixInstaller, SuffixStreamLimits)>),
    Fenced,
}

/// Exclusive recovery-only owner. Poll its futures alongside other partition
/// actors. Any failed or canceled mutation fences this incarnation until reopen.
#[derive(Debug)]
pub struct RecoveringJournal {
    config: OwnedConfig,
    io: Local,
    generations: RecoveryGenerations,
    state: State,
    checkpoint: Option<checkpoint::ReceivingCheckpoint>,
    attempt: Option<RecoveryTicket>,
    published: Option<PublishedRecovery>,
    pub(in crate::replica_journal) arenas: OwnedArenas,
    faulted: bool,
}

impl RecoveringJournal {
    pub(in crate::replica_journal) fn shard_parts(
        &self,
    ) -> Result<(OwnedConfig, Local, Arenas), JournalError> {
        self.healthy()?;
        if self.attempt.is_some() || self.published.is_some() {
            return Err(JournalError::CompletionMismatch);
        }
        Ok((
            self.config.clone(),
            self.io.clone(),
            self.arenas.pool().clone(),
        ))
    }

    /// Establish nonvoting ownership using explicit startup intent and identities.
    /// Quarantine validates the supported profile before changing eligibility.
    pub async fn start(
        config: OwnedConfig,
        io: Local,
        generations: RecoveryGenerations,
        mode: RecoveryOpen,
    ) -> Result<(Self, RecoveryStartup), JournalError> {
        config.validate(generations.attempt)?;
        if generations.temporary.0 == 0 || generations.attempt == generations.temporary {
            return Err(JournalError::Configuration);
        }
        let state = if let RecoveryOpen::FormatNew { segment_capacity } = mode {
            Self::format(&config, &io, generations.temporary, segment_capacity).await?
        } else {
            Box::pin(Self::reopen(&config, &io, generations.temporary, mode)).await?
        };
        let promised = match &state {
            State::Journal(journal) => Some(journal.manifest().promised_view),
            State::Directory(directory) => Some(directory.manifest().promised_view),
            State::Repair(_) | State::Installing(_) | State::Fenced => None,
        };
        let startup = RecoveryStartup {
            configuration: config.configuration.configuration(),
            local: config.identity.replica_node_id,
            generation: generations.attempt,
            promised,
            expansion: None,
        };
        let arenas = OwnedArenas::new(
            generations.attempt,
            config.append_limits,
            config.append_buffers,
        );
        Ok((
            Self {
                config,
                io,
                generations,
                state,
                checkpoint: None,
                attempt: None,
                published: None,
                arenas,
                faulted: false,
            },
            startup,
        ))
    }

    /// Create an absent store with one nonvoting segment of `segment_capacity`.
    async fn format(
        config: &OwnedConfig,
        io: &Local,
        temporary: JournalGeneration,
        segment_capacity: u64,
    ) -> Result<State, JournalError> {
        if segment_capacity > config.limits.io.max_segment_bytes {
            return Err(JournalError::Configuration);
        }
        let journal = GroupJournal::format_recovering(
            config.root.clone(),
            io.clone(),
            config.journal_format(segment_capacity)?,
            temporary,
            config.limits,
        )
        .await?;
        Ok(State::Journal(Box::new(journal)))
    }

    /// Open an existing store as nonvoting, quarantining it first if asked.
    /// A durable store with sealed damage prefers bounded repair over transfer.
    async fn reopen(
        config: &OwnedConfig,
        io: &Local,
        temporary: JournalGeneration,
        mode: RecoveryOpen,
    ) -> Result<State, JournalError> {
        let bytes = config.configuration.encode();
        let mut directory = if matches!(mode, RecoveryOpen::Quarantine | RecoveryOpen::Withdraw) {
            let directory = RecoveryDirectory::open_for_repair(
                config.root.clone(),
                io.clone(),
                config.identity,
                &bytes,
                config.limits,
            )
            .await?;
            config.validate_manifest(directory.manifest())?;
            directory.quarantine_for_recovery(&bytes).await?
        } else {
            RecoveryDirectory::open_recovering(
                config.root.clone(),
                io.clone(),
                config.identity,
                &bytes,
                config.limits,
            )
            .await?
        };
        config.validate_manifest(directory.manifest())?;
        let repair = mode != RecoveryOpen::ResumeFull
            && directory
                .sealed_damage(config.limits.io.max_segment_bytes)
                .await?
                .is_some_and(|ranges| !ranges.is_empty());
        if repair {
            return Ok(State::Directory(Box::new(directory)));
        }
        let mut state = recover_nonvoting(directory, config, temporary).await?;
        if mode == RecoveryOpen::Withdraw
            && let State::Journal(journal) = &mut state
        {
            remove_replaced_history(journal).await?;
        }
        Ok(state)
    }

    /// True after an interrupted or failed state-changing operation.
    pub const fn is_faulted(&self) -> bool {
        self.faulted
    }

    fn healthy(&self) -> Result<(), JournalError> {
        if self.faulted {
            Err(JournalError::Faulted)
        } else {
            Ok(())
        }
    }

    fn take_state(&mut self) -> State {
        std::mem::replace(&mut self.state, State::Fenced)
    }

    fn require_ticket(&self, ticket: &RecoveryTicket) -> Result<(), JournalError> {
        if self.attempt != Some(*ticket) {
            return Err(RecoveryError::StaleTransfer.into());
        }
        Ok(())
    }

    /// Lease one bounded transfer arena. The receiver never accepts another
    /// owner's arena, even when the records belong to the same group.
    pub fn lease_append_buffer(&self) -> Result<AppendBuffer, SubmitError> {
        if self.faulted {
            return Err(SubmitError::Stopped);
        }
        self.arenas.lease()
    }

    /// Share the application's canonical payload budget before any transfer lease.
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

    /// Retire unpublished work; retain the nonvoting marker and any original files.
    /// This incarnation cannot begin a second attempt. Reopen with fresh IDs.
    pub async fn abort_recovery(
        &mut self,
        ticket: RecoveryTicket,
    ) -> Result<RecoveryTicket, JournalError> {
        self.healthy()?;
        self.faulted = true;
        self.require_ticket(&ticket)?;
        self.state = match self.take_state() {
            State::Repair(repair) => State::Directory(Box::new(repair.abort())),
            State::Installing(staging) => State::Journal(Box::new(staging.0.abort().await?)),
            other => {
                self.state = other;
                return Err(RecoveryError::StaleTransfer.into());
            }
        };
        self.faulted = false;
        Ok(ticket)
    }

    /// Validate this owner's exact publication against the live recovery core,
    /// then reopen for fenced election, never same-view voting. Release transfer
    /// arenas first. The new incarnation must differ from both recovery writers.
    pub fn into_journal(
        self,
        recovery: &mut Recovery,
        publication: PublishedRecovery,
        generation: JournalGeneration,
    ) -> impl std::future::Future<Output = Result<(OwnedJournal, JournalStartup), JournalError>> + '_
    {
        Box::pin(async move {
            self.check_publication(&publication, generation)?;
            if let Some(repaired) = publication.repaired {
                recovery.complete_repair(publication.ticket, repaired)?;
            } else {
                recovery.complete(
                    publication.ticket,
                    publication.ticket.source().accepted,
                    publication.applied,
                )?;
            }
            Box::pin(self.reopen_publication(&publication, generation)).await
        })
    }

    /// Reopen as [`Self::into_journal`] does, but without the recovery core:
    /// a newer view ended the core's attempt, not the published history.
    pub(in crate::replica_journal) async fn reopen_publication(
        mut self,
        publication: &PublishedRecovery,
        generation: JournalGeneration,
    ) -> Result<(OwnedJournal, JournalStartup), JournalError> {
        self.check_publication(publication, generation)?;
        let State::Journal(journal) = self.take_state() else {
            return Err(JournalError::Faulted);
        };
        journal.close().await?;
        let (mut journal, startup) = OwnedJournal::open(self.config, self.io, generation).await?;
        if let Some(memory) = self.arenas.into_memory() {
            journal.bind_append_source(memory)?;
        }
        if startup.recovered() != Some(publication.recovered()) {
            journal.shutdown().await?;
            return Err(JournalError::CompletionMismatch);
        }
        Ok((journal, startup.rebuilt()))
    }

    /// Refuse a publication this owner did not make, or a reused incarnation.
    fn check_publication(
        &self,
        publication: &PublishedRecovery,
        generation: JournalGeneration,
    ) -> Result<(), JournalError> {
        self.healthy()?;
        self.require_ticket(&publication.ticket)?;
        if self.published != Some(*publication)
            || generation.0 == 0
            || generation == self.generations.attempt
            || generation == self.generations.temporary
            || !self.arenas.pool().idle()
        {
            return Err(RecoveryError::StaleTransfer.into());
        }
        Ok(())
    }

    /// Close healthy recovery state. Abandoning an unfinished attempt grants no
    /// restart authority. Shared backend shutdown still drains deferred closes.
    pub fn shutdown(mut self) -> impl std::future::Future<Output = Result<(), JournalError>> {
        Box::pin(async move {
            self.healthy()?;
            if let Some(checkpoint) = self.checkpoint.take() {
                checkpoint.inbox.discard().await?;
            }
            match self.take_state() {
                State::Journal(journal) => journal.close().await?,
                State::Installing(staging) => staging.0.abort().await?.close().await?,
                State::Repair(repair) => drop(repair.abort()),
                State::Directory(directory) => drop(directory),
                State::Fenced => return Err(JournalError::Faulted),
            }
            Ok(())
        })
    }
}

/// Recover an existing store's journal under the temporary nonvoting writer.
async fn recover_nonvoting(
    directory: RecoveryDirectory,
    config: &OwnedConfig,
    temporary: JournalGeneration,
) -> Result<State, JournalError> {
    let journal = directory
        .recover_nonvoting(
            &config.configuration.encode(),
            temporary,
            config.limits.directory_entries,
        )
        .await?;
    Ok(State::Journal(Box::new(journal)))
}

/// Remove every file the fresh selection left behind, a budget at a time. Only
/// a fresh segment stays selected, and nothing selects the old history again.
async fn remove_replaced_history(journal: &mut GroupJournal) -> Result<(), JournalError> {
    const BUDGET: usize = 64;
    while journal
        .reclaim_unreferenced_segments(BUDGET)
        .await?
        .removed_files
        == BUDGET
    {}
    while journal
        .reclaim_unreferenced_checkpoints(BUDGET)
        .await?
        .removed_checkpoint_ids
        .len()
        == BUDGET
    {}
    while journal
        .reclaim_unreferenced_indexes(BUDGET)
        .await?
        .removed_files
        == BUDGET
    {}
    loop {
        let removed = journal.reclaim_unreferenced_metadata(BUDGET).await?;
        if removed.removed_manifest_generations.len() + removed.removed_temporary_files.len()
            < BUDGET
        {
            return Ok(());
        }
    }
}

impl OwnedJournal {
    pub(in crate::replica_journal) async fn recovery_parts(
        &mut self,
    ) -> Result<(OwnedConfig, Local, Option<crate::memory::Owner>), JournalError> {
        self.healthy()?;
        // Retired history can interrupt an unpublished view installation.
        // Return to its old selection before opening nonvoting recovery.
        if let super::JournalOwner::Installing(installation) = &self.journal {
            Box::pin(self.abort_installation(installation.ticket)).await?;
        }
        let journal = self.journal.readable()?;
        let configuration = ozzy_replication::ConfigurationRecord::decode(
            journal.configuration().ok_or(JournalError::Configuration)?,
        )
        .map_err(|_| JournalError::Configuration)?;
        self.configuration.replicated()?;
        let config = OwnedConfig {
            root: journal.root().to_path_buf(),
            identity: journal.manifest().identity,
            configuration,
            limits: self.limits,
            recovery: self.recovery,
            delay: self.delay,
            deduplication: self.dedup.limits,
            append_buffers: self.arenas.pool().count(),
            append_limits: self.arenas.pool().limits(),
            writeback: self.writeback.limits,
            write_group_bytes: self.writeback.group_bytes,
            reads: self.read_limits,
            producer_idle: self.retention.idle.expiry(),
            lazy_spare: self.space.spare.lazy(),
        };
        Ok((config, journal.backend(), self.arenas.memory().cloned()))
    }
}
