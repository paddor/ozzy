//! Nonvoting recovery owned by the application shard. All file work uses the
//! supplied backend; no normal append API or implicit formatting is available.

mod transfer;

use super::{
    AppendBuffer, GroupJournal, JournalError, JournalGeneration, JournalStartup, Local,
    OwnedConfig, OwnedJournal, SubmitError,
    receiving_checkpoint::{ReceivingCheckpoint, TransferMemory},
};
use crate::replica_journal::arenas::{Arenas, OwnedArenas};
use crate::replica_journal::{PublishedRecovery, RecoveryStartup, receiving::RecoveryPlan};
use ozzy_journal_segment::{RecoveryDirectory, SealedRepair, SuffixInstaller, SuffixStreamLimits};
use ozzy_replication::Prefix;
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
    /// An empty log, or the recovered one once it is published.
    Journal(Box<GroupJournal>),
    /// The store with its old log selected. Only the sealed files of one to
    /// `repair` are damaged.
    Directory {
        directory: Box<RecoveryDirectory>,
        repair: bool,
    },
    Repair(Box<SealedRepair>),
    Installing(Box<(SuffixInstaller, SuffixStreamLimits)>),
    Fenced,
}

/// A log that the device had no room for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::replica_journal) struct Lacked {
    /// What came before its first operation.
    after: Prefix,
    /// What it needs at least, with the image it goes with.
    bytes: u64,
}

/// Exclusive recovery-only owner. Poll its futures alongside other partition
/// actors. Any failed or canceled mutation fences this incarnation until reopen.
#[derive(Debug)]
pub struct RecoveringJournal {
    config: OwnedConfig,
    io: Local,
    generations: RecoveryGenerations,
    state: State,
    checkpoint: Option<ReceivingCheckpoint>,
    attempt: Option<RecoveryTicket>,
    published: Option<PublishedRecovery>,
    /// What an earlier attempt had no room for. The same log does not begin
    /// again before there is that much, only to be copied and removed.
    pub(in crate::replica_journal) lacked: Option<Lacked>,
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
            Box::pin(Self::reopen(&config, &io, mode)).await?
        };
        let promised = match &state {
            State::Journal(journal) => Some(journal.manifest().promised_view),
            State::Directory { directory, .. } => Some(directory.manifest().promised_view),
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
                lacked: None,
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
    /// Takes no space beyond the marker of a quarantine, so a broker starts on
    /// a full device. The empty log for a transfer comes with its authority.
    async fn reopen(
        config: &OwnedConfig,
        io: &Local,
        mode: RecoveryOpen,
    ) -> Result<State, JournalError> {
        let bytes = config.configuration.encode();
        let mut directory = if mode == RecoveryOpen::Quarantine {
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
            && directory.manifest().segments.len() > 1
            && directory
                .sealed_damage(config.limits.io.max_segment_bytes)
                .await?
                .is_some_and(|ranges| !ranges.is_empty());
        Ok(State::Directory {
            directory: Box::new(directory),
            repair,
        })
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

    /// Retire unpublished work; retain the nonvoting marker and original files.
    /// The device has all the space of the attempt back then.
    /// This incarnation cannot begin a second attempt. Reopen with fresh IDs.
    pub async fn abort_recovery(
        &mut self,
        ticket: RecoveryTicket,
    ) -> Result<RecoveryTicket, JournalError> {
        self.healthy()?;
        self.faulted = true;
        self.require_ticket(&ticket)?;
        if let Some(checkpoint) = self.checkpoint.take() {
            checkpoint.discard().await?;
        }
        self.state = match self.take_state() {
            State::Repair(repair) => State::Directory {
                directory: Box::new(repair.abort().await?),
                repair: true,
            },
            State::Installing(staging) => State::Journal(Box::new(staging.0.abort().await?)),
            // A step without room took the rest back itself.
            given_up @ (State::Journal(_) | State::Directory { .. })
                if self.published.is_none() =>
            {
                given_up
            }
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
                checkpoint.discard().await?;
            }
            match self.take_state() {
                State::Journal(journal) => journal.close().await?,
                State::Installing(staging) => staging.0.abort().await?.close().await?,
                State::Repair(repair) => repair.abort().await?.close().await?,
                State::Directory { directory, .. } => directory.close().await?,
                State::Fenced => return Err(JournalError::Faulted),
            }
            Ok(())
        })
    }
}
