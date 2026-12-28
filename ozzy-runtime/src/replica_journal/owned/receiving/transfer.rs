use super::{
    AppendBuffer, GroupJournal, JournalError, Lacked, PublishedRecovery, ReceivingCheckpoint,
    RecoveringJournal, RecoveryDirectory, RecoveryError, RecoveryPlan, RecoveryTicket,
    SealedRepair, State, SuffixInstaller, SuffixStreamLimits, TransferMemory,
};
use crate::replica_journal::owned::{install::stage_chunks, prefix};
use crate::replica_journal::receiving::CheckpointProgress;
use crate::replica_journal::{InstallationConfig, ReceivedChunk, authority, authority::position};
use ozzy_journal_segment::{
    NoRoom, RecoveryPublication, SealedRepairLimits, SuffixReplacement, room_for_log,
};
use ozzy_proto::CheckpointId;
use ozzy_replication::recovery::CheckpointAnchor;
use ozzy_replication::{FrozenLog, Prefix, PreparedOperation, RecoveredState, Scope};

/// A step of a transfer, or why the device had no room for it.
type Step<T> = Result<Result<T, NoRoom>, JournalError>;

/// What a repair begins as.
enum Repair {
    Begun(RecoveryPlan),
    /// The donor has another history. The whole log must be replaced.
    Refused(Box<RecoveryDirectory>),
}

impl RecoveringJournal {
    /// Start exactly one fresh-group-authorized transfer. A mismatching donor
    /// boundary selects full replacement before any sealed repair is published.
    /// `WouldBlock`, for lack of memory, changes nothing: begin again later.
    /// Nor does `NoRoom`, for lack of space on the device.
    pub async fn begin_recovery(
        &mut self,
        ticket: RecoveryTicket,
        physical: InstallationConfig,
    ) -> Result<RecoveryPlan, JournalError> {
        self.healthy()?;
        let memory = ticket
            .checkpoint()
            .map(|_| TransferMemory::take(self.arenas.memory(), &self.config.root))
            .transpose();
        self.faulted = !matches!(memory, Err(JournalError::WouldBlock));
        let memory = memory?;
        if self.attempt.is_some() {
            return Err(RecoveryError::StaleTransfer.into());
        }
        authority::recovery_ticket(
            self.config.configuration.configuration(),
            self.config.identity.replica_node_id,
            self.generations.attempt,
            &ticket,
        )?;
        let begun = Box::pin(self.begin(&ticket, physical, memory)).await?;
        self.faulted = false;
        let plan = begun.map_err(JournalError::refused)?;
        self.attempt = Some(ticket);
        Ok(plan)
    }

    async fn begin(
        &mut self,
        ticket: &RecoveryTicket,
        physical: InstallationConfig,
        memory: Option<TransferMemory>,
    ) -> Step<RecoveryPlan> {
        let limits = physical.stream_limits(&self.config.limits, self.config.append_limits)?;
        let journal = match self.take_state() {
            State::Journal(journal) => journal,
            State::Directory { directory, repair } => {
                let directory = if repair && ticket.checkpoint().is_none() {
                    let begun = self.begin_repair(directory, ticket, physical, limits);
                    match begun.await? {
                        Ok(Repair::Begun(plan)) => return Ok(Ok(plan)),
                        Ok(Repair::Refused(directory)) => directory,
                        Err(full) => return Ok(Err(full)),
                    }
                } else {
                    directory
                };
                let configuration = self.config.configuration.encode();
                let recovered = directory.recover_nonvoting(
                    &configuration,
                    self.generations.temporary,
                    self.config.limits.directory_entries,
                );
                match Box::pin(recovered).await? {
                    Ok(journal) => Box::new(journal),
                    Err(full) => {
                        let (full, directory) = full.split();
                        self.state = State::Directory { directory, repair };
                        return Ok(Err(full));
                    }
                }
            }
            _ => return Err(JournalError::Faulted),
        };
        let image = match (ticket.checkpoint(), memory) {
            (Some(anchor), Some(memory)) => Some((anchor, memory)),
            _ => None,
        };
        let replacing = Box::pin(self.begin_replacement(journal, ticket, image, physical));
        Ok(replacing.await?.map(|()| RecoveryPlan::Full))
    }

    /// Stage a full replacement of `journal` from the donor's source, from
    /// its checkpoint when the ticket names one. Without room `journal` stays
    /// as it was.
    async fn begin_replacement(
        &mut self,
        journal: Box<GroupJournal>,
        ticket: &RecoveryTicket,
        image: Option<(CheckpointAnchor, TransferMemory)>,
        physical: InstallationConfig,
    ) -> Step<()> {
        if let Some(lacked) = self.lacked.filter(|it| it.after == first_missing(ticket))
            && let Err(full) = room_for_log(&journal, lacked.bytes).await?
        {
            self.state = State::Journal(journal);
            return Ok(Err(full));
        }
        if let Some(image) = image
            && let Err(full) = self.open_image(&journal, ticket, image).await?
        {
            self.state = State::Journal(journal);
            return Ok(Err(full));
        }
        let limits = physical.stream_limits(&self.config.limits, self.config.append_limits)?;
        let replacement = SuffixReplacement {
            expected_current: journal.current(),
            protected_committed: position(Prefix::GENESIS),
            retained: position(Prefix::GENESIS),
            promised_view: ticket.scope().view,
            last_normal_view: ticket.scope().view,
            committed: position(ticket.committed()),
            writer_generation: ticket.generation(),
            segment_capacity: physical.segment_capacity,
            body_encoding: physical.body_encoding,
        };
        let configuration = self.config.configuration.encode();
        let request = ozzy_journal_segment::SuffixRequest {
            replacement,
            accepted: position(ticket.source().accepted),
            limits,
        };
        let begun = if let Some(anchor) = ticket.checkpoint() {
            let anchor = ozzy_journal_segment::CheckpointRecovery {
                predecessor: position(anchor.predecessor),
                position: position(anchor.position),
            };
            journal
                .begin_checkpoint_replacement(&configuration, request, anchor)
                .await?
        } else {
            journal
                .begin_recovery_replacement(&configuration, request)
                .await?
        };
        match begun {
            Ok(staging) => {
                self.state = State::Installing(Box::new((staging, limits)));
                Ok(Ok(()))
            }
            Err(full) => {
                if let Some(checkpoint) = self.checkpoint.take() {
                    checkpoint.discard().await?;
                }
                let (full, journal) = full.split();
                self.state = State::Journal(journal);
                Ok(Err(full))
            }
        }
    }

    /// Create the private file for the image of the ticket's checkpoint.
    async fn open_image(
        &mut self,
        journal: &GroupJournal,
        ticket: &RecoveryTicket,
        (anchor, memory): (CheckpointAnchor, TransferMemory),
    ) -> Step<()> {
        let id = CheckpointId::from_bytes(*ticket.nonce().as_bytes());
        let limits = self.config.image_limits();
        let opened = ReceivingCheckpoint::open(journal, id, anchor, &limits, memory).await?;
        Ok(opened.map(|checkpoint| self.checkpoint = Some(checkpoint)))
    }

    /// Begin to repair the sealed files of `directory`, unless the source of
    /// the ticket has another history there.
    async fn begin_repair(
        &mut self,
        directory: Box<RecoveryDirectory>,
        ticket: &RecoveryTicket,
        physical: InstallationConfig,
        limits: SuffixStreamLimits,
    ) -> Step<Repair> {
        let boundary = directory
            .manifest()
            .segments
            .last()
            .ok_or(ozzy_journal_segment::DirectoryError::MissingActiveSegment)?
            .first_chain;
        let source = ticket.source().accepted;
        let sealed_end = boundary.next_op_number() - 1;
        if sealed_end > source.op.0
            || (sealed_end == source.op.0 && boundary.previous_digest() != source.digest)
        {
            return Ok(Ok(Repair::Refused(directory)));
        }
        let begun = directory
            .begin_sealed_repair(
                &self.config.configuration.encode(),
                self.generations.attempt,
                ozzy_journal_segment::RepairSource {
                    view: ticket.scope().view,
                    accepted: position(source),
                },
                SealedRepairLimits {
                    max_segment_bytes: self.config.limits.io.max_segment_bytes,
                    max_chunk_operations: limits.max_group_operations,
                    max_chunk_body_bytes: limits.max_group_body_bytes,
                    max_staged_bytes: limits.max_staged_bytes,
                    max_orphan_probes: limits.max_orphan_probes,
                    body_encoding: physical.body_encoding,
                },
            )
            .await?;
        match begun {
            Ok(repair) => {
                let plan = RecoveryPlan::Repair(repair.pending()?);
                self.state = State::Repair(Box::new(repair));
                Ok(Ok(Repair::Begun(plan)))
            }
            Err(full) => {
                let (full, directory) = full.split();
                self.state = State::Directory {
                    directory,
                    repair: true,
                };
                Ok(Err(full))
            }
        }
    }

    /// Remember what the staged log and its image take, and `more`, which the
    /// device had no room for.
    fn lacks(&mut self, staged: u64, more: u64) {
        let Some(ticket) = self.attempt else {
            return;
        };
        let image = ticket.checkpoint().map_or(0, |anchor| anchor.state_bytes);
        self.lacked = Some(Lacked {
            after: first_missing(&ticket),
            bytes: staged.saturating_add(image).saturating_add(more),
        });
    }

    /// Write the exact next bounded range and validate into private owner state.
    /// Receipt cannot authorize history or voting before complete image adoption.
    /// `WouldBlock`, for lack of memory, takes nothing: bring the range again.
    /// `UnfitCheckpoint` takes nothing either: this copy cannot take the image,
    /// so abort. After `NoRoom` too.
    pub async fn receive_checkpoint(
        &mut self,
        ticket: RecoveryTicket,
        offset: u64,
        bytes: &[u8],
    ) -> Result<CheckpointProgress, JournalError> {
        self.healthy()?;
        self.require_ticket(&ticket)?;
        let admitted = self
            .checkpoint
            .as_mut()
            .ok_or(JournalError::HistorySourceMismatch)
            .and_then(|checkpoint| checkpoint.admit(offset, bytes).map(|()| checkpoint));
        self.faulted = !matches!(
            admitted,
            Err(JournalError::WouldBlock | JournalError::UnfitCheckpoint(_))
        );
        let received = admitted?.receive(bytes).await?;
        self.faulted = false;
        received.map_err(JournalError::refused)
    }

    /// Stage bounded bytes and return verified descriptors, not publication or
    /// voting evidence. Feed full-transfer descriptors to the live recovery core.
    /// `RetryFull` requires abandoning this repair and a fresh authorized attempt.
    /// After `NoRoom`, or `UnfitCheckpoint` for a log over the limits of this
    /// store, abort.
    pub async fn receive_chunk(
        &mut self,
        ticket: RecoveryTicket,
        mut buffer: AppendBuffer,
    ) -> Result<ReceivedChunk, JournalError> {
        self.healthy()?;
        self.faulted = true;
        self.require_ticket(&ticket)?;
        if buffer.is_empty() || !self.arenas.pool().owns(&buffer) {
            return Err(RecoveryError::StaleTransfer.into());
        }
        let mut prepared = std::mem::take(&mut buffer.prepared);
        prepared.clear();
        let operations: Vec<_> = buffer.operations().collect();
        let plan = match &mut self.state {
            State::Repair(repair) => match repair.append(&operations).await {
                Ok(Ok(())) => RecoveryPlan::Repair(repair.pending()?),
                Ok(Err(full)) => {
                    self.faulted = false;
                    return Err(JournalError::refused(full));
                }
                Err(ozzy_journal_segment::DirectoryError::RepairMismatch) => {
                    RecoveryPlan::RetryFull
                }
                Err(error) => return Err(error.into()),
            },
            State::Installing(pending) => {
                let (staging, limits) = &mut **pending;
                if let Err(full) = stage_chunks(staging, *limits, &operations).await? {
                    if !full.is_over_limit() {
                        let staged = staging.staged_bytes();
                        self.lacks(staged, self.config.limits.io.max_segment_bytes);
                    }
                    self.faulted = false;
                    return Err(JournalError::refused(full));
                }
                RecoveryPlan::Full
            }
            _ => return Err(RecoveryError::StaleTransfer.into()),
        };
        // A retry-full result contains no verified transfer progress. Preserve
        // its arena for disposal/reuse, but never expose unvalidated descriptors.
        if plan != RecoveryPlan::RetryFull {
            for operation in &operations {
                prepared.push(PreparedOperation::from_verified(
                    operation,
                    ozzy_journal::operation::canonical_body_digest(operation.body),
                ));
            }
        }
        let end = prepared
            .last()
            .map_or(Prefix::GENESIS, |operation| operation.prefix());
        drop(operations);
        buffer.prepared = prepared;
        self.faulted = false;
        Ok(ReceivedChunk {
            ticket,
            end,
            buffer,
            plan,
        })
    }

    /// Publish only complete, privately replayed history. Exact retries return
    /// the same evidence. Publication still grants no normal or bootstrap role.
    /// After `NoRoom`, abort.
    pub async fn finish_recovery(
        &mut self,
        ticket: RecoveryTicket,
    ) -> Result<PublishedRecovery, JournalError> {
        self.healthy()?;
        self.faulted = true;
        self.require_ticket(&ticket)?;
        if let Some(published) = self.published {
            self.faulted = false;
            return Ok(published);
        }
        let finished = match self.take_state() {
            State::Repair(repair) => self.finish_repair(repair, &ticket).await?,
            State::Installing(staging) => {
                Box::pin(self.finish_transfer(staging.0, &ticket)).await?
            }
            _ => return Err(RecoveryError::StaleTransfer.into()),
        };
        self.faulted = false;
        let published = finished.map_err(JournalError::refused)?;
        self.published = Some(published);
        Ok(published)
    }

    /// Publish repaired sealed files; their manifest is the recovered state.
    async fn finish_repair(
        &mut self,
        repair: Box<SealedRepair>,
        ticket: &RecoveryTicket,
    ) -> Step<PublishedRecovery> {
        let configuration = self.config.configuration.encode();
        let finished = Box::pin(repair.finish(&configuration, self.config.recovery)).await?;
        let journal = match finished {
            Ok(journal) => journal,
            Err(full) => {
                let (full, directory) = full.split();
                self.state = State::Directory {
                    directory,
                    repair: true,
                };
                return Ok(Err(full));
            }
        };
        let manifest = journal.manifest();
        let recovered = RecoveredState {
            scope: Scope {
                view: manifest.promised_view,
                ..ticket.scope()
            },
            log: FrozenLog {
                last_normal_view: manifest.last_normal_view,
                accepted: prefix(manifest.accepted),
                committed: prefix(manifest.committed),
            },
        };
        self.state = State::Journal(Box::new(journal));
        Ok(Ok(PublishedRecovery {
            ticket: *ticket,
            applied: recovered.log.committed,
            repaired: Some(recovered),
        }))
    }

    /// Select the staged log, with the checkpoint that came with it.
    async fn select_transfer(
        &mut self,
        mut staging: SuffixInstaller,
        ticket: &RecoveryTicket,
    ) -> Step<Box<GroupJournal>> {
        let indexed = staging.build_indexes(self.config.recovery.index).await?;
        let staged = staging.staged_bytes();
        let finished = if let Err(full) = indexed {
            if let Some(checkpoint) = self.checkpoint.take() {
                checkpoint.discard().await?;
            }
            Err(((full, Box::new(staging.abort().await?)), 0))
        } else if let Some(anchor) = ticket.checkpoint() {
            let checkpoint = self
                .checkpoint
                .take()
                .ok_or(JournalError::HistorySourceMismatch)?;
            let published = Box::pin(checkpoint.publish(staging)).await?;
            published.map_err(|full| (full.split(), anchor.state_bytes))
        } else {
            match Box::pin(staging.finish()).await? {
                Ok(journal) => Ok(journal),
                Err(full) => {
                    let (full, staging) = full.split();
                    Err(((full, Box::new(staging.abort().await?)), 0))
                }
            }
        };
        Ok(match finished {
            Ok(journal) => Ok(Box::new(journal)),
            Err(((full, journal), more)) => {
                self.state = State::Journal(journal);
                self.lacks(staged, more);
                Err(full)
            }
        })
    }

    /// Publish a fully transferred replacement once its replayed state
    /// commits exactly through the ticket.
    async fn finish_transfer(
        &mut self,
        staging: SuffixInstaller,
        ticket: &RecoveryTicket,
    ) -> Step<PublishedRecovery> {
        let mut journal = match Box::pin(self.select_transfer(staging, ticket)).await? {
            Ok(journal) => journal,
            Err(full) => return Ok(Err(full)),
        };
        let publication = RecoveryPublication {
            current: journal.current(),
            generation: self.generations.attempt,
            view: ticket.scope().view,
            accepted: position(ticket.source().accepted),
            committed: position(ticket.committed()),
        };
        let published = journal
            .publish_recovered_configuration(
                &self.config.configuration.encode(),
                publication,
                self.config.recovery,
            )
            .await?;
        let candidate = match published {
            Ok(candidate) => candidate,
            Err(full) => {
                self.state = State::Journal(journal);
                return Ok(Err(full));
            }
        };
        if candidate.committed_images().committed().revision() != ticket.committed().op.0 {
            return Err(JournalError::CompletionMismatch);
        }
        drop(candidate);
        self.state = State::Journal(journal);
        Ok(Ok(PublishedRecovery {
            ticket: *ticket,
            applied: ticket.committed(),
            repaired: None,
        }))
    }
}

/// What the log of the ticket's source starts after.
fn first_missing(ticket: &RecoveryTicket) -> Prefix {
    let anchor = ticket.checkpoint();
    anchor.map_or(Prefix::GENESIS, |anchor| anchor.predecessor)
}
