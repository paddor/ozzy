//! Writes and syncs that storage has yet to complete.

use super::{PendingSync, SyncEvent, present};
use crate::replica_journal::{JournalCompletion, JournalError};
use ozzy_replication::WriteTicket;
use std::collections::VecDeque;

/// Queued writes, and the one sync that can run beside them.
#[derive(Debug)]
pub(in crate::replica_actor) struct Writes {
    /// In admission order, with their body bytes.
    queued: VecDeque<(JournalCompletion<WriteTicket>, usize)>,
    sync: Option<PendingSync>,
}

/// What storage completed.
#[derive(Debug)]
pub(super) enum Settled {
    /// A write, with its body bytes.
    Write(WriteTicket, usize),
    Sync(SyncEvent),
}

impl Writes {
    pub(in crate::replica_actor) fn with_capacity(writes: usize) -> Self {
        Self {
            queued: VecDeque::with_capacity(writes),
            sync: None,
        }
    }

    pub(in crate::replica_actor) fn shrink(&mut self) {
        self.queued.shrink_to_fit();
    }

    pub(in crate::replica_actor) fn queue(
        &mut self,
        write: JournalCompletion<WriteTicket>,
        body_bytes: usize,
    ) {
        self.queued.push_back((write, body_bytes));
    }

    /// How many writes are queued.
    pub(in crate::replica_actor) fn queued(&self) -> usize {
        self.queued.len()
    }

    /// Follow `sync`. Only one runs at a time.
    pub(in crate::replica_actor) fn sync(&mut self, sync: PendingSync) {
        assert!(self.sync.is_none());
        self.sync = Some(sync);
    }

    pub(in crate::replica_actor) const fn syncing(&self) -> bool {
        self.sync.is_some()
    }

    /// Whether a sync or a queued write has yet to complete.
    pub(in crate::replica_actor) fn unsettled(&self) -> bool {
        self.syncing() || !self.queued.is_empty()
    }

    /// The next completion, of the oldest write first. Of the sync only if
    /// `syncs`: its next step needs a command slot. Never resolves without
    /// either. Dropped early, it loses nothing.
    pub(super) async fn next(&mut self, syncs: bool) -> Result<Settled, JournalError> {
        let write = self.queued.front_mut();
        let sync = self.sync.as_mut().filter(|_| syncs);
        tokio::select! {
            biased;
            ticket = present(write.map(|(write, _)| write)) => {
                let (_, body_bytes) = self
                    .queued
                    .pop_front()
                    .ok_or(JournalError::CompletionMismatch)?;
                Ok(Settled::Write(ticket?, body_bytes))
            }
            event = present(sync.map(PendingSync::wait)) => {
                self.sync = None;
                Ok(Settled::Sync(event?))
            }
        }
    }
}
