//! Append arena pools: the lease permits, generation, and limits that every
//! journal owner and its actor adapter share.

use std::cell::Cell;
use std::sync::Arc;

use ozzy_replication::{JournalGeneration, PipelineLimits};
use tokio::sync::Semaphore;

use super::{AppendBuffer, JournalError, SubmitError};
use crate::memory::{Allocator, Owner};

/// A bounded pool of append arenas, all of one owner generation. Clones share
/// the permits.
#[derive(Debug, Clone)]
pub(in crate::replica_journal) struct Arenas {
    generation: JournalGeneration,
    limits: PipelineLimits,
    permits: Arc<Semaphore>,
    count: usize,
}

impl Arenas {
    pub(in crate::replica_journal) fn new(
        generation: JournalGeneration,
        limits: PipelineLimits,
        count: usize,
    ) -> Self {
        Self {
            generation,
            limits,
            permits: Arc::new(Semaphore::new(count)),
            count,
        }
    }

    /// Lease one arena of `limits`, charged to `memory`.
    pub(in crate::replica_journal) fn lease(
        &self,
        limits: PipelineLimits,
        memory: Option<Allocator>,
    ) -> Result<AppendBuffer, SubmitError> {
        let permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| SubmitError::Full)?;
        Ok(AppendBuffer::new_with_memory(
            self.generation,
            limits,
            permit,
            memory,
        ))
    }

    /// Whether `buffer` came from this pool's owner generation.
    pub(in crate::replica_journal) fn owns(&self, buffer: &AppendBuffer) -> bool {
        buffer.owner_generation() == self.generation
    }

    /// Whether every arena is back in the pool.
    pub(in crate::replica_journal) fn idle(&self) -> bool {
        self.permits.available_permits() == self.count
    }

    pub(in crate::replica_journal) const fn generation(&self) -> JournalGeneration {
        self.generation
    }

    pub(in crate::replica_journal) const fn limits(&self) -> PipelineLimits {
        self.limits
    }

    pub(in crate::replica_journal) const fn count(&self) -> usize {
        self.count
    }
}

/// A journal owner's arena pool and the shard payload owner its arenas
/// charge. The payload owner binds before the first lease.
#[derive(Debug)]
pub(in crate::replica_journal) struct OwnedArenas {
    pool: Arenas,
    memory: Option<Owner>,
    leased: Cell<bool>,
}

impl OwnedArenas {
    pub(in crate::replica_journal) fn new(
        generation: JournalGeneration,
        limits: PipelineLimits,
        count: usize,
    ) -> Self {
        Self {
            pool: Arenas::new(generation, limits, count),
            memory: None,
            leased: Cell::new(false),
        }
    }

    /// Lease one arena of the pool's full limits.
    pub(in crate::replica_journal) fn lease(&self) -> Result<AppendBuffer, SubmitError> {
        let buffer = self
            .pool
            .lease(self.pool.limits, self.memory.as_ref().map(Owner::allocator))?;
        self.leased.set(true);
        Ok(buffer)
    }

    /// Charge later arenas to `memory`. Fails once bound or leased.
    pub(in crate::replica_journal) fn bind(&mut self, memory: Owner) -> Result<(), JournalError> {
        if self.memory.is_some() || self.leased.get() {
            return Err(JournalError::Configuration);
        }
        self.memory = Some(memory);
        Ok(())
    }

    /// Charge `bytes` of working memory to the bound payload owner.
    /// `WouldBlock` while it is full.
    pub(in crate::replica_journal) fn charge(
        &self,
        bytes: usize,
    ) -> Result<Option<crate::memory::Charge>, JournalError> {
        Ok(self
            .memory
            .as_ref()
            .map(|memory| memory.try_charge(bytes))
            .transpose()?)
    }

    pub(in crate::replica_journal) const fn pool(&self) -> &Arenas {
        &self.pool
    }

    pub(in crate::replica_journal) const fn memory(&self) -> Option<&Owner> {
        self.memory.as_ref()
    }

    pub(in crate::replica_journal) fn into_memory(self) -> Option<Owner> {
        self.memory
    }
}
