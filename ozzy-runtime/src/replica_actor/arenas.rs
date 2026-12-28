//! The append buffers a replica actor leases for what it receives and reads:
//! received suffixes, histories it fetches or serves, and replays to a peer.

use super::ActorError;
use crate::memory::Allocator;
use crate::replica_journal::{AppendBuffer, ReplicaJournal};

/// Up to two idle arenas, bound to the allocator the journal leased the first
/// one with. Whoever takes one brings it back through [`Self::recycle`].
#[derive(Debug)]
pub(super) struct Arenas {
    allocator: Option<Allocator>,
    first: Option<AppendBuffer>,
    /// Leased on demand when the pool allows, so a follower stages the next
    /// suffix while one waits for its admission turn.
    second: Option<AppendBuffer>,
}

impl Arenas {
    pub(super) fn new(buffer: AppendBuffer) -> Self {
        Self {
            allocator: buffer.allocator(),
            first: Some(buffer),
            second: None,
        }
    }

    pub(super) const fn ready(&self) -> bool {
        self.first.is_some()
    }

    pub(super) const fn take(&mut self) -> Option<AppendBuffer> {
        self.first.take()
    }

    /// Take an idle arena, or lease one more, and bind it to `allocator`.
    pub(super) fn take_or_lease(
        &mut self,
        journal: &ReplicaJournal,
        allocator: Option<&Allocator>,
    ) -> Result<Option<AppendBuffer>, ActorError> {
        let idle = self.first.take().or_else(|| self.second.take());
        let Some(mut buffer) = idle.or_else(|| journal.lease_append_buffer().ok()) else {
            return Ok(None);
        };
        if let Some(allocator) = allocator {
            buffer.bind_allocator(allocator)?;
        }
        Ok(Some(buffer))
    }

    /// Take the arena, bound to `allocator`, once it can stage `bytes`.
    /// Otherwise it stays, bound as before, for a retry.
    pub(super) fn take_for(
        &mut self,
        bytes: usize,
        allocator: Option<&Allocator>,
    ) -> Result<Option<AppendBuffer>, ActorError> {
        let Some(buffer) = self.first.as_mut() else {
            return Ok(None);
        };
        if let Some(allocator) = allocator {
            buffer.bind_allocator(allocator)?;
        }
        if !buffer.reserve_incoming(bytes)? {
            buffer.restore_allocator(self.allocator.as_ref())?;
            return Ok(None);
        }
        Ok(self.first.take())
    }

    pub(super) fn recycle(&mut self, mut buffer: AppendBuffer) -> Result<(), ActorError> {
        buffer.clear();
        buffer.restore_allocator(self.allocator.as_ref())?;
        if self.first.is_none() {
            self.first = Some(buffer);
        } else if self.second.is_none() {
            self.second = Some(buffer);
        }
        // Otherwise a split received suffix leased one arena more than the
        // idle slots hold; dropping it returns that lease to the pool.
        Ok(())
    }

    /// Give back what idle arenas reserved but do not use.
    pub(super) fn shrink(&mut self) {
        for buffer in [&mut self.first, &mut self.second].into_iter().flatten() {
            buffer.shrink();
        }
    }

    #[cfg(test)]
    pub(super) fn idle(&self) -> usize {
        usize::from(self.first.is_some()) + usize::from(self.second.is_some())
    }
}
