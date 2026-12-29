//! Request slots, made by their first use. Few of a partition's slots ever
//! serve a request: most clients never write to most partitions.

use super::{Batched, NativeIntakeConfig, NativeIntakeError, Pending, Reply};
use crate::{
    memory::Owner,
    replica_actor::ProposalArenas,
    replica_journal::{JournalError, ProposalBuffer},
};
use std::ops::{Index, IndexMut, Range};

/// What the arenas of a partition's request slots come from: a reservation of
/// one arena per slot, and the shard memory they charge.
#[derive(Debug)]
pub struct NativeArenas {
    arenas: ProposalArenas,
    memory: Option<Memory>,
}

#[derive(Debug)]
struct Memory {
    data: Owner,
    control: Owner,
}

impl NativeArenas {
    /// Arenas that charge the partition's own bounds.
    pub const fn new(arenas: ProposalArenas) -> Self {
        Self {
            arenas,
            memory: None,
        }
    }

    /// Charge APPEND arenas to `data` and every other one to `control`.
    #[must_use]
    pub fn charged(self, data: Owner, control: Owner) -> Self {
        Self {
            memory: Some(Memory { data, control }),
            ..self
        }
    }

    /// Whether every slot of `config` has an arena, and one large enough.
    pub(super) fn cover(&self, config: &NativeIntakeConfig) -> bool {
        let Some(count) = config.required_buffers() else {
            return false;
        };
        self.arenas.available() == count
            && config.slot_kinds().all(|index| {
                config
                    .buffer_limits(index)
                    .is_some_and(|limits| self.arenas.fits(limits))
            })
    }

    fn lease(
        &mut self,
        config: &NativeIntakeConfig,
        index: usize,
    ) -> Result<ProposalBuffer, NativeIntakeError> {
        let limits = config.buffer_limits(index).ok_or(NativeIntakeError::Slot)?;
        let mut buffer = self.arenas.lease(limits).ok_or(NativeIntakeError::Slot)?;
        if let Some(memory) = &self.memory {
            let owner = if config.appends(index) {
                &memory.data
            } else {
                &memory.control
            };
            let bound: Result<(), JournalError> = buffer.bind_owner(owner);
            bound.map_err(|_| NativeIntakeError::Slot)?;
        }
        Ok(buffer)
    }
}

/// One request a partition works on.
#[derive(Debug, Default)]
pub(super) struct Slot {
    pub(super) buffer: Option<ProposalBuffer>,
    pub(super) pending: Option<Pending>,
    pub(super) reply: Option<Reply>,
    /// A prepared progress update held for, or riding in, this partition's
    /// progress proposal.
    pub(super) batch: Option<Batched>,
}

impl Slot {
    /// Whether the slot owns a proposal or a reply.
    pub(super) const fn active(&self) -> bool {
        self.pending.is_some() || self.reply.is_some()
    }

    const fn idle(&self) -> bool {
        self.buffer.is_some() && !self.active()
    }
}

/// The request slots of one partition. A slot no request used yet is only a
/// place: it reads as an idle one, and [`Self::ready`] makes it.
#[derive(Debug)]
pub(super) struct Slots {
    made: Box<[Option<Box<Slot>>]>,
    /// What a slot not made reads as. Its missing arena is never lent: see
    /// [`Self::idle`].
    blank: Slot,
    arenas: NativeArenas,
}

impl Slots {
    pub(super) fn new(count: usize, arenas: NativeArenas) -> Self {
        Self {
            made: (0..count).map(|_| None).collect(),
            blank: Slot::default(),
            arenas,
        }
    }

    pub(super) const fn len(&self) -> usize {
        self.made.len()
    }

    /// Slots some request used, each with its arena.
    #[cfg(test)]
    pub(super) fn made(&self) -> usize {
        self.made.iter().flatten().count()
    }

    /// Whether `index` owns its arena and neither a proposal nor a reply.
    pub(super) fn idle(&self, index: usize) -> bool {
        self.made[index].as_ref().is_none_or(|slot| slot.idle())
    }

    /// Whether `index` can take a request.
    pub(super) fn free(&self, index: usize) -> bool {
        self.idle(index) && self[index].batch.is_none()
    }

    /// Make slot `index` with its arena, if no request used it before.
    pub(super) fn ready(
        &mut self,
        config: &NativeIntakeConfig,
        index: usize,
    ) -> Result<(), NativeIntakeError> {
        if self.made[index].is_none() {
            let buffer = Some(self.arenas.lease(config, index)?);
            let slot = Slot {
                buffer,
                ..Slot::default()
            };
            self.made[index] = Some(Box::new(slot));
        }
        Ok(())
    }

    /// The slots of `range` that some request used.
    pub(super) fn used(&self, range: Range<usize>) -> impl Iterator<Item = (usize, &Slot)> {
        let first = range.start;
        self.made[range]
            .iter()
            .enumerate()
            .filter_map(move |(index, slot)| Some((first + index, slot.as_deref()?)))
    }
}

impl Index<usize> for Slots {
    type Output = Slot;

    fn index(&self, index: usize) -> &Slot {
        self.made[index].as_deref().unwrap_or(&self.blank)
    }
}

impl IndexMut<usize> for Slots {
    /// Only for a slot [`Slots::ready`] made: another gets no arena, and
    /// takes no request.
    fn index_mut(&mut self, index: usize) -> &mut Slot {
        debug_assert!(self.made[index].is_some(), "slot {index} has no arena");
        self.made[index].get_or_insert_default()
    }
}
