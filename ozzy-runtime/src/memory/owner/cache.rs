//! One owner's reusable blocks.

use super::Block;
use std::collections::BTreeMap;

/// Cached blocks ordered by capacity, so a lease finds the smallest fitting
/// block without visiting every cached one.
#[derive(Debug, Default)]
pub(super) struct Cache {
    /// Blocks by capacity, then by an insertion number that keeps equal
    /// capacities apart.
    blocks: BTreeMap<(usize, u64), Block>,
    inserted: u64,
    bytes: usize,
}

impl Cache {
    /// Capacity of every cached block.
    pub(super) const fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn len(&self) -> usize {
        self.blocks.len()
    }

    pub(super) fn push(&mut self, block: Block) {
        self.bytes += block.capacity;
        self.inserted += 1;
        self.blocks.insert((block.capacity, self.inserted), block);
    }

    /// The smallest block whose capacity is within `minimum..=maximum`.
    pub(super) fn take(&mut self, minimum: usize, maximum: usize) -> Option<Block> {
        let (&key, _) = self
            .blocks
            .range((minimum, 0)..=(maximum, u64::MAX))
            .next()?;
        let block = self.blocks.remove(&key)?;
        self.bytes -= block.capacity;
        Some(block)
    }

    /// Give up the largest block, which frees the most budget.
    pub(super) fn evict(&mut self) -> Option<Block> {
        let (_, block) = self.blocks.pop_last()?;
        self.bytes -= block.capacity;
        Some(block)
    }

    pub(super) fn clear(&mut self) {
        self.blocks.clear();
        self.bytes = 0;
    }
}
