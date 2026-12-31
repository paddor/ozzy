//! Work accounting: the slots a writer or client still owns.

use ozzy_proto::NodeId;

#[cfg(test)]
use super::BatchState;
use super::NativeIntake;

impl NativeIntake {
    /// Writer opens and refusals of this client that still own a slot.
    /// APPENDs count against their writer instead.
    pub fn client_work(&self, node: NodeId) -> usize {
        let stride = self.stride();
        let opens = self
            .writers
            .assigned_to(node)
            .filter(|&writer| self.slots[writer * stride].active())
            .count();
        opens + usize::from(self.rejection_active(node)) + self.progress_work(node)
    }

    /// Whether the client's rejection slot owns a proposal or a reply.
    fn rejection_active(&self, node: NodeId) -> bool {
        self.writers
            .assigned_rejection(node, self.stride())
            .is_some_and(|slot| slot < self.slots.len() && self.slots[slot].active())
    }

    /// Pending proposals and replies remain bounded by startup slots.
    #[cfg(test)]
    pub(crate) fn has_work(&self) -> bool {
        debug_assert_eq!(
            self.busy,
            self.slots
                .used(0..self.slots.len())
                .filter(|(_, slot)| slot.active() || slot.batch.is_some())
                .count()
        );
        debug_assert!((0..self.slots.len()).all(|index| {
            self.slots[index].active() == (self.active[index / 64] & 1 << (index % 64) != 0)
        }));
        debug_assert_eq!(
            self.progress_held,
            self.slots
                .used(0..self.slots.len())
                .filter(|(_, slot)| {
                    slot.batch
                        .as_ref()
                        .is_some_and(|batched| matches!(batched.state, BatchState::Held { .. }))
                })
                .count()
        );
        self.busy != 0
    }
}
