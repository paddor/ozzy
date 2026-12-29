//! At most one detached job of a kind.

use std::{cell::Cell, rc::Rc};

/// Whether a job of one kind runs.
#[derive(Debug, Default)]
pub(super) struct Busy(Rc<Cell<bool>>);

/// Held by the running job and its result. Dropping it, also by canceling the
/// job, lets the next one start.
#[derive(Debug)]
pub(super) struct Slot(Rc<Cell<bool>>);

impl Busy {
    pub(super) fn get(&self) -> bool {
        self.0.get()
    }

    /// The slot for a job that starts now. Only when none runs.
    pub(super) fn start(&self) -> Slot {
        self.0.set(true);
        Slot(self.0.clone())
    }

    /// Whether `slot` came from here.
    pub(super) fn issued(&self, slot: &Slot) -> bool {
        Rc::ptr_eq(&self.0, &slot.0)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.0.set(false);
    }
}
