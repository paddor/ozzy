//! What the next reconcile pass still has to do.

/// Work a pass left behind, so that `next` skips passes that would find
/// nothing.
#[derive(Debug, Default)]
pub(super) struct Pending {
    /// Owned or draining sources changed since membership last saw them.
    sources: bool,
    /// `activity` generation after which a progress pass found every owned
    /// window settled.
    settled: Option<u64>,
    /// An activation waits for a free reader slot of the links.
    slotless: bool,
}

impl Pending {
    pub(super) fn sources_changed(&mut self) {
        self.sources = true;
    }

    /// Whether membership has to see the sources again. Asked once.
    pub(super) fn take_sources(&mut self) -> bool {
        std::mem::take(&mut self.sources)
    }

    /// Whether a progress pass at `generation` would find nothing to do.
    /// Confirmations and failures of every window bump `activity`. Without
    /// either, and without a changed source, since a pass that left nothing
    /// to retire or drain, no window can have stopped or freed room.
    pub(super) fn settled(&self, generation: u64) -> bool {
        self.settled == Some(generation) && !self.sources
    }

    /// Record the progress pass at `generation`; `nothing` is left of it.
    pub(super) fn passed(&mut self, generation: u64, nothing: bool) {
        self.settled = nothing.then_some(generation);
    }

    /// Whether activations wait for a free reader slot, which no membership
    /// view announces.
    pub(super) const fn slotless(&self) -> bool {
        self.slotless
    }

    pub(super) fn set_slotless(&mut self, slotless: bool) {
        self.slotless = slotless;
    }
}
