//! How a copy came back into its view after a restart.

/// Restart evidence a copy holds about its current view.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Resume {
    /// This copy rejoined or resumed its view after a restart, so
    /// `installed_view` describes its own log as the restart found it.
    pub(crate) rejoined: bool,
    /// A backup acknowledged in this view since it was installed here. In
    /// the expansion view, a newcomer that asked for recovery counts.
    pub(crate) backup_seen: bool,
    /// The view in which this copy, the source of an expansion, leads its
    /// group with the history it held alone. No other copy votes there.
    pub(crate) expansion: Option<u64>,
}

impl Resume {
    /// Whether `view` is the expansion view this copy leads.
    pub(crate) fn expanding(self, view: u64) -> bool {
        self.expansion == Some(view)
    }
}
