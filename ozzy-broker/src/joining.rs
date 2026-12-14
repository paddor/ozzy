//! A broker that joins a group expanded from a single broker.
//!
//! Such a broker formats each replicated store as a nonvoting copy. At every
//! start, a copy whose recovery has not finished resumes it, and one that
//! never voted may take the source's history on the source's word alone.
//! A store that is missing later fails the start, as on any broker. A
//! marker on the first device keeps this up across restarts.

use crate::{
    CheckedConfig, JournalConfig, JournalPlan, RecoveryIntent, StartupError, failure, files,
    io_error,
};

const MARKER: &str = "OZZY_JOINING";

fn marker(checked: &CheckedConfig) -> Result<std::path::PathBuf, StartupError> {
    checked
        .first_device_root()?
        .map(|root| root.join(MARKER))
        .ok_or_else(|| failure("a joining broker needs a device"))
}

/// Whether this broker's first device holds the marker.
pub(crate) fn joining(checked: &CheckedConfig) -> Result<bool, StartupError> {
    if checked.identity.expanded_from.is_none() || checked.first_device_root()?.is_none() {
        return Ok(false);
    }
    files::exists(&marker(checked)?)
}

/// Put the marker on the first device, durably. Its root exists.
pub(crate) fn begin(checked: &CheckedConfig) -> Result<(), StartupError> {
    let marker = marker(checked)?;
    if files::exists(&marker)? {
        return Ok(());
    }
    files::publish(&marker, "joining\n", false)
}

impl JournalPlan {
    /// Resume every recovery of a newcomer's copy that has not finished.
    /// Stores that finished theirs open as usual.
    pub(crate) fn join(mut self) -> Result<Self, StartupError> {
        for plan in &self.partitions {
            let JournalConfig::Replicated(config) = &plan.config else {
                continue;
            };
            let group = config.identity.group_id;
            if self.recovery.contains_key(&group) || !files::exists(&config.root)? {
                continue;
            }
            if ozzy_journal_segment::recovery_unfinished(&config.root)
                .map_err(|error| io_error(&config.root, error))?
            {
                self.recovery.insert(group, RecoveryIntent::Resume);
            }
        }
        Ok(self.newcomers())
    }

    /// Mark every expanded partition of this plan as a newcomer's: a copy
    /// that recovers while its store promised no later view than the
    /// expansion view takes the source's history on the source's response
    /// alone. A harness on supplied storage selects the recoveries itself.
    #[must_use]
    pub fn newcomers(mut self) -> Self {
        for partition in &mut self.partitions {
            if let Some(expansion) = &mut partition.expansion {
                expansion.newcomer = true;
            }
        }
        self
    }
}
