//! A broker that joins a group expanded from a single broker.
//!
//! Such a broker formats no replicated store. At every start, each
//! replicated partition without a store begins as a nonvoting copy, and one
//! that a stop left in the middle of its recovery resumes. A copy that never
//! voted may take the source's history on the source's word alone; see
//! [`crate::JournalPlan::join`]. A marker on the first device keeps this up
//! across restarts.

use crate::{CheckedConfig, JournalPlan, StartupError, failure, files};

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
    /// Start every replicated partition without a store as a nonvoting copy
    /// of a newcomer, and resume every recovery a stop interrupted. Stores
    /// that finished theirs open as usual.
    pub(crate) fn join(self) -> Result<Self, StartupError> {
        Ok(self.replace_lost()?.newcomers())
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
