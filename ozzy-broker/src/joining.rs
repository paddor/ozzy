//! A broker that joins a group expanded from a single broker.
//!
//! Such a broker formats each replicated store as a nonvoting copy. A copy
//! that never finished a recovery may take the source's history on the
//! source's word alone. A marker on the first device lists the groups whose
//! copies have not finished one since that format. Each start drops from it
//! every group whose store finished, or is missing: such a copy may have
//! voted, and a copy that voted must hear both other brokers to recover. A
//! missing store fails the start as on any broker, unless a replacement
//! makes it. The marker goes once it lists no group.

use std::collections::BTreeSet;
use std::path::PathBuf;

use ozzy_proto::GroupId;
use uuid::Uuid;

use crate::{
    CheckedConfig, JournalConfig, JournalPlan, RecoveryIntent, StartupError, failure, files,
    io_error, provisioning,
};

const MARKER: &str = "OZZY_JOINING";

/// Most bytes a listed group takes: a hyphenated UUID and a newline.
const LINE_BYTES: u64 = 37;

fn marker(checked: &CheckedConfig) -> Result<PathBuf, StartupError> {
    checked
        .first_device_root()?
        .map(|root| root.join(MARKER))
        .ok_or_else(|| failure("a joining broker needs a device"))
}

/// The groups the marker lists, or `None` without a marker.
fn listed(checked: &CheckedConfig) -> Result<Option<BTreeSet<GroupId>>, StartupError> {
    if checked.identity.expanded_from.is_none() || checked.first_device_root()?.is_none() {
        return Ok(None);
    }
    let path = marker(checked)?;
    if !files::exists(&path)? {
        return Ok(None);
    }
    let limit = (checked.plan.partitions.len() as u64 + 1) * LINE_BYTES;
    let text = provisioning::read_bounded(&path, limit)?;
    let damaged = || {
        let error = std::io::Error::new(std::io::ErrorKind::InvalidData, "damaged marker");
        io_error(&path, error)
    };
    text.lines()
        .map(|line| {
            let group = Uuid::try_parse(line).map_err(|_| damaged())?;
            Ok(GroupId::from_bytes(*group.as_bytes()))
        })
        .collect::<Result<_, _>>()
        .map(Some)
}

/// Replace the marker, durably, with one that lists `groups`, or remove it
/// when there are none.
fn write(checked: &CheckedConfig, groups: &BTreeSet<GroupId>) -> Result<(), StartupError> {
    let marker = marker(checked)?;
    if groups.is_empty() {
        files::remove_if_present(&marker)?;
        return files::sync_directory(crate::parent_directory(&marker)?);
    }
    let lines: Vec<String> = groups
        .iter()
        .map(|group| Uuid::from_bytes(*group.as_bytes()).hyphenated().to_string())
        .collect();
    files::publish(&marker, &(lines.join("\n") + "\n"), true)
}

/// Put the marker on the first device, listing every expanded group of
/// `journals`. Its root exists.
pub(crate) fn begin(checked: &CheckedConfig, journals: &JournalPlan) -> Result<(), StartupError> {
    let groups = journals
        .partitions
        .iter()
        .filter(|partition| partition.expansion.is_some())
        .filter_map(|partition| match &partition.config {
            JournalConfig::Replicated(config) => Some(config.identity.group_id),
            JournalConfig::Local(_) => None,
        })
        .collect();
    write(checked, &groups)
}

impl JournalPlan {
    /// Give the newcomer's word to every copy the marker lists that has
    /// still not finished its recovery, resuming that recovery unless
    /// another intent was selected. Every other group leaves the marker.
    pub(crate) fn join(mut self, checked: &CheckedConfig) -> Result<Self, StartupError> {
        let Some(listed) = listed(checked)? else {
            return Ok(self);
        };
        let mut kept = BTreeSet::new();
        for plan in &mut self.partitions {
            let (JournalConfig::Replicated(config), Some(expansion)) =
                (&plan.config, &mut plan.expansion)
            else {
                continue;
            };
            let group = config.identity.group_id;
            if !listed.contains(&group)
                || !files::exists(&config.root)?
                || !ozzy_journal_segment::recovery_unfinished(&config.root)
                    .map_err(|error| io_error(&config.root, error))?
            {
                continue;
            }
            kept.insert(group);
            expansion.newcomer = true;
            self.recovery.entry(group).or_insert(RecoveryIntent::Resume);
        }
        if kept != listed {
            write(checked, &kept)?;
        }
        Ok(self)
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
