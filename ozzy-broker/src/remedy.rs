//! What an operator can do about a store this broker cannot start with.

use crate::{PartitionJournal, StartupError, journals::JournalConfig};
use std::{io, path::Path};

/// `error` for a device root without the marker of its volume.
pub(crate) fn unmarked(error: StartupError) -> StartupError {
    match error {
        StartupError::Io { path, source } if source.kind() == io::ErrorKind::NotFound => {
            let error = StartupError::Io { path, source };
            let remedy = "Mount the disk of this device. `ozzy init-volumes` prepares the \
                          devices of a new broker, `ozzy replace` one whose disk was lost";
            with(error, remedy.into())
        }
        error => error,
    }
}

/// `error` for a device root with another volume than the broker's.
pub(crate) fn foreign(error: StartupError) -> StartupError {
    let remedy = "Mount the right disk. This one belongs to another broker, or \
                  `ozzy replace` gave up its stores";
    with(error, remedy.into())
}

/// A copy of `plan`'s partition without its store at `root`.
pub(crate) fn missing(plan: &PartitionJournal, root: &Path) -> StartupError {
    let partition = &plan.placement;
    let remedy = format!(
        "Partition {partition} has no store. If its disk was lost, use `ozzy replace`; \
         otherwise start with `ozzy recover --replace {partition}` in place of `serve`"
    );
    with(
        crate::io_error(root, io::ErrorKind::NotFound.into()),
        remedy,
    )
}

/// `error` from opening the store of `plan`'s partition. Only the other
/// brokers of a group can make up for a damaged one.
pub(crate) fn unopened(plan: &PartitionJournal, error: StartupError) -> StartupError {
    if !matches!(plan.config, JournalConfig::Replicated(_))
        || !matches!(error, StartupError::Journal { .. })
    {
        return error;
    }
    let partition = &plan.placement;
    let remedy = format!(
        "If the files of partition {partition} are damaged, start with \
         `ozzy recover --quarantine {partition}` in place of `serve`: it takes them \
         from the other two brokers"
    );
    with(error, remedy)
}

/// `error` from a store of `plan`'s partition that cannot even be
/// quarantined.
pub(crate) fn unrepairable(plan: &PartitionJournal, error: StartupError) -> StartupError {
    let partition = &plan.placement;
    let remedy = format!(
        "Move this directory away and use `--replace {partition}` to take the \
         partition from the other two brokers"
    );
    with(error, remedy)
}

fn with(error: StartupError, remedy: String) -> StartupError {
    StartupError::Store {
        source: Box::new(error),
        remedy,
    }
}
