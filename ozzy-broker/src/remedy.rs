//! What an operator can do about a store this broker cannot start with.

use crate::{PartitionJournal, StartupError, journals::JournalConfig};
use ozzy_config::PartitionPlacement;
use ozzy_journal_segment::{DirectoryError, RecoveryShortage};
use ozzy_runtime::replica_journal::JournalError;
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

/// `error` for a device root with a volume of the identity `former`, which
/// `ozzy init-volumes` put away beside the one at `local`.
pub(crate) fn unmounted(error: StartupError, former: &Path, local: &Path) -> StartupError {
    let remedy = format!(
        "This disk was not mounted when `ozzy init-volumes` gave this broker new volumes. \
         To take it back, put {} in the place of {}, and mount every disk",
        former.display(),
        local.display()
    );
    with(error, remedy)
}

/// An error if any partition is among the `missing`, whose stores are not on
/// their devices, although the devices are the broker's. One that has no
/// store at all and never served is `new`: a recovery would wait for the
/// others, and theirs for this one.
pub(crate) fn none_missing(missing: &[&PartitionPlacement], new: bool) -> Result<(), StartupError> {
    let Some(first) = missing.first() else {
        return Ok(());
    };
    let device = &first.device;
    let remedy = if new {
        format!(
            "This broker has no stores yet. `ozzy format` makes those of a new broker. If it \
             served before and lost them, empty its devices and use \
             `ozzy replace --device {device}`, with one `--device` for each"
        )
    } else {
        let flags: Vec<_> = missing.iter().map(|it| format!("--replace {it}")).collect();
        let flags = flags.join(" ");
        format!(
            "Start with `ozzy recover {flags}` in place of `serve`: it takes what has no store \
             from the other two brokers. If device {device} lost more than that, empty it and \
             use `ozzy replace --device {device}`"
        )
    };
    let error = crate::io_error(&first.directory, io::ErrorKind::NotFound.into());
    Err(with(error, remedy))
}

/// `error` from opening the store of `plan`'s partition. Only the other
/// brokers of a group can make up for a damaged one.
pub(crate) fn unopened(plan: &PartitionJournal, error: StartupError) -> StartupError {
    if !matches!(plan.config, JournalConfig::Replicated(_)) || !damaged(&error) {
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
    if !damaged(&error) {
        return error;
    }
    let partition = &plan.placement;
    let remedy = format!(
        "Move this directory away and start with `ozzy recover --replace {partition}`: \
         it takes the partition from the other two brokers"
    );
    with(error, remedy)
}

/// The error of a quarantine of `plan`'s partition on a device without room
/// for a second log. Its vote is not gone yet.
pub(crate) fn no_room_to_quarantine(
    plan: &PartitionJournal,
    shortage: RecoveryShortage,
) -> StartupError {
    let partition = &plan.placement;
    let mib = |bytes: u64| bytes.div_ceil(1 << 20);
    let error = crate::io_error(&partition.directory, io::ErrorKind::StorageFull.into());
    let remedy = format!(
        "The old files of partition {partition} stay until it has recovered, which needs at \
         least {} MiB of free space on this device. It has {} MiB. Nothing changed. Make room \
         and start again. Or, if both other brokers run, move this directory to another device \
         and use `ozzy recover --replace {partition}`",
        mib(shortage.needed),
        shortage.free >> 20
    );
    with(error, remedy)
}

/// The error of a recovery to resume in `plan`'s partition, which has none.
pub(crate) fn recovered(plan: &PartitionJournal) -> StartupError {
    crate::failure(format!(
        "partition {} has recovered already. Start with `ozzy serve`, which also goes on with \
         every recovery that did not finish",
        plan.placement
    ))
}

/// Whether `error` may come from what a store holds. A store that another
/// process has open, a limit that is too low for an intact one, or a device
/// that fails, says nothing about that.
fn damaged(error: &StartupError) -> bool {
    let StartupError::Journal { source, .. } = error else {
        return false;
    };
    if source.is_over_limits() {
        return false;
    }
    let (JournalError::Io(source) | JournalError::Directory(DirectoryError::Io(source))) = source
    else {
        return true;
    };
    let kind = source.kind();
    matches!(
        kind,
        io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof | io::ErrorKind::InvalidData
    )
}

fn with(error: StartupError, remedy: String) -> StartupError {
    StartupError::Store {
        source: Box::new(error),
        remedy,
    }
}
