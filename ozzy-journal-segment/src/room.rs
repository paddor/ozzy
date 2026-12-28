//! Lack of room as an answer. Until `CURRENT` names a staged replacement, a
//! device without room is no fault, nor is a log over the limits of its store:
//! the selected store is untouched, and the attempt's files can go.

use crate::async_files::Access;
use crate::{
    CanonicalStateRecoveryError, CheckpointError, DirectoryError, IndexBuildError,
    JournalIndexError, SuffixReplacementError, WriterError,
};
use std::{
    error::Error,
    io,
    path::{Path, PathBuf},
};

/// There was no room for a step that selected nothing.
#[derive(Debug)]
pub struct NoRoom<T = ()> {
    /// The cause: `StorageFull` or `QuotaExceeded` from the device, or
    /// `FileTooLarge` for a log over the limits of its store.
    pub error: io::Error,
    /// What the caller still holds.
    pub left: T,
}

impl<T> NoRoom<T> {
    /// Whether the log is over the limits of its store, so that more space on
    /// the device does not help.
    pub fn is_over_limit(&self) -> bool {
        self.error.kind() == io::ErrorKind::FileTooLarge
    }

    /// The lack of room, and what the caller still holds.
    pub fn split(self) -> (NoRoom, T) {
        let full = NoRoom {
            error: self.error,
            left: (),
        };
        (full, self.left)
    }

    pub(crate) fn leaving<U>(self, left: U) -> NoRoom<U> {
        NoRoom {
            error: self.error,
            left,
        }
    }
}

impl<T> From<NoRoom<T>> for SuffixReplacementError {
    fn from(full: NoRoom<T>) -> Self {
        Self::Io(full.error)
    }
}

/// The error of a step that may have found no room.
pub(crate) trait StepError: Error + Send + Sync + Sized + 'static {
    /// `StorageFull` or `QuotaExceeded` when a finished file operation
    /// reported it, or `FileTooLarge` when a limit refused to start one.
    /// Anything else is a fault, or may still run.
    fn no_room(&self) -> Option<io::ErrorKind>;
}

impl StepError for io::Error {
    fn no_room(&self) -> Option<io::ErrorKind> {
        let kind = self.kind();
        matches!(
            kind,
            io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
        )
        .then_some(kind)
    }
}

impl StepError for WriterError {
    fn no_room(&self) -> Option<io::ErrorKind> {
        match self {
            Self::Io(error) => error.no_room(),
            _ => None,
        }
    }
}

impl StepError for CheckpointError {
    fn no_room(&self) -> Option<io::ErrorKind> {
        match self {
            Self::Io(error) => error.no_room(),
            _ => None,
        }
    }
}

impl StepError for DirectoryError {
    fn no_room(&self) -> Option<io::ErrorKind> {
        match self {
            Self::Io(error) | Self::Index(IndexBuildError::Io(error)) => error.no_room(),
            Self::Writer(error) => error.no_room(),
            Self::Checkpoint(error) => error.no_room(),
            _ => None,
        }
    }
}

impl DirectoryError {
    /// Whether the device had no room for a file.
    pub fn is_full_device(&self) -> bool {
        (self.no_room()).is_some_and(|kind| kind != io::ErrorKind::FileTooLarge)
    }
}

impl CanonicalStateRecoveryError {
    /// Whether the device had no room for a file.
    pub fn is_full_device(&self) -> bool {
        (self.no_room()).is_some_and(|kind| kind != io::ErrorKind::FileTooLarge)
    }
}

impl StepError for CanonicalStateRecoveryError {
    fn no_room(&self) -> Option<io::ErrorKind> {
        match self {
            Self::Directory(error) | Self::Index(JournalIndexError::Directory(error)) => {
                error.no_room()
            }
            Self::Index(JournalIndexError::Io(error)) => error.no_room(),
            _ => None,
        }
    }
}

impl StepError for SuffixReplacementError {
    fn no_room(&self) -> Option<io::ErrorKind> {
        match self {
            Self::Io(error) => error.no_room(),
            Self::Writer(error) => error.no_room(),
            Self::Directory(error) => error.no_room(),
            Self::CheckpointBytes(error) => error.no_room(),
            Self::TooManySegments { .. } | Self::StagingQuota { .. } => {
                Some(io::ErrorKind::FileTooLarge)
            }
            _ => None,
        }
    }
}

/// Tell a step's lack of room apart from its faults.
pub(crate) fn room<T, E: StepError>(step: Result<T, E>) -> Result<Result<T, NoRoom>, E> {
    match step {
        Ok(value) => Ok(Ok(value)),
        Err(error) => match error.no_room() {
            Some(kind) => Ok(Err(NoRoom {
                error: io::Error::new(kind, error),
                left: (),
            })),
            None => Err(error),
        },
    }
}

/// The result of a step that wrote the new file at `path`, which is removed
/// again when there was no room for it.
pub(crate) async fn or_remove<T, E: StepError + From<io::Error>>(
    access: &Access,
    path: PathBuf,
    step: Result<T, E>,
) -> Result<T, E> {
    if let Err(error) = &step
        && error.no_room().is_some()
    {
        let directory = path.parent().map(Path::to_path_buf);
        access.remove_staged(path).await?;
        if let Some(directory) = directory {
            access.sync_removals(directory).await?;
        }
    }
    step
}
