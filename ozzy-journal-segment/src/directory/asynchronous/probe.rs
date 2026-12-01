//! Exclusive creates that step past files canceled attempts left behind.

use crate::WriterError;
use std::io;

/// Up to `limit` names after `after`, in order, to try an exclusive create
/// under. `None` means the names ran out.
pub(super) fn names_after(after: u64, limit: usize) -> impl Iterator<Item = Option<u64>> {
    (0..limit).scan(Some(after), |name, _| {
        *name = name.and_then(|name| name.checked_add(1));
        Some(*name)
    })
}

/// An exclusive create's result, with a name some file already holds as `None`.
pub(super) trait UnlessTaken<T, E> {
    fn unless_taken(self) -> Result<Option<T>, E>;
}

impl<T> UnlessTaken<T, io::Error> for io::Result<T> {
    fn unless_taken(self) -> io::Result<Option<T>> {
        match self {
            Ok(created) => Ok(Some(created)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(None),
            Err(error) => Err(error),
        }
    }
}

impl<T> UnlessTaken<T, WriterError> for Result<T, WriterError> {
    fn unless_taken(self) -> Result<Option<T>, WriterError> {
        match self {
            Err(WriterError::Io(error)) => Err(error).unless_taken().map_err(WriterError::Io),
            created => created.map(Some),
        }
    }
}
