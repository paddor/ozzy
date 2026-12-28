//! What one append buffer asks of the journal.

use super::{JournalError, ProducerSession};
use crate::replica_journal::{assignment, progress};

/// What a buffer holds. Clearing the buffer makes it `Canonical` again.
#[derive(Debug, Default)]
pub(in crate::replica_journal) enum Request {
    /// Operations as they came from the log, a peer, or the broker itself.
    #[default]
    Canonical,
    /// Producer APPENDs, one operation each.
    Append,
    /// One producer-less APPEND batch from the partition's one writer.
    Owner,
    /// The creation of a partition.
    Partition,
    /// A producer session to open.
    Open(Box<ProducerSession>),
    /// A consumer group's progress. More updates may ride along.
    Progress(Box<progress::Session>),
    /// A consumer group's assignment.
    Assign(Box<assignment::Session>),
}

impl Request {
    pub(in crate::replica_journal) fn open(&self) -> Option<&ProducerSession> {
        match self {
            Self::Open(session) => Some(session),
            _ => None,
        }
    }

    pub(in crate::replica_journal) fn open_mut(
        &mut self,
    ) -> Result<&mut ProducerSession, JournalError> {
        match self {
            Self::Open(session) => Ok(session),
            _ => Err(JournalError::AppendMismatch),
        }
    }

    pub(in crate::replica_journal) fn progress(&self) -> Option<&progress::Session> {
        match self {
            Self::Progress(session) => Some(session),
            _ => None,
        }
    }

    pub(in crate::replica_journal) fn progress_mut(
        &mut self,
    ) -> Result<&mut progress::Session, JournalError> {
        match self {
            Self::Progress(session) => Ok(session),
            _ => Err(JournalError::AppendMismatch),
        }
    }

    pub(in crate::replica_journal) fn assign(&self) -> Option<&assignment::Session> {
        match self {
            Self::Assign(session) => Some(session),
            _ => None,
        }
    }

    pub(in crate::replica_journal) fn assign_mut(
        &mut self,
    ) -> Result<&mut assignment::Session, JournalError> {
        match self {
            Self::Assign(session) => Ok(session),
            _ => Err(JournalError::AppendMismatch),
        }
    }
}
