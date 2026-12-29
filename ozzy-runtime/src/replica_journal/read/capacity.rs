//! How many detached reads and searches of one partition run at a time.

use crate::replica_journal::SubmitError;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

/// Message ID searches at a time. A second one keeps a quick search from waiting
/// for a long one.
const SEARCHES: usize = 2;

#[derive(Debug)]
pub(in crate::replica_journal) struct ReadCapacity {
    reads: Arc<Semaphore>,
    searches: Arc<Semaphore>,
}

impl ReadCapacity {
    pub(in crate::replica_journal) fn new(reads: usize) -> Self {
        Self {
            reads: Arc::new(Semaphore::new(reads)),
            searches: Arc::new(Semaphore::new(SEARCHES)),
        }
    }

    /// Of a journal that has nothing to read yet.
    pub(in crate::replica_journal) fn none() -> Self {
        Self {
            reads: Arc::new(Semaphore::new(0)),
            searches: Arc::new(Semaphore::new(0)),
        }
    }

    pub(super) fn read(&self) -> Result<OwnedSemaphorePermit, SubmitError> {
        take(&self.reads)
    }

    pub(super) fn search(&self) -> Result<OwnedSemaphorePermit, SubmitError> {
        take(&self.searches)
    }

    /// Admit nothing more, and end the running searches.
    pub(in crate::replica_journal) fn close(&self) {
        self.reads.close();
        self.searches.close();
    }
}

fn take(capacity: &Arc<Semaphore>) -> Result<OwnedSemaphorePermit, SubmitError> {
    capacity.clone().try_acquire_owned().map_err(|error| {
        if matches!(error, TryAcquireError::Closed) {
            SubmitError::Stopped
        } else {
            SubmitError::Full
        }
    })
}
