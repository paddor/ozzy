//! Explicit bounded storage validation on the existing device executor.

use super::commands::Gate;
use super::shard::{jobs, work};
use super::{JournalCompletion, ReplicaJournal, SubmitError};
use ozzy_replication::driver::ValidationTicket;

/// Correlated validation completion. Carries no confirmation or repair authority.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidatedStorage {
    /// Actor must recheck this ticket before using a completion diagnostically.
    pub ticket: ValidationTicket,
    /// Exact captured source and progress through one physical segment.
    pub step: ozzy_journal_segment::StorageValidationStep,
}

impl ReplicaJournal {
    /// Schedule one storage-validation step with normal command backpressure.
    /// `budget` bounds its segment reads and how long it decodes at a time.
    ///
    /// Rereads authority metadata and a bounded segment prefix on the device executor. A full
    /// cycle retains one segment-metadata list and one segment-sized arena. Source
    /// damage fences the owner; unsettled writes or stale tickets reject only the
    /// request. Call periodically between normal work; no timer is installed here.
    pub fn validate_storage_with_budget(
        &mut self,
        ticket: ValidationTicket,
        budget: ozzy_journal_segment::StorageValidationBudget,
    ) -> Result<JournalCompletion<ValidatedStorage>, SubmitError> {
        self.command(Gate::Settled, async move |state, done, _| {
            let prepared = state.owner.prepare_storage_validation(ticket, budget).await;
            work::detach(prepared, done, jobs::validate)
        })
    }
}
