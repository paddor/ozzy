use super::{Install, Job, State, work::Outcome};
use crate::replica_journal::{
    self as journal, JournalError, OwnedSemaphorePermit, ReadyJournalSync,
    commands::{Done, finish_read},
    read::delivery::ReadReply,
};
use futures::FutureExt;

/// Run detached file work, then install its result on the owner and reply.
fn installed<R: 'static, T: 'static>(
    work: impl Future<Output = R> + 'static,
    done: Done<T>,
    complete: impl FnOnce(&mut journal::OwnedJournal, R) -> Result<T, JournalError> + 'static,
) -> Job {
    async move {
        let result = work.await;
        Box::new(move |state: &mut State| done.finish_read(complete(&mut state.owner, result)))
            as Install
    }
    .boxed_local()
}

pub(in crate::replica_journal) fn seek(
    prepared: journal::owned::seek::PreparedSeek,
    done: Done<journal::PartitionReadCursor>,
) -> Job {
    installed(
        prepared.execute(),
        done,
        journal::OwnedJournal::complete_seek,
    )
}

pub(in crate::replica_journal) fn release(
    read: journal::owned::release::ReleaseRead,
    done: Done<journal::ReleaseTurn>,
) -> Job {
    installed(
        read.execute(),
        done,
        journal::OwnedJournal::complete_release,
    )
}

/// Capture a pipelined sync on the owner and publish it as a detached job.
pub(in crate::replica_journal) fn sync(
    state: &mut State,
    ticket: ozzy_replication::SyncTicket,
    done: Done<ReadyJournalSync>,
) -> Outcome {
    let captured = (|| {
        if state.sync.is_some() {
            return Err(JournalError::CompletionMismatch);
        }
        state.sequence = state
            .sequence
            .checked_add(1)
            .ok_or(JournalError::CompletionMismatch)?;
        let work = state.owner.begin_sync(ticket)?;
        let key = journal::sync::Key {
            owner: ticket.generation(),
            sequence: state.sequence,
            ticket,
        };
        state.sync = Some(key);
        state.sync_busy = true;
        Ok((key, work))
    })();
    let (key, work) = match captured {
        Ok(captured) => captured,
        Err(error) => {
            done.finish(Err(error));
            return Outcome::done(true);
        }
    };
    Outcome::job(
        async move {
            let started_at = crate::profiling::start();
            let result = work.publish().await;
            crate::profiling::finish(crate::profiling::Stage::JournalPhysicalSync, started_at);
            Box::new(move |state: &mut State| {
                let result = if state.sync == Some(key) {
                    state
                        .owner
                        .complete_sync(result)
                        .map(|_| ReadyJournalSync(key))
                } else {
                    Err(JournalError::CompletionMismatch)
                };
                state.sync_busy = false;
                done.finish(result)
            }) as Install
        }
        .boxed_local(),
    )
}

pub(in crate::replica_journal) fn read(
    work: journal::OwnedPreparedRead,
    done: ReadReply,
    permit: OwnedSemaphorePermit,
    read_permit: OwnedSemaphorePermit,
) -> Job {
    async move {
        match done {
            ReadReply::Copied(done) => {
                let result = work.read().await;
                Box::new(move |state: &mut State| {
                    let result = state.owner.complete_read(result);
                    drop(read_permit);
                    finish_read(done, result, permit)
                }) as Install
            }
            ReadReply::Direct(done) => {
                let result = work.read_delivery().await;
                Box::new(move |state: &mut State| {
                    let result = state
                        .owner
                        .complete_delivery(result)
                        .map(journal::OwnedPartitionDelivery::into_native);
                    drop(read_permit);
                    finish_read(done, result, permit)
                }) as Install
            }
        }
    }
    .boxed_local()
}

pub(in crate::replica_journal) fn replay(
    work: journal::OwnedPreparedReplay,
    done: Done<journal::FetchedHistory>,
) -> Job {
    installed(work.read(), done, journal::OwnedJournal::complete_replay)
}

pub(in crate::replica_journal) fn donation(
    work: journal::OwnedPreparedRecoveryRead,
    done: Done<journal::FetchedHistory>,
) -> Job {
    installed(
        work.read(),
        done,
        journal::OwnedJournal::complete_recovery_read,
    )
}

pub(in crate::replica_journal) fn validate(
    work: journal::OwnedPreparedStorageValidation,
    done: Done<journal::ValidatedStorage>,
) -> Job {
    installed(
        work.validate(),
        done,
        journal::OwnedJournal::complete_storage_validation,
    )
}

/// Clean one storage class, rotating through the classes other than metadata.
pub(in crate::replica_journal) async fn cleanup(
    state: &mut State,
    ticket: ozzy_replication::driver::ValidationTicket,
    budget: ozzy_journal_segment::MaintenanceBudget,
    metadata: bool,
) -> Result<journal::OwnedCleanedStorage, JournalError> {
    use journal::OwnedStorageCleanup as Class;
    if budget.max_entries == 0 {
        return Err(JournalError::Configuration);
    }
    let kind = if metadata {
        Class::Metadata
    } else {
        let kind = [Class::Indexes, Class::Segments, Class::Checkpoints][state.cleanup_class];
        state.cleanup_class = (state.cleanup_class + 1) % 3;
        kind
    };
    state
        .owner
        .cleanup_storage(ticket, kind, budget.max_entries)
        .await
}

pub(in crate::replica_journal) fn checkpoint(
    work: journal::owned::PreparedCheckpointRead,
    done: Done<journal::recovery::RecoveryCheckpointRead>,
) -> Job {
    installed(
        work.read(),
        done,
        journal::OwnedJournal::complete_checkpoint_read,
    )
}
