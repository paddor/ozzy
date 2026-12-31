use super::{Install, Job, State, work::Outcome};
use crate::replica_journal::{
    self as journal, JournalError, OwnedSemaphorePermit, ReadyJournalSync,
    commands::{Done, finish_read},
    read::delivery::ReadReply,
};
use futures::FutureExt;
use std::{pin::pin, task::Poll};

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

/// Search for a message ID. It may read every retained record, so it returns
/// its command slot at once and holds a `permit` of its own, and it ends as soon
/// as nobody waits for the result or the journal closes.
pub(in crate::replica_journal) fn search(
    prepared: journal::owned::seek::PreparedSeek,
    done: Done<journal::PartitionReadCursor>,
    permit: OwnedSemaphorePermit,
) -> Job {
    let (mut reply, command) = done.into_parts();
    drop(command);
    async move {
        let result = {
            let mut work = pin!(prepared.execute());
            std::future::poll_fn(|cx| {
                if permit.semaphore().is_closed() || reply.poll_closed(cx).is_ready() {
                    return Poll::Ready(None);
                }
                work.as_mut().poll(cx).map(Some)
            })
            .await
        };
        Box::new(move |state: &mut State| match result {
            Some(result) => finish_read(reply, state.owner.complete_seek(result), permit),
            None => false,
        }) as Install
    }
    .boxed_local()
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

/// Read a part of a sealed segment for the storage check. The slow device it
/// may wait for is no reason to hold a command slot.
pub(in crate::replica_journal) fn check(
    work: journal::owned::check::PreparedCheck,
    bytes: u64,
    done: Done<journal::StorageCheck>,
) -> Job {
    let (reply, command) = done.into_parts();
    drop(command);
    async move {
        let read = work.read(bytes).await;
        Box::new(move |state: &mut State| {
            let owner = state.owner.storage_check();
            let _ = reply.send(owner.and_then(|(check, journal)| check.complete(read, journal)));
            false
        }) as Install
    }
    .boxed_local()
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
