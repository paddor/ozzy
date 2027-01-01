//! Runtime logs and runtime topic partitions of one shard: create and
//! delete commands from the broker handle, their storage jobs, and what is
//! opened again at start.

mod records;
mod stores;

use super::install::{self, Reopened};
use super::reach::{Arrival, Reaches};
use super::{Bindings, State, failure};
use crate::StartupError;
use crate::logs::{
    Command, CreateError, Creation, DeleteError, LogSetup, group, registry, stops::Stops,
};
use crate::replacement::Replacement;
use futures::{StreamExt, stream::FuturesUnordered};
use ozzy_config::{LogRecord, LogState};
use ozzy_io::Local;
use ozzy_proto::GroupId;
use ozzy_replication::driver::CleanStop;
use ozzy_runtime::{frontend::RuntimeRoutes, log::Log, replica_actor::PartitionActor};
use records::Records;
use std::{
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use stores::{Loaded, create, delete, discard, erase, load};
use tokio::sync::{mpsc, oneshot};

/// Commands one turn takes before it yields to the partitions.
const TURN_COMMANDS: usize = 16;
/// Logs one shard opens at once at start.
const OPENS: usize = 8;

/// A finished storage job, applied to the shard on its own thread.
enum Done {
    /// The lane for log stores, and the records found at start.
    Loaded(Result<Loaded, StartupError>),
    /// A ready log opened again at start.
    Opened {
        record: LogRecord,
        opened: Result<(LogRecord, Reopened), StartupError>,
    },
    /// What a creation left behind at a crash is gone.
    Discarded {
        id: GroupId,
        discarded: Result<(), StartupError>,
    },
    Created {
        record: LogRecord,
        opened: Result<(LogRecord, Reopened), StartupError>,
        /// For a creation that failed, whether nothing is left of it.
        discarded: Option<bool>,
        reply: oneshot::Sender<Result<(), CreateError>>,
    },
    /// The record of a ready topic partition is on disk with the topic as it
    /// is now.
    Changed {
        record: LogRecord,
        published: Result<(), StartupError>,
        reply: oneshot::Sender<Result<(), CreateError>>,
    },
    Deleted {
        id: GroupId,
        removed: Result<(), StartupError>,
        /// Absent for a deletion resumed at start.
        reply: Option<oneshot::Sender<Result<(), DeleteError>>>,
    },
}

pub(super) struct RuntimeLogs {
    pub(super) setup: Arc<LogSetup>,
    /// Where this shard's device keeps log records and stores.
    directory: PathBuf,
    /// The lane for log stores. From the load on, the lock of the device's
    /// log directory guards them as a whole.
    io: Local,
    /// What a log that finds no room to open may use.
    reserve: super::reserve::File,
    commands: mpsc::Receiver<Command>,
    pub(super) routes: RuntimeRoutes,
    /// Whether this broker replaces one that lost its stores.
    replacement: Replacement,
    pub(super) records: Records,
    jobs: FuturesUnordered<Pin<Box<dyn Future<Output = Done>>>>,
    /// Ready logs found at start that wait for their turn to open.
    unopened: Vec<LogRecord>,
    /// Start jobs in flight: the load, opens, and resumed removals.
    starting: usize,
    /// Logs opened at start that still look for their leader.
    pub(super) settling: super::waves::Settling,
    /// Logs this broker led when it last stopped cleanly.
    stops: Arc<Stops>,
    /// Topic partitions on their way into or out of clients' reach.
    pub(super) reach: Reaches,
    /// Counted down once everything recorded at start is back.
    loading: Option<ozzy_runtime::frontend::Loading>,
}

impl RuntimeLogs {
    pub(super) fn new(
        setup: Arc<LogSetup>,
        device: &str,
        commands: mpsc::Receiver<Command>,
        config: &super::Config,
        reserve: super::reserve::File,
    ) -> Result<Self, StartupError> {
        let directory = setup.directory(device)?;
        let jobs = FuturesUnordered::<Pin<Box<dyn Future<Output = Done>>>>::new();
        // The shard reads its records once it runs: its partitions hold
        // device budget that only their own turns release.
        let io = reserve.io().clone();
        let (lane, listed, locks) = (io.clone(), directory.clone(), setup.clone());
        jobs.push(Box::pin(async move {
            Done::Loaded(load(&lane, &locks, &listed).await)
        }));
        Ok(Self {
            io,
            reserve,
            directory,
            setup,
            commands,
            routes: config.logs.routes.clone(),
            replacement: config.logs.replacement.clone(),
            records: Records::new(config.logs.table.clone()),
            jobs,
            unopened: Vec::new(),
            starting: 1,
            settling: super::waves::Settling::new(),
            stops: Arc::default(),
            reach: Reaches::default(),
            loading: Some(config.logs.loading.clone()),
        })
    }

    /// Whether every log recorded at start is open again or gone, and every
    /// topic partition among them back within clients' reach.
    pub(super) fn settled(&self) -> bool {
        self.starting == 0 && self.unopened.is_empty() && self.reach.settled()
    }

    /// Tell the dispatcher, once, that this shard has everything it
    /// recorded back: a topic it does not hold from then on does not exist.
    pub(super) fn announce_settled(&mut self) {
        if self.settled()
            && let Some(loading) = self.loading.take()
        {
            loading.finish_one();
        }
    }

    /// The new log `record` is open or failed. What a failed creation left is
    /// `discarded`. One whose store opened stays as it is until a restart.
    fn created(
        &mut self,
        record: &LogRecord,
        (installed, discarded): (Result<Option<Log>, StartupError>, Option<bool>),
        reply: oneshot::Sender<Result<(), CreateError>>,
    ) {
        let arrival = installed.and_then(|log| {
            log.map(|log| Arrival::new(&self.setup, record, log))
                .transpose()
        });
        match arrival {
            // A topic partition answers once clients reach it.
            Ok(Some(arrival)) => self.reach.install(arrival, Some(reply)),
            Ok(None) => drop(reply.send(Ok(()))),
            Err(error) => {
                if let Some(discarded) = discarded {
                    self.records.failed(record, discarded);
                }
                drop(reply.send(Err(CreateError::Failed(error.to_string()))));
            }
        }
    }

    /// What a storage job of this shard works with: the lane for log
    /// stores, the setup, and the directory of records and stores.
    fn job(&self) -> (Local, Arc<LogSetup>, PathBuf) {
        (self.io.clone(), self.setup.clone(), self.directory.clone())
    }

    /// Give up the storage jobs under way, when the shard stops. The next
    /// start opens, discards, or removes the logs they worked on.
    pub(super) fn without_jobs(mut self) -> Self {
        self.jobs.clear();
        self
    }

    /// Keep the clean stops of this shard's logs for the next start.
    pub(super) async fn keep_stops(
        &self,
        shard: u32,
        stops: Vec<(GroupId, CleanStop)>,
    ) -> Result<(), StartupError> {
        let known = |(id, _): &(GroupId, CleanStop)| self.records.get(*id).is_some();
        let kept: Vec<_> = stops.into_iter().filter(known).collect();
        if kept.is_empty() {
            return Ok(());
        }
        crate::logs::stops::publish(&self.io, &self.directory, shard, &kept).await
    }
}

impl State {
    /// Sort the records found at start: ready logs wait to open, an
    /// interrupted deletion resumes, and a creation that never finished is
    /// discarded with whatever it left.
    fn recorded(
        &mut self,
        runtime: &mut RuntimeLogs,
        records: &[LogRecord],
    ) -> Result<(), StartupError> {
        for record in records {
            let id = group(record);
            // No other device's shard looks for a record here.
            runtime.setup.check(record)?;
            if runtime.setup.shard(id)? != self.shard {
                continue;
            }
            let record = record.clone();
            let (io, _, directory) = runtime.job();
            match record.state {
                LogState::Creating => {
                    // It never served or voted: nothing depends on it.
                    let stale = record.clone();
                    runtime.starting += 1;
                    runtime.jobs.push(Box::pin(async move {
                        let discarded = discard(&io, &directory, &stale).await;
                        Done::Discarded { id, discarded }
                    }));
                }
                LogState::Ready => runtime.unopened.push(record.clone()),
                LogState::Deleting => {
                    let resumed = record.clone();
                    runtime.starting += 1;
                    runtime.jobs.push(Box::pin(async move {
                        let removed = erase(&io, &directory, &resumed).await;
                        Done::Deleted {
                            id,
                            removed,
                            reply: None,
                        }
                    }));
                }
                LogState::Deleted => {}
            }
            runtime.records.add(record);
        }
        Ok(())
    }

    /// Open waiting logs, at most `OPENS` at once and within the window of
    /// logs that settle.
    fn open_waiting(runtime: &mut RuntimeLogs) {
        while runtime.starting < OPENS
            && runtime.settling.room(runtime.starting)
            && let Some(record) = runtime.unopened.pop()
        {
            let (job, reserve) = (runtime.job(), runtime.reserve.clone());
            let stop = runtime.stops.get(&group(&record)).copied();
            runtime.starting += 1;
            runtime.jobs.push(Box::pin(async move {
                let open = async || Box::pin(install::reopen(&job, &record)).await;
                let opened = reserve.for_opening(open).await;
                // The evidence left the disk before this log opened.
                let opened = opened.map(|(record, opened)| match opened {
                    Reopened::Serving(opened) => {
                        let opened = opened.stopped_cleanly(stop);
                        (record, Reopened::Serving(Box::new(opened)))
                    }
                    recovering @ Reopened::Recovering(_) => (record, recovering),
                });
                Done::Opened { record, opened }
            }));
        }
    }

    /// Whether every runtime log recorded at start is open again.
    pub(super) fn logs_settled(&self) -> bool {
        self.runtime.as_ref().is_none_or(RuntimeLogs::settled)
    }

    /// Take queued commands and apply finished storage jobs.
    pub(super) fn poll_logs(
        &mut self,
        cx: &mut Context<'_>,
        bindings: &Bindings,
        now: Duration,
    ) -> Result<(), StartupError> {
        let Some(mut runtime) = self.runtime.take() else {
            return Ok(());
        };
        let result = self.poll_runtime(&mut runtime, cx, bindings, now);
        self.runtime = Some(runtime);
        result
    }

    fn poll_runtime(
        &mut self,
        runtime: &mut RuntimeLogs,
        cx: &mut Context<'_>,
        bindings: &Bindings,
        now: Duration,
    ) -> Result<(), StartupError> {
        runtime.settling.observe(now, |log| self.log_ready(log));
        Self::open_waiting(runtime);
        self.poll_jobs(runtime, cx, bindings, now)?;
        // Commands wait until every log recorded at start is back.
        if !runtime.settled() {
            return Ok(());
        }
        for taken in 0..=TURN_COMMANDS {
            // One command's job at a time: a job holds device budget
            // while it asks for more, and a lane may run as few as two
            // jobs at once. The job that ends wakes the shard.
            if !runtime.jobs.is_empty() {
                break;
            }
            if taken == TURN_COMMANDS {
                cx.waker().wake_by_ref();
                break;
            }
            match runtime.commands.poll_recv(cx) {
                Poll::Ready(Some(Command::Create { creation, reply })) => {
                    Self::start_create(runtime, &creation, reply);
                }
                Poll::Ready(Some(Command::Delete { id, reply })) => {
                    self.start_delete(runtime, id, reply);
                }
                Poll::Ready(Some(Command::End { id, reply })) => {
                    let _ = reply.send(self.voted_end(id));
                }
                Poll::Ready(None) | Poll::Pending => break,
            }
            // Poll the job this command started, so it can wake the shard.
            self.poll_jobs(runtime, cx, bindings, now)?;
        }
        Ok(())
    }

    fn poll_jobs(
        &mut self,
        runtime: &mut RuntimeLogs,
        cx: &mut Context<'_>,
        bindings: &Bindings,
        now: Duration,
    ) -> Result<(), StartupError> {
        while let Poll::Ready(Some(done)) = runtime.jobs.poll_next_unpin(cx) {
            self.finish(runtime, done, bindings, now)?;
            Self::open_waiting(runtime);
        }
        Ok(())
    }

    /// Create the log of `creation`, or record the newer topic of a ready one.
    /// What an earlier failed creation left goes first, and one that fails now
    /// removes what it made. The reply comes when the job is done, or at once
    /// when there is nothing to do or the creation is refused.
    fn start_create(
        runtime: &mut RuntimeLogs,
        creation: &Creation,
        reply: oneshot::Sender<Result<(), CreateError>>,
    ) {
        let record = match runtime.records.admit(&runtime.setup, creation) {
            Ok(record) => record,
            Err(answer) => {
                let _ = reply.send(answer);
                return;
            }
        };
        let job = runtime.job();
        if record.state == LogState::Ready {
            runtime.jobs.push(Box::pin(async move {
                let (io, _, directory) = job;
                let published = registry::publish(&io, &directory, &record).await;
                Done::Changed {
                    record,
                    published,
                    reply,
                }
            }));
            return;
        }
        let remains = runtime.records.remains(creation.id);
        runtime.records.add(record.clone());
        let replacement = runtime.replacement.clone();
        runtime.jobs.push(Box::pin(async move {
            let (io, _, directory) = &job;
            let clean = if remains {
                discard(io, directory, &record).await
            } else {
                Ok(())
            };
            let opened = match clean {
                Ok(()) => Box::pin(create(&job, &replacement, &record)).await,
                Err(error) => Err(error),
            };
            let discarded = match &opened {
                Ok(_) => None,
                Err(_) => Some(discard(io, directory, &record).await.is_ok()),
            };
            Done::Created {
                record,
                opened,
                discarded,
                reply,
            }
        }));
    }

    /// Withdraw the log from this shard, then remove its store off the turn.
    fn start_delete(
        &mut self,
        runtime: &mut RuntimeLogs,
        id: GroupId,
        reply: oneshot::Sender<Result<(), DeleteError>>,
    ) {
        let withdrawn = match runtime.records.get(id).map(|record| record.state) {
            None => Err(Err(DeleteError::Unknown)),
            Some(LogState::Deleted) => Err(Ok(())),
            Some(LogState::Creating) if runtime.records.remains(id) => {
                runtime.records.mark(id, LogState::Deleting, None);
                Ok(None)
            }
            Some(LogState::Creating) => Err(Err(DeleteError::Busy)),
            // It is withdrawn, and the job that was to remove its store
            // failed: no command starts beside a job.
            Some(LogState::Deleting) => Ok(None),
            Some(LogState::Ready) => self.withdraw(runtime, id).map(Some).map_err(Err),
        };
        let actor = match withdrawn {
            Ok(actor) => actor,
            Err(answer) => {
                let _ = reply.send(answer);
                return;
            }
        };
        let Some(record) = runtime.records.get(id).cloned() else {
            return;
        };
        let (io, _, directory) = runtime.job();
        runtime.jobs.push(Box::pin(async move {
            let removed = delete(&io, &directory, &record, actor).await;
            Done::Deleted {
                id,
                removed,
                reply: Some(reply),
            }
        }));
    }

    /// Take the routes of the ready log `id` away, then its actor out of the
    /// shard.
    fn withdraw(
        &mut self,
        runtime: &mut RuntimeLogs,
        id: GroupId,
    ) -> Result<PartitionActor, DeleteError> {
        runtime.routes.remove(id);
        let actor = self.remove_log(id);
        let actor = actor.map_err(|error| DeleteError::Failed(error.to_string()))?;
        runtime.records.mark(id, LogState::Deleting, None);
        let record = runtime.records.get(id);
        if let Some((record, topic)) = record.and_then(|one| Some((one, one.topic.as_ref()?))) {
            // Clients lose the partition once the dispatcher lets go of it.
            let incarnation = *record.incarnation.as_bytes();
            let incarnation = ozzy_proto::PartitionIncarnation::from_bytes(incarnation);
            runtime.reach.withdraw(id, incarnation);
            runtime.reach.release(topic.id);
        }
        Ok(actor)
    }

    /// Apply a finished job. A log recorded at start that cannot come back
    /// stops the shard: it never serves without a log it may have voted in.
    fn finish(
        &mut self,
        runtime: &mut RuntimeLogs,
        done: Done,
        bindings: &Bindings,
        now: Duration,
    ) -> Result<(), StartupError> {
        match done {
            Done::Loaded(loaded) => {
                runtime.starting -= 1;
                let (io, records, stops) = loaded?;
                (runtime.io, runtime.stops) = (io, stops);
                self.recorded(runtime, &records)?;
                runtime.records.loaded();
            }
            Done::Opened { record, opened } => {
                runtime.starting -= 1;
                let opened = runtime.records.published(opened?);
                if let Some(log) = self.install(runtime, &record, opened, (bindings, now))? {
                    let arrival = Arrival::new(&runtime.setup, &record, log)?;
                    runtime.reach.install(arrival, None);
                }
                runtime.settling.opened(group(&record), now);
            }
            Done::Discarded { id, discarded } => {
                runtime.starting -= 1;
                discarded?;
                runtime.records.forget(id);
            }
            Done::Created {
                record,
                opened,
                discarded,
                reply,
            } => {
                let opened = opened.map(|opened| runtime.records.published(opened));
                let installed = opened
                    .and_then(|opened| self.install(runtime, &record, opened, (bindings, now)));
                runtime.created(&record, (installed, discarded), reply);
            }
            Done::Changed {
                record,
                published,
                reply,
            } => {
                let changed = published.and_then(|()| self.change(runtime, record));
                let failed = |error: StartupError| CreateError::Failed(error.to_string());
                let _ = reply.send(changed.map_err(failed));
            }
            Done::Deleted { id, removed, reply } => {
                if reply.is_none() {
                    runtime.starting -= 1;
                }
                if removed.is_ok() {
                    runtime.records.erased(id);
                }
                match reply {
                    Some(reply) => {
                        let failed = |error: StartupError| DeleteError::Failed(error.to_string());
                        let _ = reply.send(removed.map_err(failed));
                    }
                    // A deletion resumed at start must finish.
                    None => removed?,
                }
            }
        }
        Ok(())
    }

    /// The topic of partition `record` has other retention targets, which the
    /// partition's leader proposes to the copies, or more partitions, which
    /// its consumer groups then read.
    fn change(&mut self, runtime: &mut RuntimeLogs, record: LogRecord) -> Result<(), StartupError> {
        let id = group(&record);
        let plan = runtime.setup.journal(&record)?;
        let topic = record.topic.as_ref();
        let topology = topic.map(|topic| runtime.reach.topology(topic));
        runtime.records.change(record);
        if let Some(topology) = topology
            && let Some(partition) = self.partitions.of_mut(id)
        {
            partition.change(plan, topology.clone());
            self.actors.grow_topic(id, topology);
            self.actors.wake(id);
        }
        Ok(())
    }
}
