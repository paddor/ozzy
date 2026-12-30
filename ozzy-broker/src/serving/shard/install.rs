//! The journal of a runtime log or runtime topic partition, open to serve
//! or to recover, and its actor on the running shard.

use super::build::client_services;
use super::logs::RuntimeLogs;
use super::partitions::{ClientServices, Partition, Reach};
use super::parts::{log_channel, prepare_serving, recovering_actor, serving_actor};
use super::{Bindings, Bootstrap, State, failure};
use crate::journals::{OpenedRecovery, generation, recovery_generations};
use crate::logs::{LogSetup, group, registry};
use crate::{JournalConfig, OpenedPartition, PartitionJournal, RecoveryIntent, StartupError};
use ozzy_config::{LogRecord, LogState};
use ozzy_io::Local;
use ozzy_journal_segment::is_unmade;
use ozzy_proto::GroupId;
use ozzy_runtime::{
    frontend::{Placement, RuntimeRoute},
    log::{Log, LogPort},
    replica_actor::{LogLane, PartitionActor},
};
use std::{path::PathBuf, sync::Arc, time::Duration};

/// The journal of a recorded log.
pub(super) enum Reopened {
    /// An intact store. A replicated copy votes.
    Serving(Box<OpenedPartition>),
    /// A store that is new or unfinished. The copy stays nonvoting until
    /// it holds the log of the other two.
    Recovering(Box<OpenedRecovery>),
}

/// Open `plan` as a nonvoting copy.
async fn recover(
    io: &Local,
    plan: PartitionJournal,
    intent: RecoveryIntent,
) -> Result<Reopened, StartupError> {
    let opened = Box::pin(plan.recover(io.clone(), recovery_generations(), intent)).await?;
    Ok(Reopened::Recovering(Box::new(opened)))
}

/// Make the store of a log no copy of this broker ever voted in.
pub(super) async fn make(
    io: &Local,
    setup: &LogSetup,
    record: &LogRecord,
) -> Result<Reopened, StartupError> {
    let plan = setup.journal(record)?;
    match plan.expansion {
        Some(expansion) if expansion.newcomer => recover(io, plan, RecoveryIntent::Replace).await,
        Some(_) => Box::pin(seed(io, setup, record)).await,
        None => {
            let opened = plan.format(io.clone(), generation()).await?;
            Ok(Reopened::Serving(Box::new(opened)))
        }
    }
}

/// Make the first copy of a log on the source of an expansion, as if it had
/// held the log, still empty, as a single broker: the other two take their
/// copies from it and vote after that.
async fn seed(io: &Local, setup: &LogSetup, record: &LogRecord) -> Result<Reopened, StartupError> {
    let (alone, copy) = (setup.journal(&record.alone())?, setup.journal(record)?);
    let path = alone.placement.directory.clone();
    let made = Box::pin(alone.clone().format(io.clone(), generation())).await?;
    let closed = made.journal.shutdown().await;
    closed.map_err(|source| StartupError::Journal { path, source })?;
    Box::pin(alone.expand_store(&copy, io.clone())).await?;
    let opened = Box::pin(copy.open(io.clone(), generation())).await?;
    Ok(Reopened::Serving(Box::new(opened)))
}

/// Make the store of a replicated log as a nonvoting copy: this broker
/// may have voted in the log on a store it lost.
pub(super) async fn replace(
    io: &Local,
    setup: &LogSetup,
    record: &LogRecord,
) -> Result<Reopened, StartupError> {
    recover(io, setup.journal(record)?, RecoveryIntent::Replace).await
}

/// Open the store of a ready log. A replicated copy whose store is gone,
/// or was left half made or in the middle of a recovery, comes back
/// nonvoting. Any other store that does not open fails, and so does a lost
/// local log: nothing else holds its records. A newcomer to an expansion
/// stays one only while its first recovery is unfinished: `directory` keeps
/// the record that says so. The record on disk comes back with the store.
pub(super) async fn reopen(
    (io, setup, directory): &(Local, Arc<LogSetup>, PathBuf),
    record: &LogRecord,
) -> Result<(LogRecord, Reopened), StartupError> {
    let plan = setup.journal(record)?;
    let newcomer = plan.expansion.is_some_and(|expansion| expansion.newcomer);
    let refused = match Box::pin(plan.clone().open(io.clone(), generation())).await {
        Ok(opened) => {
            let mut record = record.clone();
            if newcomer {
                let voter = record.voter();
                match registry::publish(io, directory, &voter).await {
                    // Only a copy that recovers goes by it, and before this
                    // one does so again it has to be on disk.
                    Err(error) if error.lacks_room() => {}
                    published => {
                        published?;
                        record = voter;
                    }
                }
            }
            return Ok((record, Reopened::Serving(Box::new(opened))));
        }
        Err(refused) => refused,
    };
    if !matches!(plan.config, JournalConfig::Replicated(_)) {
        return Err(refused);
    }
    let store = &plan.placement.directory;
    let gone = !registry::holds_directory(io, store).await?;
    // It never opened, so it holds no vote of this broker.
    let unmade = !gone && is_unmade(io, store).await.unwrap_or(false);
    if unmade {
        registry::remove_tree(io, directory, store).await?;
    }
    if gone || unmade {
        let record = record.voter();
        if newcomer {
            // Before the new store: it must not pass for the first one.
            registry::publish(io, directory, &record).await?;
        }
        let copy = replace(io, setup, &record).await?;
        return Ok((record, copy));
    }
    // Only a store with the marker of an unfinished recovery resumes.
    let resumed = recover(io, plan, RecoveryIntent::Resume).await;
    let copy = resumed.map_err(|_| refused)?;
    Ok((record.clone(), copy))
}

/// What a log's actor needs beside its journal.
struct Fitting {
    id: GroupId,
    plan: PartitionJournal,
    route: Option<RuntimeRoute>,
    log: Log,
    port: LogPort,
    reach: Reach,
}

/// An actor with what the shard attaches to it.
struct Parts {
    actor: PartitionActor,
    /// Absent while the copy recovers.
    lane: Option<LogLane>,
    /// Absent while the copy recovers.
    bootstrap: Option<Bootstrap>,
    /// Absent for a log only the embedder reaches, and while the copy
    /// recovers.
    clients: Option<ClientServices>,
}

impl State {
    /// Start the actor of an open log on this shard, and publish its
    /// broker route. A log only the embedder reaches is ready with that.
    /// A topic partition returns its handle: it is ready once the
    /// dispatcher serves it to clients.
    pub(super) fn install(
        &mut self,
        runtime: &mut RuntimeLogs,
        record: &LogRecord,
        opened: Reopened,
        live: (&Bindings, Duration),
    ) -> Result<Option<Log>, StartupError> {
        let id = group(record);
        let plan = runtime.setup.journal(record)?;
        let route = runtime.setup.route(record)?;
        let (log, port) = log_channel(&plan)?;
        let reach = match &record.topic {
            Some(topic) => Reach::Clients(runtime.reach.topology(topic)),
            None => Reach::Embedder,
        };
        let fitting = Fitting {
            id,
            plan,
            route,
            log,
            port,
            reach,
        };
        match opened {
            Reopened::Serving(opened) => self.install_serving(runtime, *opened, fitting, live),
            Reopened::Recovering(opened) => {
                self.install_recovering(runtime, *opened, fitting, live)
            }
        }
    }

    /// A serving log with its bootstrap and its log service, and a topic
    /// partition's client services before that.
    fn install_serving(
        &mut self,
        runtime: &mut RuntimeLogs,
        opened: OpenedPartition,
        fitting: Fitting,
        live: (&Bindings, Duration),
    ) -> Result<Option<Log>, StartupError> {
        let mut started = serving_actor(opened, &self.memory, &self.config)?;
        prepare_serving(&mut started, &self.memory)?;
        let clients = match &fitting.reach {
            Reach::Clients(topology) => Some(client_services(
                &mut started.actor,
                &fitting.plan,
                &self.config,
                &self.memory,
                topology,
            )?),
            Reach::Embedder => {
                // Most logs idle: each keeps only what it uses.
                started.actor.shrink();
                started.buffer.shrink();
                None
            }
        };
        let lane = LogLane::new(&mut started.actor, fitting.port.limits()).map_err(failure)?;
        let parts = Parts {
            bootstrap: Some(Bootstrap::new(
                &fitting.plan,
                started.proposal,
                started.buffer,
            )),
            actor: started.actor,
            lane: Some(lane),
            clients,
        };
        self.publish_log(runtime, parts, fitting, live)
    }

    /// A nonvoting copy. Its log answers without a lane until the copy
    /// rejoins, which gives it the services of a serving log.
    fn install_recovering(
        &mut self,
        runtime: &mut RuntimeLogs,
        opened: OpenedRecovery,
        fitting: Fitting,
        live: (&Bindings, Duration),
    ) -> Result<Option<Log>, StartupError> {
        let mut actor = recovering_actor(opened, &self.memory, &self.config)?;
        actor
            .bind_receive_owner(&self.memory.replica)
            .map_err(failure)?;
        let parts = Parts {
            actor,
            lane: None,
            bootstrap: None,
            clients: None,
        };
        self.publish_log(runtime, parts, fitting, live)
    }

    fn publish_log(
        &mut self,
        runtime: &mut RuntimeLogs,
        parts: Parts,
        fitting: Fitting,
        (bindings, now): (&Bindings, Duration),
    ) -> Result<Option<Log>, StartupError> {
        let (id, incarnation) = (fitting.id, fitting.plan.incarnation);
        self.actors
            .insert(parts.actor)
            .map_err(|refused| failure(refused.error))?;
        self.actors.name(id, &fitting.plan.placement.to_string());
        self.actors
            .install_log(id, fitting.port, parts.lane)
            .map_err(failure)?;
        if let Some(clients) = parts.clients {
            let grants = self.grants.clone();
            clients.install(
                &mut self.actors,
                &self.config,
                &bindings.clients.links,
                grants,
            )?;
        }
        let clients = matches!(fitting.reach, Reach::Clients(_));
        // Running brokers created it, and led it in view 0.
        let first_leader = fitting.plan.leader(0);
        let recovery = parts.bootstrap.is_none().then_some(fitting.plan);
        self.partitions.push(Partition {
            group: id,
            incarnation,
            reach: fitting.reach,
            first_leader,
            bootstrap: parts.bootstrap,
            recovery,
            waiting: None,
        });
        if clients {
            // Client traffic can follow the dispatcher's install at once.
            let placement = Placement {
                group: id,
                partition: incarnation,
                shard: self.shard,
            };
            self.routes.insert(placement).map_err(failure)?;
        }
        if let Some(route) = fitting.route {
            if !runtime.routes.insert(route) {
                return Err(failure(format!("log {id} already has a route")));
            }
            if let Some(brokers) = &bindings.brokers {
                self.sync_group(id, brokers, now)?;
            }
        }
        if clients {
            return Ok(Some(fitting.log));
        }
        runtime.records.mark(id, LogState::Ready, Some(fitting.log));
        Ok(None)
    }

    /// Take a log's actor and its partition entry out of the shard. Client
    /// traffic that still names a topic partition is unknown from here on.
    pub(super) fn remove_log(&mut self, id: GroupId) -> Result<PartitionActor, StartupError> {
        // The publisher lets go before the actor leaves.
        if let Some(leads) = &mut self.leads {
            leads.remove(id);
        }
        self.routes.remove(id);
        let actor = self.actors.remove(id).map_err(failure)?;
        self.partitions.remove(id);
        self.synced.sessions.retain(|(group, _), _| *group != id);
        self.synced.unsynced = self.synced.unsynced.min(self.partitions.len());
        Ok(actor)
    }
}
