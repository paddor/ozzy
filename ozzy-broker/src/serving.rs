//! Broker lifecycle assembled from the production shard, journal, and frontend owners.

mod beats;
mod clocks;
mod config;
mod context;
#[cfg(feature = "simulation")]
pub(crate) use context::CutPeers;
pub use context::ServingContext;
pub(crate) use context::{Alarm, Timer};
mod drain;
mod leaving;
mod logs;
pub(crate) use logs::{LogHandles, Runtime as LogRuntime};
mod outbound;
mod peers;
mod shard;

use crate::admin::Admin;
use crate::shards::lifecycle::startup_groups;
use crate::{
    ApplicationShards, CheckedConfig, DevicePools, Frontend, JournalPlan, RecoverySelection,
    StartupError, failure,
};
pub(crate) use config::{Clients, native_arenas, native_limits};
use drain::DeviceDrain;
pub use drain::StorageOwner;
use omq_tokio::Context;
use ozzy_config::BrokerIdentity;
use ozzy_runtime::{
    SecretKey,
    frontend::{DataSender, Links, Port},
};
use std::{collections::BTreeMap, sync::Arc};
use tokio::sync::{mpsc, oneshot};

/// How often a broker that replaces a lost one looks whether it is done.
const REPLACED_RETRY: std::time::Duration = std::time::Duration::from_millis(250);

/// Running broker. Dropping requests worker shutdown; explicit shutdown observes
/// journal and socket drain, followed by device completion.
#[derive(Debug)]
pub struct Broker {
    application: ApplicationShards,
    frontend: Frontend,
    devices: DeviceDrain,
    registered: Registered,
    clock: ozzy_runtime::frontend::ClockTrust,
    logs: logs::Runtime,
    replacement: crate::replacement::Replacement,
}

/// What the shards handed over at registration.
#[derive(Debug)]
struct Registered {
    /// What each shard last said of its partitions.
    standing: Vec<tokio::sync::watch::Receiver<Standing>>,
    /// Log handles by topic and partition number.
    logs: BTreeMap<(String, u32), ozzy_runtime::log::Log>,
    /// Whether every other broker had a link to this one.
    met: tokio::sync::watch::Receiver<bool>,
    leaving: leaving::Leaving,
}

/// How far a shard is with the partitions it holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Standing {
    Starting,
    /// Each of them serves clients, here or on the broker that leads it.
    Serving,
    /// And this broker's copy of each votes.
    Voting,
}

struct Registration {
    id: u32,
    standing: tokio::sync::watch::Receiver<Standing>,
    sender: DataSender,
    broker_control: DataSender,
    data: DataSender,
    replica: DataSender,
    routes: Vec<ozzy_proto::directory::RouteState>,
    /// Log handles of the shard's partitions, by topic and number.
    logs: Vec<(String, u32, ozzy_runtime::log::Log)>,
    handoff: oneshot::Sender<Binding>,
}

struct Binding {
    links: Links,
    port: Port,
}

/// Storage a broker serves on: one backend submission lane per application
/// shard, and the owner that drains its devices after both owners stop.
#[derive(Debug)]
pub struct ShardStorage<B, S> {
    /// Submission lane of each application shard.
    pub lanes: Vec<crate::ShardIo<B>>,
    /// Device lifetime owner, drained once after shutdown.
    pub owner: S,
}

impl Broker {
    /// Serve a deployment in an explicitly trusted transport domain. Native
    /// client IDs are bounded admission identities, not authentication claims.
    /// Established stores are opened; this never formats missing history.
    pub async fn start_trusted(
        checked: CheckedConfig,
        local: BrokerIdentity,
    ) -> Result<Self, StartupError> {
        Self::start(checked, local, None, &[]).await
    }

    /// Reuse an owned OMQ context for actual inproc SDK/broker integration.
    /// Broker identity, dispatcher, shards, and storage remain independent.
    pub async fn start_trusted_with_context(
        checked: CheckedConfig,
        local: BrokerIdentity,
        context: Context,
    ) -> Result<Self, StartupError> {
        Self::start(checked, local, Some(context), &[]).await
    }

    /// Serve with explicitly selected nonvoting partition recovery. Selection
    /// is validated before workers or mutations. Other partitions open normally.
    pub async fn start_recovering_trusted(
        checked: CheckedConfig,
        local: BrokerIdentity,
        selections: &[RecoverySelection],
    ) -> Result<Self, StartupError> {
        Self::start(checked, local, None, selections).await
    }

    /// Explicit recovery using the same shared OMQ context as SDKs in a harness.
    pub async fn start_recovering_trusted_with_context(
        checked: CheckedConfig,
        local: BrokerIdentity,
        selections: &[RecoverySelection],
        context: Context,
    ) -> Result<Self, StartupError> {
        Self::start(checked, local, Some(context), selections).await
    }

    /// Serve a deployment whose brokers have a `public_key`. Every peer
    /// proves its key, all traffic is encrypted, and each client has the
    /// rights of its key. `key` is this broker's. `selections` recover
    /// partitions as [`Self::start_recovering_trusted`] does.
    pub async fn start_with_key(
        checked: CheckedConfig,
        local: BrokerIdentity,
        key: SecretKey,
        selections: &[RecoverySelection],
    ) -> Result<Self, StartupError> {
        Self::start_on_devices(checked, local, (None, Some(key)), selections).await
    }

    async fn start(
        checked: CheckedConfig,
        local: BrokerIdentity,
        context: Option<Context>,
        selections: &[RecoverySelection],
    ) -> Result<Self, StartupError> {
        Self::start_on_devices(checked, local, (context, None), selections).await
    }

    async fn start_on_devices(
        checked: CheckedConfig,
        local: BrokerIdentity,
        (context, key): (Option<Context>, Option<SecretKey>),
        selections: &[RecoverySelection],
    ) -> Result<Self, StartupError> {
        require_proof(&checked, key.as_ref(), false)?;
        let replacement = crate::replacement::Replacement::load(&checked)?;
        // First, so no store of an unmounted device counts as lost.
        crate::check_volumes(&checked, &local)?;
        let journals = JournalPlan::from_trusted_deployment(&checked, &local)?
            .select_recovery(selections)?
            .resume_recovery(replacement.on())?;
        let journals = Arc::new(journals.join(&checked)?);
        journals.check_recovery_intents(crate::origins::recorded(&checked)?)?;
        crate::format::make_replicated_parents(&journals)?;
        let omq = context.unwrap_or_else(|| {
            Context::with_config_and_name(
                omq_tokio::ContextConfig {
                    io_threads: checked.plan.owned_omq_io_threads(),
                },
                "ozzy/omq",
            )
        });
        crate::frontend::configure_network(&omq, &checked.plan)?;
        let (owner, lanes) = DevicePools::start(&checked.plan)?;
        let storage = ShardStorage { lanes, owner };
        let mut context = ServingContext::from(omq);
        context.origins = crate::origins::PeerOrigins::load(&checked, &local)?
            .map(|origins| origins.replacing(replacement.lost()));
        context.replacement = replacement;
        context.key = key;
        Self::start_on_storage(checked, journals, context, storage).await
    }

    /// Serve using an externally owned file backend. The caller must provision
    /// and validate its volume bindings before this call. Partition identity and
    /// recovery preflight use the supplied backend and never format missing data.
    /// Explicit selections use the same nonvoting recovery as ordinary startup.
    /// Storage remains owned through canceled startup and shutdown observations.
    pub async fn start_trusted_with_storage<B: ozzy_io::Backend + 'static>(
        checked: CheckedConfig,
        local: BrokerIdentity,
        selections: &[RecoverySelection],
        context: impl Into<ServingContext>,
        storage: ShardStorage<B, impl StorageOwner>,
    ) -> Result<Self, StartupError> {
        let context = context.into();
        require_proof(&checked, context.key.as_ref(), context.believes())?;
        let mut journals =
            JournalPlan::from_trusted_deployment(&checked, &local)?.select_recovery(selections)?;
        // A replacement's copies may have voted before they were lost.
        if context.joining && !context.replacement.on() {
            journals = journals.newcomers();
        }
        #[cfg(feature = "simulation")]
        context.bound_held(&mut journals);
        Self::start_on_storage(checked, Arc::new(journals), context, storage).await
    }

    async fn start_on_storage<B: ozzy_io::Backend + 'static>(
        checked: CheckedConfig,
        journals: Arc<JournalPlan>,
        context: ServingContext,
        storage: ShardStorage<B, impl StorageOwner>,
    ) -> Result<Self, StartupError> {
        let replacement = context.replacement.clone();
        let (config, mut admin) = bound_config(&checked, context)?;
        let checked = Arc::new(checked);
        let (logs, catalog) = logs::Runtime::new(&checked, &config, &journals, admin.as_mut())?;
        let shards = checked.plan.shards.len();
        let (application_start, frontend_start) = startup_groups(shards);
        let devices = DeviceDrain::new(
            storage.owner,
            application_start.state(),
            frontend_start.state(),
        );
        devices.start_owners(admin, catalog).await?;
        let (send, registrations) = mpsc::channel(shards);
        let preflight = Arc::new(tokio::sync::Barrier::new(shards));
        let application = ApplicationShards::start_registered(
            &checked.plan,
            storage.lanes,
            {
                let config = config.clone();
                move |shard| {
                    shard::run(
                        shard,
                        journals.clone(),
                        config.clone(),
                        send.clone(),
                        preflight.clone(),
                    )
                }
            },
            application_start,
            !config.remote.control.is_empty(),
        );
        let frontend = start_frontend(&checked, &config, registrations, frontend_start);
        // Keep both startup observations alive: neither owner publishes ready
        // until the bounded two-way shard/frontend handoff has completed.
        let error = match futures::future::join(application, frontend).await {
            (Ok(application), Ok((frontend, registered))) => {
                return Ok(Self {
                    application,
                    frontend,
                    devices,
                    registered,
                    clock: config.clocks.trust.clone(),
                    logs,
                    replacement,
                });
            }
            (Err(error), Err(_)) => error,
            (Ok(application), Err(error)) => {
                let _ = application.shutdown().await;
                error
            }
            (Err(error), Ok((frontend, _))) => {
                let _ = frontend.shutdown().await;
                error
            }
        };
        devices.0.request();
        let _ = devices.0.closed().await;
        Err(error)
    }

    /// Number of application-shard owner threads.
    pub fn application_threads(&self) -> usize {
        self.application.thread_count()
    }
    /// Number of broker-owned dispatcher threads.
    pub fn dispatcher_threads(&self) -> usize {
        self.frontend.dispatcher_threads()
    }
    /// Number of OMQ-owned transport threads.
    pub fn io_threads(&self) -> usize {
        self.frontend.io_threads()
    }

    /// The log of partition `partition` of `topic`, on every broker that
    /// holds a copy. Its status tells whether this broker leads it.
    pub fn log(&self, topic: &str, partition: u32) -> Option<ozzy_runtime::log::Log> {
        self.registered
            .logs
            .get(&(topic.to_owned(), partition))
            .cloned()
    }

    /// Whether this broker replaces one that lost its stores and holds
    /// every replicated log it is told to create as a nonvoting copy.
    pub fn replacing(&self) -> bool {
        self.replacement.on()
    }

    /// Resolve once this broker holds every partition its configuration and
    /// its catalog name, its copy of each votes, and both other brokers know
    /// its new stores. Then
    /// [`Self::end_replacement`] may follow, unless there are logs of
    /// [`Self::create_log`]. Both other brokers must run for that.
    ///
    /// # Errors
    ///
    /// Fails when this broker stops.
    pub fn replaced(
        &self,
    ) -> impl std::future::Future<Output = Result<(), StartupError>> + Send + 'static + use<> {
        let standing = self.registered.standing.clone();
        let logs = self.logs.clone();
        let met = self.registered.met.clone();
        async move {
            let mut held = false;
            loop {
                if standing.iter().any(|shard| shard.has_changed().is_err()) {
                    return Err(failure("a shard stopped"));
                }
                let mut shards = standing.iter().map(|shard| *shard.borrow());
                if held && *met.borrow() && shards.all(|standing| standing == Standing::Voting) {
                    return Ok(());
                }
                held = held || logs.caught_up().await?;
                // Also after the last topic was created: the next look finds
                // its copies counted, which each shard does once a sweep.
                tokio::time::sleep(REPLACED_RETRY).await;
            }
        }
    }

    /// End the replacement: later logs are created as voting copies.
    ///
    /// Call it once this broker holds every log the lost one may have
    /// held, so once [`Self::replaced`] resolved and [`Self::create_log`]
    /// answered for each log that existed when this broker started. Copies
    /// of runtime logs that still recover stay nonvoting until they are done,
    /// also across a restart.
    ///
    /// # Errors
    ///
    /// Fails when the marker of the replacement cannot be removed. The
    /// replacement then goes on.
    pub fn end_replacement(&self) -> Result<(), StartupError> {
        self.replacement.end()
    }

    /// What the clock guard last concluded about this broker's clock.
    pub fn clock(&self) -> ozzy_runtime::frontend::ClockStatus {
        self.clock.status()
    }

    /// Resolve once every local partition can serve clients: it finished
    /// recovery and either bootstrapped as leader or observed a remote leader.
    /// Startup returns before that point. The observation is latched; later
    /// leader changes use ordinary client retries.
    pub fn ready(
        &self,
    ) -> impl std::future::Future<Output = Result<(), StartupError>> + Send + 'static + use<> {
        let mut shards = self.registered.standing.clone();
        async move {
            for shard in &mut shards {
                shard
                    .wait_for(|standing| *standing >= Standing::Serving)
                    .await
                    .map_err(|_| failure("shard stopped before serving"))?;
            }
            Ok(())
        }
    }

    /// Report an unexpected worker exit, then drain the remaining owners.
    pub fn closed(
        &self,
    ) -> impl std::future::Future<Output = Result<(), StartupError>> + Send + 'static + use<> {
        let drain = self.devices.0.clone();
        async move {
            tokio::select! {
                () = drain.application.finished.closed() => {},
                () = drain.frontend.finished.closed() => {},
            }
            drain.request();
            drain.closed().await
        }
    }

    /// Hand every partition this broker leads to the others, before
    /// [`Self::shutdown`]. Resolves once they serve, with the number of
    /// partitions that none of them can take. Bound the wait: a copy that is
    /// behind may take long to catch up.
    pub fn leave(&self) -> impl std::future::Future<Output = usize> + Send + 'static + use<> {
        self.registered.leaving.ask(self.application_threads())
    }

    /// Canceling this observation retains both owners' shutdown requests.
    pub fn shutdown(
        &self,
    ) -> impl std::future::Future<Output = Result<(), StartupError>> + Send + 'static + use<> {
        let drain = self.devices.0.clone();
        drain.request();
        async move { drain.closed().await }
    }
}

/// The serving configuration with the admin endpoint bound, when the
/// deployment has one.
fn bound_config(
    checked: &CheckedConfig,
    context: ServingContext,
) -> Result<(Arc<config::Config>, Option<Admin>), StartupError> {
    let replacement = context.replacement.clone();
    let mut config = config::Config::new(checked, context)?;
    let clock = config.clocks.time.sdk_clock();
    let mut admin = Admin::bind(checked, &config.omq, config.local, &config.clients, clock)?;
    if let Some(admin) = &mut admin {
        admin.replaces(replacement);
    }
    config.admin = admin.as_ref().map(Admin::hooks);
    Ok((Arc::new(config), admin))
}

/// A deployment names public keys and every broker has its own, or neither.
/// Only a simulated broker `believes` its peers without proof.
fn require_proof(
    checked: &CheckedConfig,
    key: Option<&SecretKey>,
    believes: bool,
) -> Result<(), StartupError> {
    match (checked.local_broker()?.public_key, key) {
        (None, None) => Ok(()),
        (Some(expected), Some(key)) if key.public() == expected => Ok(()),
        (Some(_), None) if believes => Ok(()),
        (Some(_), None) => Err(failure(
            "the deployment names public keys, so this broker needs its secret key",
        )),
        (Some(expected), Some(key)) => Err(failure(format!(
            "the key of this broker is {}, but the deployment names {expected}",
            key.public()
        ))),
        (None, Some(_)) => Err(failure(
            "this broker has a secret key, but the deployment names no public keys",
        )),
    }
}

/// What each of `shards` shards registers, in the order of their IDs.
async fn registered(
    shards: usize,
    mut registrations: mpsc::Receiver<Registration>,
) -> Result<Vec<Registration>, StartupError> {
    let mut registered = BTreeMap::new();
    for _ in 0..shards {
        let registration = registrations.recv().await;
        let registration = registration.ok_or_else(|| failure("shard registration ended"))?;
        if registered.insert(registration.id, registration).is_some() {
            return Err(failure("duplicate shard registration"));
        }
    }
    Ok(registered.into_values().collect())
}

/// Wait for every shard to register, then start the dispatcher. Its service
/// hands each shard its links and port before serving.
async fn start_frontend(
    checked: &CheckedConfig,
    config: &Arc<config::Config>,
    registrations: mpsc::Receiver<Registration>,
    startup: crate::shards::lifecycle::Registration,
) -> Result<(Frontend, Registered), StartupError> {
    let mut shards = registered(checked.plan.shards.len(), registrations).await?;
    let (peers, met) = peers::Peers::new(checked);
    let mut handed = Registered {
        standing: Vec::with_capacity(shards.len()),
        logs: BTreeMap::new(),
        met,
        leaving: config.leaving.clone(),
    };
    for shard in &mut shards {
        handed.standing.push(shard.standing.clone());
        for (topic, partition, log) in shard.logs.drain(..) {
            handed.logs.insert((topic, partition), log);
        }
    }
    let serving_config = config.clone();
    let factory = move |mut frontend: crate::FrontendContext| async move {
        let (mut service, handoffs) = serving_config.service(shards)?;
        serving_config.handoff(&mut service, handoffs)?;
        let others = serving_config.remote.control.keys().copied();
        frontend.sample_clock(serving_config.clocks.install(&mut service, others));
        if let Some(admin) = &serving_config.admin {
            frontend.record_arrivals(admin.arrivals());
        }
        serving_config.install_beats(&mut service);
        if let Some(origins) = &serving_config.origins {
            origins.install(&mut service);
        }
        #[cfg(feature = "simulation")]
        frontend.cut_peers(serving_config.cut.clone());
        let links = service.links();
        let served = std::pin::pin!(frontend.serve(
            service,
            serving_config.remote.clone(),
            serving_config.buffers,
            std::time::Duration::from_millis(10),
        ));
        peers.reported(served, &links).await
    };
    let admission = crate::PublicationAdmission {
        readers: config.reader_grants.clone(),
        followers: config.remote.control.keys().copied().collect(),
    };
    let plan = crate::FrontendPlan {
        broker: &checked.plan,
        local: config.local,
        endpoints: &checked.local_broker()?.endpoints,
        limits: config.transport,
        admission: &admission,
        security: config.clients.security.as_ref(),
    };
    Frontend::start_registered(plan, Some(config.omq.clone()), factory, startup)
        .await
        .map(|frontend| (frontend, handed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn either_broker_owner_preserves_the_first_failure_for_both_observers() {
        for frontend_first in [false, true] {
            let (application, frontend) = startup_groups(2);
            let application = application.state();
            let frontend = frontend.state();
            let (first, later) = if frontend_first {
                (&frontend, &application)
            } else {
                (&application, &frontend)
            };
            first.fail(StartupError::Frontend("original startup failure".into()));
            later.fail(StartupError::Runtime("secondary stopped observer".into()));
            for state in [&application, &frontend] {
                assert!(matches!(
                    state.result(),
                    Err(StartupError::Frontend(reason)) if reason == "original startup failure"
                ));
            }
        }
    }

    #[test]
    fn either_broker_owner_requests_shutdown_before_the_other_can_observe_closed_queues() {
        for frontend_first in [false, true] {
            let (application, frontend) = startup_groups(2);
            let application_state = application.state();
            let frontend_state = frontend.state();
            let stopped = if frontend_first {
                &frontend_state
            } else {
                &application_state
            };
            stopped.stop.close();
            assert!(application_state.stop.is_closed());
            assert!(frontend_state.stop.is_closed());
            drop(application);
            assert!(application_state.finished.is_closed());
            assert!(!frontend_state.finished.is_closed());
            drop(frontend);
            assert!(frontend_state.finished.is_closed());
        }
    }
}
