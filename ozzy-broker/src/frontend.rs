//! The broker's dispatchers. One thread owns the sockets that serve clients.
//! In a replicated deployment a second one owns those between the brokers, so
//! that neither traffic waits for the other.

use std::{future::Future, panic::AssertUnwindSafe, sync::Arc, time::Duration};

#[cfg(test)]
use bytes::Bytes;
use futures::FutureExt;
use omq_tokio::Context;
#[cfg(test)]
use omq_tokio::SocketType;
use ozzy_config::{BrokerPlan, Endpoints};
use ozzy_proto::NodeId;
use ozzy_runtime::security::BrokerSecurity;

use crate::StartupError;
use crate::shards::lifecycle::{Registration, State};
use crate::signal::CloseSignal;

mod arrivals;
mod followers;
mod serving;
mod sockets;
pub(crate) use arrivals::Arrivals;
pub(crate) use followers::FollowerRoutes;
pub(crate) use followers::REPAIR_LANES;
pub(crate) use serving::{BrokerFrontend, ClientFrontend, RemoteBrokers};
use sockets::{Base, BrokerBindings, ClientBindings};

/// Directional OMQ queue/frame bounds. These transport limits do not replace
/// owner-local accounting for retained backing allocations.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TransportLimits {
    /// Maximum queued messages per outbound PEER connection and per sending
    /// handle. OMQ caps the queued bytes of each connection at 16 MiB or
    /// `message_bytes`, whichever is larger.
    pub send_messages: u32,
    /// Maximum queued and retained messages per inbound PEER connection,
    /// under the same byte cap.
    pub receive_messages: u32,
    /// Maximum connections sending into one PEER socket. OMQ counts a
    /// replaced connection until its queue drains and refuses new ones while
    /// full.
    pub peers: usize,
    /// Maximum queued messages per PUB subscriber or SUB source. SUB has no
    /// byte cap, so this count bounds its memory.
    pub publication_messages: u32,
    /// Maximum accepted native message bytes.
    pub message_bytes: usize,
    /// Positive finite drain interval. OMQ zero-linger close detaches its socket
    /// task; a positive interval also waits for endpoint destruction.
    pub close_linger: Duration,
}

impl TransportLimits {
    /// PEER options with these queue, frame, and close bounds.
    fn peer(self) -> omq_tokio::Options {
        ozzy_runtime::transport::socket_options()
            .router_mandatory(true)
            .send_hwm(self.send_messages)
            .peer_send_queue_capacity(self.send_messages as usize)
            .recv_hwm(self.receive_messages)
            .peer_recv_max_messages(self.receive_messages as usize)
            .peer_max_peers(self.peers)
            .max_message_size(self.message_bytes)
            .linger(self.close_linger)
    }

    /// PEER `options` with the PUB/SUB queue bound.
    fn publications(self, options: &omq_tokio::Options) -> omq_tokio::Options {
        options
            .clone()
            .send_hwm(self.publication_messages)
            .recv_hwm(self.publication_messages)
    }
}

/// Install limits before any broker socket exists. An active shared context
/// must already match, so one embedded broker cannot alter another's budget.
pub(crate) fn configure_network(context: &Context, plan: &BrokerPlan) -> Result<(), StartupError> {
    let limit = |value: ozzy_config::ByteRateLimit| {
        omq_tokio::ByteRateLimit::new(value.bytes_per_second, value.burst_bytes)
    };
    let limits = omq_tokio::NetworkRateLimits {
        ingress: plan.omq_ingress.map(limit),
        egress: plan.omq_egress.map(limit),
    };
    if context.network_rate_limits() != limits {
        context
            .set_network_rate_limits(limits)
            .map_err(|reason| error(format!("OMQ network limits: {reason}")))?;
    }
    Ok(())
}

/// The dispatcher threads. OMQ owns its separate transport workers. Drop only
/// requests shutdown; thread and socket destruction happen on the workers.
#[derive(Debug)]
pub(crate) struct Frontend {
    state: Arc<State>,
    io_threads: usize,
}

/// What each dispatcher has, whomever its sockets serve.
#[derive(Debug)]
pub(crate) struct DispatcherContext {
    /// Persistent local broker routing identity.
    pub local: NodeId,
    /// Shared shutdown request and observation handle.
    pub shutdown: CloseSignal,
    omq: Context,
    limits: TransportLimits,
    security: Option<BrokerSecurity>,
    ready: Option<ozzy_io::Ready<()>>,
    /// Peers whose traffic this simulated broker drops.
    #[cfg(feature = "simulation")]
    pub cut: crate::serving::CutPeers,
}

impl DispatcherContext {
    fn new(base: &Base, omq: &Context, ready: ozzy_io::Ready<()>, worker: &State) -> Self {
        Self {
            local: base.local,
            shutdown: worker.stop.clone(),
            omq: omq.clone(),
            limits: base.limits,
            security: base.security.clone(),
            ready: Some(ready),
            #[cfg(feature = "simulation")]
            cut: crate::serving::CutPeers::default(),
        }
    }

    /// Publish readiness after route/session queues are installed. The factory
    /// must observe shutdown during startup and while serving. It may use !Send
    /// futures on this current-thread runtime and `LocalSet`.
    pub(crate) fn ready(&mut self) -> Result<(), StartupError> {
        self.ready
            .take()
            .ok_or_else(|| error("frontend readiness already published"))?
            .report(())
            .then_some(())
            .ok_or_else(|| error("frontend startup observer disappeared"))
    }
}

/// What the dispatchers bind and how they bound their transport.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FrontendPlan<'a> {
    /// Dispatcher placement and OMQ worker count.
    pub broker: &'a BrokerPlan,
    /// Persistent local broker routing identity.
    pub local: NodeId,
    /// Endpoints to bind, each exactly once.
    pub endpoints: &'a Endpoints,
    /// Directional OMQ queue and frame bounds of the clients' sockets.
    pub limits: TransportLimits,
    /// Those of the sockets between the brokers.
    pub broker_limits: TransportLimits,
    /// Who may subscribe to each publication socket.
    pub admission: &'a PublicationAdmission,
    /// How peers prove who they are, in a deployment with keys.
    pub security: Option<&'a BrokerSecurity>,
}

/// Who may subscribe to this broker's publications. A subscriber is its SUB's
/// routing identity, a mere claim without [`FrontendPlan::security`].
#[derive(Clone, Debug, Default)]
pub(crate) struct PublicationAdmission {
    /// Clients holding a subscription to a partition admit its live topic.
    pub readers: ozzy_runtime::frontend::ReaderGrants,
    /// Brokers that may follow this one's canonical stream.
    pub followers: std::collections::BTreeSet<NodeId>,
}

/// A frontend whose dispatchers are yet to start: the one for clients, and
/// the one for the other brokers, if there are any.
pub(crate) struct Starting {
    frontend: Frontend,
    context: Context,
    clients: (Option<u32>, Option<ClientBindings>),
    brokers: (Option<u32>, Option<BrokerBindings>),
    readiness: Vec<ozzy_io::Readiness<()>>,
    /// Keeps the frontend from being finished before its last thread starts.
    startup: Registration,
}

impl Starting {
    /// Start the dispatcher that serves clients, and bind each of their
    /// endpoints exactly once. `factory` builds its local routing state after
    /// CPU placement and all binds. It owns bounded session and routing work,
    /// never partition actors.
    pub(crate) fn clients<F, Fut>(&mut self, factory: F) -> Result<(), StartupError>
    where
        F: FnOnce(ClientFrontend) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), StartupError>> + 'static,
    {
        let bindings = self.clients.1.take();
        let bindings = bindings.ok_or_else(|| error("clients are served already"))?;
        let serve = async move |omq, ready, worker: Arc<State>| {
            let context = DispatcherContext::new(&bindings.base, &omq, ready, &worker);
            let (endpoints, grants) = (bindings.control(), bindings.grants.clone());
            let (sockets, monitor) = bindings.bind(&omq).await?;
            let frontend = ClientFrontend::new(context, &sockets, monitor, grants, endpoints);
            observed(&worker, async { factory(frontend).await }).await;
            let closed = sockets.close().await;
            worker.result().and(closed)
        };
        self.spawn("ozzy/dispatch", self.clients.0, serve)
    }

    /// Start the dispatcher that serves the other brokers, as [`Self::clients`]
    /// does for clients.
    pub(crate) fn brokers<F, Fut>(&mut self, factory: F) -> Result<(), StartupError>
    where
        F: FnOnce(BrokerFrontend) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), StartupError>> + 'static,
    {
        let bindings = self.brokers.1.take();
        let bindings = bindings.ok_or_else(|| error("no endpoints for the other brokers"))?;
        let serve = async move |omq, ready, worker: Arc<State>| {
            let context = DispatcherContext::new(&bindings.base, &omq, ready, &worker);
            let endpoint = bindings.peer.clone();
            let (sockets, monitor) = bindings.bind(&omq).await?;
            let frontend = BrokerFrontend::new(context, &sockets, monitor, endpoint);
            observed(&worker, async { factory(frontend).await }).await;
            let closed = sockets.close().await;
            worker.result().and(closed)
        };
        self.spawn("ozzy/brokers", self.brokers.0, serve)
    }

    /// Spawn a dispatcher thread: pin it, run `serve` on a current-thread
    /// runtime, and publish its exit cause before its OMQ context joins
    /// workers.
    fn spawn<F, Fut>(&mut self, name: &str, cpu: Option<u32>, serve: F) -> Result<(), StartupError>
    where
        F: FnOnce(Context, ozzy_io::Ready<()>, Arc<State>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), StartupError>> + 'static,
    {
        let context = self.context.clone();
        let worker = self.frontend.state.clone();
        let registration = Registration::new(worker.clone());
        let (thread, readiness) = ozzy_io::spawn_ready(name.into(), move |ready| {
            let result = std::panic::catch_unwind(AssertUnwindSafe(|| {
                crate::placement::pin(cpu).map_err(|failure| error(failure.to_string()))?;
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|failure| error(failure.to_string()))?;
                let serving = serve(context.clone(), ready, worker.clone());
                tokio::task::LocalSet::new().block_on(&runtime, serving)
            }))
            .unwrap_or_else(|_| Err(error("dispatcher runtime panicked")));
            if let Err(failure) = result {
                worker.fail(failure);
            } else if !worker.stop.is_closed() {
                worker.fail(error("dispatcher exited before shutdown"));
            }
            // Dropping the owned OMQ context can join its workers. Do that here,
            // after sockets close, before publishing terminal completion.
            drop(context);
            drop(registration);
        })
        .map_err(|failure| error(failure.to_string()))?;
        self.frontend.state.own(thread)?;
        self.readiness.push(readiness);
        Ok(())
    }

    /// Wait for the readiness of every dispatcher. A stop request or the exit
    /// of one first waits for all of them to finish and reports startup
    /// failure.
    pub(crate) async fn started(self) -> Result<Frontend, StartupError> {
        let Self {
            frontend,
            readiness,
            startup,
            ..
        } = self;
        drop(startup);
        tokio::select! {
            biased;
            () = frontend.state.stop.closed() => {
                frontend.closed().await?;
                return Err(error("frontend startup stopped"));
            }
            results = futures::future::join_all(readiness) => {
                if results.iter().any(Option::is_none) {
                    // The ready sender drops before its worker publishes the
                    // failure. Do not replace that cause with a stop request.
                    frontend.state.stop.closed().await;
                    frontend.closed().await?;
                    return Err(error("dispatcher exited before readiness"));
                }
            }
        }
        frontend.state.result()?;
        Ok(frontend)
    }
}

/// Wait until `serving` ends. Publish the cause and stop the other owners
/// before the caller drops its serving queues or closes transport sockets.
async fn observed(worker: &State, serving: impl Future<Output = Result<(), StartupError>>) {
    let result = AssertUnwindSafe(serving).catch_unwind().await;
    match result.unwrap_or_else(|_| Err(error("dispatcher task panicked"))) {
        Err(failure) => worker.fail(failure),
        Ok(()) if !worker.stop.is_closed() => {
            worker.fail(error("dispatcher exited before shutdown"));
        }
        Ok(()) => {}
    }
}

impl Frontend {
    /// Check `plan`. The dispatchers bind its endpoints once they start.
    ///
    /// Brokers that share `context` share OMQ workers and its inproc namespace,
    /// never dispatcher or partition state. It must exist before a dispatcher
    /// takes its affinity. One that borrows an application runtime is rejected.
    /// Network limits share its allowance and must already match the broker plan
    /// if any socket was created on it.
    pub(crate) fn prepare(
        plan: FrontendPlan<'_>,
        context: Context,
        startup: Registration,
    ) -> Result<Starting, StartupError> {
        validate(plan)?;
        let (clients, brokers) = sockets::parse(plan)?;
        // A borrowed runtime context has no I/O threads of its own.
        let io_threads = context.io_threads();
        if !(1..=256).contains(&io_threads)
            || plan
                .broker
                .omq_io_threads
                .is_some_and(|configured| configured != io_threads)
        {
            return Err(error("OMQ context worker count differs from broker plan"));
        }
        configure_network(&context, plan.broker)?;
        Ok(Starting {
            frontend: Self {
                state: startup.state(),
                io_threads,
            },
            context,
            clients: (plan.broker.dispatcher.cpu, Some(clients)),
            brokers: (plan.broker.broker_dispatcher.cpu, brokers),
            readiness: Vec::new(),
            startup,
        })
    }

    /// Number of broker-owned dispatcher threads.
    pub(crate) fn dispatcher_threads(&self) -> usize {
        self.state.threads
    }
    /// Number of OMQ-owned transport threads.
    pub(crate) fn io_threads(&self) -> usize {
        self.io_threads
    }

    /// Observe socket closure and worker destruction without blocking a caller.
    pub(crate) async fn closed(&self) -> Result<(), StartupError> {
        self.state.finished.closed().await;
        self.state.result()
    }

    /// Cancellation abandons only this observation; shutdown remains requested.
    pub(crate) async fn shutdown(&self) -> Result<(), StartupError> {
        self.request_shutdown();
        self.closed().await
    }

    pub(crate) fn request_shutdown(&self) {
        self.state.stop.close();
    }
}

impl Drop for Frontend {
    fn drop(&mut self) {
        self.state.stop.close();
    }
}

fn error(reason: impl Into<String>) -> StartupError {
    StartupError::Frontend(reason.into())
}

fn validate(plan: FrontendPlan<'_>) -> Result<(), StartupError> {
    let invalid = |limits: TransportLimits| {
        limits.send_messages == 0
            || limits.receive_messages == 0
            || limits.peers == 0
            || limits.publication_messages == 0
            || limits.message_bytes < 1024
            || limits.close_linger.is_zero()
    };
    if !(1..=256).contains(&plan.broker.owned_omq_io_threads())
        || plan.local.as_bytes() == &[0; 16]
        || invalid(plan.limits)
        || invalid(plan.broker_limits)
    {
        return Err(error("invalid frontend transport limits or identity"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
