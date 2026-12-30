use super::*;
use omq_tokio::Socket;
use ozzy_config::{Affinity, Deployment, HostResources, IoBackend, QueueBudget, Shard};
use ozzy_runtime::frontend::{ReceiveBuffers, ReceiveStorage};
use std::{
    rc::Rc,
    sync::atomic::{AtomicBool, Ordering},
    task::Poll,
    time::Duration,
};
use tokio::sync::{Semaphore, oneshot};

mod admission;
mod dispatch;
mod network;
mod sessions;
pub(super) mod stopping;

fn plan() -> BrokerPlan {
    let mut deployment = Deployment::parse(include_str!(
        "../../../ozzy-config/tests/fixtures/single.toml"
    ))
    .unwrap();
    let broker = deployment.brokers.get_mut("laptop").unwrap();
    broker.devices.get_mut("ssd").unwrap().workers.backend = IoBackend::Pool;
    broker.topology.shards = [0, 7]
        .into_iter()
        .map(|id| Shard {
            id,
            device: "ssd".into(),
            affinity: Affinity::default(),
            budget: QueueBudget::default(),
        })
        .collect();
    deployment
        .validate()
        .unwrap()
        .broker_plan(
            "laptop",
            &HostResources {
                cpus: [(0, Some(0))].into(),
                memory_nodes: [0].into(),
                memory_bytes: 16 << 30,
                open_files: 1 << 20,
                linux_aio: true,
            },
        )
        .unwrap()
}

/// Those of a broker, with others beside it or on its own.
fn endpoints(brokers: bool) -> Endpoints {
    let name = ozzy_proto::RequestId::new();
    Endpoints {
        peer: format!("inproc://{name}-peer"),
        data_peer: format!("inproc://{name}-data"),
        reader_pub: format!("inproc://{name}-reader"),
        broker_peer: brokers.then(|| format!("inproc://{name}-brokers")),
        follower_pub: brokers.then(|| format!("inproc://{name}-follower")),
        admin: None,
        local: None,
        kafka: None,
        kafka_advertised: None,
    }
}

pub(super) fn limits() -> TransportLimits {
    TransportLimits {
        send_messages: 8,
        receive_messages: 8,
        peers: 8,
        publication_messages: 8,
        message_bytes: 4096,
        close_linger: Duration::from_millis(5),
    }
}

pub(super) fn local() -> NodeId {
    NodeId::from_bytes([9; 16])
}

/// Publication admission that admits no subscriber.
static NO_SUBSCRIBERS: std::sync::LazyLock<crate::PublicationAdmission> =
    std::sync::LazyLock::new(Default::default);

fn frontend_plan<'a>(plan: &'a BrokerPlan, endpoints: &'a Endpoints) -> FrontendPlan<'a> {
    FrontendPlan {
        broker: plan,
        local: local(),
        endpoints,
        limits: limits(),
        broker_limits: limits(),
        admission: &NO_SUBSCRIBERS,
        security: None,
    }
}

/// Start a frontend on a context of its own.
async fn start<F, Fut>(plan: FrontendPlan<'_>, factory: F) -> Result<Frontend, StartupError>
where
    F: FnOnce(ClientFrontend) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), StartupError>> + 'static,
{
    let config = omq_tokio::ContextConfig {
        io_threads: plan.broker.owned_omq_io_threads(),
    };
    start_on(plan, Context::with_config(config), factory).await
}

/// Start a frontend on `context`. The dispatcher for the other brokers, if the
/// plan has their endpoints, only waits for the end.
async fn start_on<F, Fut>(
    plan: FrontendPlan<'_>,
    context: Context,
    factory: F,
) -> Result<Frontend, StartupError>
where
    F: FnOnce(ClientFrontend) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), StartupError>> + 'static,
{
    let brokers = |frontend: BrokerFrontend| wait(frontend.context);
    start_both(plan, context, factory, brokers).await
}

/// Start a frontend on `context`, with a dispatcher for the other brokers if
/// the plan has their endpoints.
async fn start_both<F, Fut, G, Gut>(
    plan: FrontendPlan<'_>,
    context: Context,
    clients: F,
    brokers: G,
) -> Result<Frontend, StartupError>
where
    F: FnOnce(ClientFrontend) -> Fut + Send + 'static,
    Fut: Future<Output = Result<(), StartupError>> + 'static,
    G: FnOnce(BrokerFrontend) -> Gut + Send + 'static,
    Gut: Future<Output = Result<(), StartupError>> + 'static,
{
    let others = plan.endpoints.broker_peer.is_some();
    let startup = Registration::new(Arc::new(State::new(if others { 2 } else { 1 })));
    let mut starting = Frontend::prepare(plan, context, startup)?;
    starting.clients(clients)?;
    if others {
        starting.brokers(brokers)?;
    }
    starting.started().await
}

async fn wait(mut context: DispatcherContext) -> Result<(), StartupError> {
    context.ready()?;
    context.shutdown.closed().await;
    Ok(())
}

async fn serve(frontend: ClientFrontend) -> Result<(), StartupError> {
    wait(frontend.context).await
}

/// Receive bounds of a dispatcher that gets little.
pub(super) fn buffers() -> ReceiveBuffers {
    let envelope = ozzy_proto::data::DataLimits::default().envelope;
    let storage = ReceiveStorage::Inproc {
        payload_backing_bytes: 4096,
    };
    ReceiveBuffers::new(envelope, storage).unwrap()
}

async fn rebound(context: &Context, endpoints: &Endpoints) {
    let (clients, brokers) = sockets::parse(frontend_plan(&plan(), endpoints)).unwrap();
    let left = "frontend left a bound endpoint behind";
    let (sockets, _) = clients.bind(context).await.expect(left);
    if let Some(brokers) = brokers {
        let (sockets, _) = brokers.bind(context).await.expect(left);
        sockets.close().await.unwrap();
    }
    sockets.close().await.unwrap();
}

#[tokio::test]
async fn owned_dispatchers_run_non_send_state_and_close_all_shared_sockets() {
    let main = std::thread::current().id();
    let context = Context::new();
    let endpoints = endpoints(true);
    let (tx, rx) = oneshot::channel();
    let (between, brokers) = oneshot::channel();
    let frontend = start_both(
        frontend_plan(&plan(), &endpoints),
        context.clone(),
        move |mut frontend| {
            assert_ne!(std::thread::current().id(), main);
            assert_eq!(std::thread::current().name(), Some("ozzy/dispatch"));
            assert_eq!(
                tokio::runtime::Handle::current().runtime_flavor(),
                tokio::runtime::RuntimeFlavor::CurrentThread
            );
            let state = Rc::new(std::cell::Cell::new(0));
            async move {
                let sockets = [&frontend.peer, &frontend.data].map(|socket| (*socket).clone());
                tx.send((sockets, frontend.reader_pub.clone())).unwrap();
                let task = tokio::task::spawn_local({
                    let state = state.clone();
                    async move {
                        state.set(1);
                    }
                });
                task.await.unwrap();
                frontend.context.ready()?;
                frontend.context.shutdown.closed().await;
                assert_eq!(state.get(), 1);
                Ok(())
            }
        },
        |frontend| {
            assert_eq!(std::thread::current().name(), Some("ozzy/brokers"));
            let sockets = (frontend.peer.clone(), frontend.follower_pub.clone());
            between.send(sockets).unwrap();
            wait(frontend.context)
        },
    )
    .await
    .unwrap();
    assert_eq!(frontend.dispatcher_threads(), 2);
    assert_eq!(frontend.io_threads(), 1);
    let ([peer, data], reader) = rx.await.unwrap();
    let (broker, follower) = brokers.await.unwrap();
    frontend.shutdown().await.unwrap();
    for peer in [peer, data, broker] {
        assert!(peer.recv().await.is_err());
    }
    for socket in [reader, follower] {
        assert!(matches!(
            socket.bind("inproc://closed-clone").await,
            Err(omq_tokio::Error::Closed)
        ));
    }
    rebound(&context, &endpoints).await;
}

#[tokio::test]
async fn failed_bind_of_one_dispatcher_closes_the_endpoints_of_both_before_returning() {
    for between_brokers in [false, true] {
        let context = Context::new();
        let endpoints = endpoints(true);
        let blocker = context.socket(SocketType::Pub, omq_tokio::Options::default());
        let endpoint = if between_brokers {
            endpoints.follower_pub.as_ref().unwrap()
        } else {
            &endpoints.reader_pub
        };
        blocker.bind(endpoint).await.unwrap();
        let result = start_on(
            frontend_plan(&plan(), &endpoints),
            context.clone(),
            move |frontend| {
                assert!(between_brokers, "factory must not run after a failed bind");
                serve(frontend)
            },
        )
        .await;
        assert!(result.is_err());
        blocker.close().await.unwrap();
        rebound(&context, &endpoints).await;
    }
}

#[tokio::test]
async fn startup_error_and_synchronous_factory_panic_close_bound_sockets() {
    for panic in [false, true] {
        let context = Context::new();
        let endpoints = endpoints(true);
        let result = start_on(
            frontend_plan(&plan(), &endpoints),
            context.clone(),
            move |_| {
                assert!(!panic, "injected factory panic");
                async { Err(error("injected startup failure")) }
            },
        )
        .await
        .unwrap_err();
        let reason = result.to_string();
        assert!(
            reason.contains(if panic {
                "panicked"
            } else {
                "injected startup failure"
            }),
            "{reason}"
        );
        rebound(&context, &endpoints).await;
    }
}

#[tokio::test]
async fn canceled_shutdown_observation_preserves_drain_and_error() {
    let finish = Arc::new(Semaphore::new(0));
    let frontend = start(frontend_plan(&plan(), &endpoints(false)), {
        let finish = finish.clone();
        move |mut frontend| async move {
            frontend.context.ready()?;
            frontend.context.shutdown.closed().await;
            finish.acquire().await.unwrap().forget();
            Err(error("injected drain failure"))
        }
    })
    .await
    .unwrap();
    let mut shutdown = Box::pin(frontend.shutdown());
    assert!(futures::poll!(&mut shutdown).is_pending());
    drop(shutdown);
    finish.add_permits(1);
    assert!(
        frontend
            .closed()
            .await
            .unwrap_err()
            .to_string()
            .contains("injected drain failure")
    );
}

#[tokio::test]
async fn canceled_startup_and_drop_request_shutdown_without_waiting() {
    for ready in [false, true] {
        let plan = plan();
        let endpoints = endpoints(false);
        let context = Context::new();
        let (entered, observed) = oneshot::channel();
        let finish = Arc::new(Semaphore::new(0));
        let completed = Arc::new(AtomicBool::new(false));
        let mut startup = Box::pin(start_on(
            frontend_plan(&plan, &endpoints),
            context.clone(),
            {
                let finish = finish.clone();
                let completed = completed.clone();
                move |mut frontend| async move {
                    entered.send(()).unwrap();
                    if ready {
                        frontend.context.ready()?;
                    }
                    frontend.context.shutdown.closed().await;
                    finish.acquire().await.unwrap().forget();
                    completed.store(true, Ordering::Release);
                    Ok(())
                }
            },
        ));
        // The shard may be ready before the first poll ends.
        let started = futures::poll!(&mut startup);
        observed.await.unwrap();
        let frontend = match started {
            Poll::Ready(frontend) => Some(frontend.unwrap()),
            Poll::Pending if ready => Some(startup.as_mut().await.unwrap()),
            Poll::Pending => None,
        };
        assert_eq!(frontend.is_some(), ready);
        let state = frontend.as_ref().map(|frontend| frontend.state.clone());
        // Neither drop may wait for the blocked drain on its worker.
        drop(startup);
        drop(frontend);
        assert!(!completed.load(Ordering::Acquire));
        finish.add_permits(1);
        if let Some(state) = state {
            state.finished.closed().await;
            state.result().unwrap();
        } else {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !completed.load(Ordering::Acquire) {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
    }
}

#[tokio::test]
async fn validation_rejects_borrowed_runtime_and_bad_placement_before_factory() {
    let plan = plan();
    let endpoints = endpoints(false);
    assert!(
        start_on(frontend_plan(&plan, &endpoints), Context::current(), serve)
            .await
            .is_err()
    );
    let mut plan = plan;
    plan.dispatcher = Affinity {
        cpu: Some(u32::MAX),
        numa_node: None,
    };
    assert!(
        start(frontend_plan(&plan, &endpoints), serve)
            .await
            .is_err()
    );
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn dispatcher_affinity_precedes_factory_and_leaves_coordinator_unchanged() {
    use rustix::thread::{CpuSet, sched_getaffinity};
    let inherited = sched_getaffinity(None).unwrap();
    let cpu = (0..CpuSet::MAX_CPU)
        .find(|&cpu| inherited.is_set(cpu))
        .unwrap();
    let mut plan = plan();
    plan.dispatcher.cpu = Some(cpu as u32);
    let frontend = start(frontend_plan(&plan, &endpoints(false)), move |context| {
        let actual = sched_getaffinity(None).unwrap();
        assert_eq!(
            (0..CpuSet::MAX_CPU)
                .filter(|&cpu| actual.is_set(cpu))
                .collect::<Vec<_>>(),
            [cpu]
        );
        serve(context)
    })
    .await
    .unwrap();
    assert_eq!(sched_getaffinity(None).unwrap(), inherited);
    frontend.shutdown().await.unwrap();
}
