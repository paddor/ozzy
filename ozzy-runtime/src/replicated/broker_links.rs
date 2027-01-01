//! Two SDK PEER sockets across all brokers, control/replies and data/replay,
//! plus two more for each writer lane on another SDK owner.

use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock},
    time::Duration,
};

use arc_swap::ArcSwapOption;
use bytes::Bytes;
use omq_tokio::IdentitySocket;
use ozzy_proto::{
    LinkSessionId, NodeId, RequestId, TopicId, append::Policy, data::DataLimits, handshake,
    producer,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, oneshot};

use super::WriterRuntime;
use crate::{
    frontend::{LinkIds, LinkSessions},
    peer_sessions::Established,
    signal::{CloseSignal, StateSignal},
    topic_metadata::TopicMetadata,
};

mod clock;
mod config;
use config::validate;
pub use config::{BrokerAddress, BrokerLinksConfig};
mod groups;
mod lanes;
mod startup;
pub use clock::{ClockError, SdkClock};
pub(in crate::replicated) use clock::{OwnerClock, OwnerTimer};
use lanes::WriterLanes;
use startup::Startup;
pub(super) mod append;
pub use append::AppendLinkLimits;
mod driver;
mod error;
pub use error::BrokerLinkError;
mod metadata;
mod publications;
pub(in crate::replicated) mod readers;
pub use readers::ReaderLinkLimits;
mod routing;
#[cfg(test)]
mod tests;
pub(in crate::replicated) use routing::LeaderRoute;
pub use routing::{RouteGeneration, TopicRoutes};

#[derive(Debug)]
struct Peer {
    data: Arc<IdentitySocket>,
    /// Requests for the driver, with a place for each of `slots`.
    sender: mpsc::Sender<driver::Command>,
    /// Control requests that may be underway with this broker. A command
    /// keeps its permit until the driver is done with it.
    slots: Arc<Semaphore>,
    /// Rung when a command is queued or its caller stops observing the
    /// reply. Only the driver waits on it.
    doorbell: StateSignal,
    closed: CloseSignal,
    /// Live link, installed by the driver after it fences the one replaced.
    link: ArcSwapOption<Established>,
    /// What the broker takes, as of the last link. Outlives that link.
    receive: ArcSwapOption<DataLimits>,
}

impl Peer {
    /// The live link as the driver last installed it.
    fn link(&self) -> Option<Established> {
        self.link.load().as_deref().copied()
    }

    /// Publish `link` to callers. Only the driver installs links.
    fn install(&self, link: Option<Established>) {
        if self.link() != link {
            if let Some(link) = link {
                self.receive.store(Some(Arc::new(link.remote.receive)));
            }
            self.link.store(link.map(Arc::new));
        }
    }

    /// Hand `request` to the driver once it has a slot. A free slot goes to
    /// whoever waits longest, and a caller may stop polling while it waits: a
    /// reader that nobody reads has one request per partition. So a task of
    /// the SDK `owner` waits in its place, until the caller drops the reply.
    fn queue(self: &Arc<Self>, owner: &tokio::runtime::Handle, mut request: driver::Request) {
        match self.slots.clone().try_acquire_owned() {
            Ok(permit) => self.push(request, permit),
            Err(TryAcquireError::Closed) => {}
            Err(TryAcquireError::NoPermits) => {
                let peer = self.clone();
                owner.spawn(async move {
                    tokio::select! {
                        () = request.reply.closed() => {}
                        permit = peer.slots.clone().acquire_owned() => {
                            if let Ok(permit) = permit {
                                peer.push(request, permit);
                            }
                        }
                    }
                });
            }
        }
    }

    /// The queue has a place for every slot: only a stopped driver refuses,
    /// which the caller sees by its dropped reply.
    fn push(&self, request: driver::Request, permit: OwnedSemaphorePermit) {
        if self.sender.try_send(request.command(permit)).is_ok() {
            self.doorbell.notify_changed();
        }
    }
}

#[derive(Debug)]
struct Shared {
    local: NodeId,
    stop: CloseSignal,
    /// A live link was installed or fenced, or the driver stopped.
    changed: StateSignal,
    /// A partition's routing interest was raised or refreshed.
    interests: StateSignal,
    failure: OnceLock<String>,
    /// Topics a broker has with more partitions than this client knows, to be
    /// looked up again. At most one entry per count.
    outgrown: mpsc::UnboundedSender<routing::Behind>,
    request_ids: LinkIds,
    appends: Arc<append::Registry>,
    readers: readers::Admission,
    clock: OwnerClock,
    /// Successful control replies handed to their observers.
    #[cfg(test)]
    delivered: std::sync::atomic::AtomicUsize,
}

#[derive(Debug)]
struct Inner {
    config: BrokerLinksConfig,
    peers: BTreeMap<NodeId, Arc<Peer>>,
    /// Lane to the driver, which owns the topic registry.
    registrations: mpsc::Sender<driver::Registration>,
    /// Lane to the driver for new reader inboxes.
    inboxes: mpsc::Sender<readers::Registration>,
    publications: Vec<Arc<publications::Link>>,
    shared: Arc<Shared>,
    runtime: WriterRuntime,
    /// Writer links on the runtime's other SDK owners.
    lanes: WriterLanes,
}

struct ReplyObserver<'a> {
    received: Option<oneshot::Receiver<Result<driver::Reply, BrokerLinkError>>>,
    doorbell: &'a StateSignal,
}

impl Drop for ReplyObserver<'_> {
    fn drop(&mut self) {
        // Close the receiver before scheduling reclamation. No command or
        // physical frame backing is released until its owner observes this.
        drop(self.received.take());
        self.doorbell.notify_changed();
    }
}

/// Shared broker connections. Opening another logical writer or looking up
/// another topic reuses these exact sockets and negotiated link sessions.
///
/// Clones share them too, and each writer and reader keeps one. The
/// connections close with the last clone, or with [`Self::shutdown`]. A lost
/// one is opened again in the background.
#[derive(Clone, Debug)]
pub struct BrokerLinks(Arc<Inner>);

impl Shared {
    fn new(
        config: &BrokerLinksConfig,
        owner: tokio::runtime::Handle,
        request_ids: LinkIds,
        outgrown: mpsc::UnboundedSender<routing::Behind>,
    ) -> Result<Self, BrokerLinkError> {
        Ok(Self {
            local: config.local,
            stop: CloseSignal::default(),
            changed: StateSignal::default(),
            interests: StateSignal::default(),
            failure: OnceLock::new(),
            outgrown,
            request_ids,
            appends: Arc::new(append::Registry::new(config.append)),
            readers: readers::Admission::new(config)?,
            clock: config.clock.bind(owner),
            #[cfg(test)]
            delivered: std::sync::atomic::AtomicUsize::new(0),
        })
    }
}

impl BrokerLinks {
    /// Start on the owned SDK runtime. Socket creation does not await every
    /// broker's HELLO; one reachable broker can answer metadata immediately.
    ///
    /// Success thus proves a valid configuration, not a reachable broker. With
    /// a wrong address or a broker that is down, the first request fails with
    /// [`BrokerLinkError::Timeout`].
    pub async fn connect(
        runtime: &WriterRuntime,
        config: BrokerLinksConfig,
    ) -> Result<Self, BrokerLinkError> {
        Self::connect_with_ids(runtime, config, LinkIds::random(), LinkIds::random()).await
    }

    /// Inject distinct startup namespaces for link fences and request IDs.
    pub async fn connect_with_ids(
        runtime: &WriterRuntime,
        config: BrokerLinksConfig,
        link_ids: LinkIds,
        request_ids: LinkIds,
    ) -> Result<Self, BrokerLinkError> {
        let slots = validate(&config)?;
        let (behind, outgrown) = mpsc::unbounded_channel();
        let lanes = WriterLanes::connect(runtime, &config, slots, &behind).await?;
        let held = startup::Held {
            behind,
            lanes,
            outgrown: Some(outgrown),
        };
        Self::connect_owner(runtime, config, slots, [link_ids, request_ids], held).await
    }

    /// Start one owner's links on `runtime`'s owner thread.
    async fn connect_owner(
        runtime: &WriterRuntime,
        config: BrokerLinksConfig,
        slots: usize,
        ids: [LinkIds; 2],
        held: startup::Held,
    ) -> Result<Self, BrokerLinkError> {
        let sdk = runtime.clone();
        runtime
            .on_owner(move || async move {
                let behind = held.behind.clone();
                let (startup, sessions) = Startup::open(sdk, config, slots, ids, behind)?;
                let brokers = startup.connect(slots).await?;
                startup.spawn(sessions, brokers, held)
            })
            .await
            .ok_or(BrokerLinkError::Closed)?
    }

    /// Fixed physical socket count, independent of topics or partition count.
    pub fn socket_count(&self) -> usize {
        2 + self.0.publications.len() + self.0.lanes.sockets()
    }

    /// Links for the next partition writer: the SDK owners take partition
    /// writers in turn. `None` selects these links.
    pub(in crate::replicated) fn writer_lane(&self) -> Option<Self> {
        self.0.lanes.next()
    }

    /// Delay before a refused request is sent again.
    pub(in crate::replicated) fn retry_interval(&self) -> Duration {
        self.0.config.retry_interval
    }

    /// Current broker link fence. It grants no partition leadership authority.
    pub fn session(&self, broker: NodeId) -> Option<LinkSessionId> {
        self.link(broker).map(|link| link.session)
    }

    /// Live link to `broker`: its session fence, negotiated parameters, and
    /// send limits, published only after the replaced link was fenced.
    pub(in crate::replicated) fn link(&self, broker: NodeId) -> Option<Established> {
        self.0.peers.get(&broker)?.link()
    }

    /// What `broker` takes, once a link to it was live.
    pub(in crate::replicated) fn receive_limits(&self, broker: NodeId) -> Option<DataLimits> {
        self.0
            .peers
            .get(&broker)?
            .receive
            .load()
            .as_deref()
            .copied()
    }

    #[cfg(test)]
    pub(crate) fn control_capacity(&self, broker: NodeId) -> usize {
        self.0.peers[&broker].slots.available_permits()
    }

    /// Successful control replies delivered to their observers so far.
    #[cfg(test)]
    pub(crate) fn delivered_replies(&self) -> usize {
        self.0
            .shared
            .delivered
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Cache checked topic identity for lazy SDK routing interests. Other
    /// writers opening the same topic reuse its exact state and broker links.
    /// The SDK owner registers the topic; this waits for it.
    pub async fn routes(&self, topic: TopicMetadata) -> Result<TopicRoutes, BrokerLinkError> {
        self.register_topic(topic, false).await
    }

    /// [`Self::routes`], after installing the topic's reader endpoints.
    pub(in crate::replicated) async fn reader_routes(
        &self,
        topic: TopicMetadata,
    ) -> Result<TopicRoutes, BrokerLinkError> {
        self.register_topic(topic, true).await
    }

    async fn register_topic(
        &self,
        topic: TopicMetadata,
        readers: bool,
    ) -> Result<TopicRoutes, BrokerLinkError> {
        if self.0.shared.stop.is_closed() {
            return Err(BrokerLinkError::Closed);
        }
        if self.0.config.parameters.capabilities & handshake::OWNER_ROUTING == 0
            || topic.brokers().iter().any(|broker| {
                // Topic metadata names a broker's main endpoints. A client
                // on local endpoints matches by identity alone.
                !self.0.config.brokers.iter().any(|address| {
                    address.node == broker.node
                        && (address.reader_endpoint.is_some()
                            || address.endpoint.to_string() == broker.peer)
                })
            })
        {
            return Err(BrokerLinkError::Configuration);
        }
        let register = |reply| driver::Registration::Topic {
            topic,
            readers,
            reply,
        };
        let state = self.owner(register).await??;
        Ok(TopicRoutes::new(self.clone(), state))
    }

    /// The ID and name of every topic that these links have routes of, ordered
    /// by ID, whichever thread asked for them. Each takes room until
    /// [`Self::forget_topic`], also after its deletion.
    pub async fn routed_topics(&self) -> Result<Vec<(TopicId, String)>, BrokerLinkError> {
        self.owner(driver::Registration::Topics).await
    }

    /// Forget deleted topic `id` on these links and every writer lane: drop
    /// its cached routes and watches and give back their room. Routes of it
    /// that callers still hold stop changing and say that it is unknown when
    /// asked for what it has by now, so a topic created later under its name is
    /// looked up again.
    pub async fn forget_topic(&self, id: TopicId) -> Result<(), BrokerLinkError> {
        self.forget_routes(id).await?;
        self.0.lanes.forget(id).await
    }

    /// Forget topic `id` on these links' SDK owner.
    async fn forget_routes(&self, id: TopicId) -> Result<(), BrokerLinkError> {
        let forget = |reply| driver::Registration::Forget { id, reply };
        self.owner(forget).await?;
        Ok(())
    }

    /// Have the SDK owner of these links do what `ask` makes for its reply.
    async fn owner<T>(
        &self,
        ask: impl FnOnce(oneshot::Sender<T>) -> driver::Registration,
    ) -> Result<T, BrokerLinkError> {
        let (reply, received) = oneshot::channel();
        let sent = self.0.registrations.send(ask(reply)).await;
        sent.map_err(|_| self.closed_error())?;
        received.await.map_err(|_| self.closed_error())
    }

    pub(super) fn next_request(&self) -> Result<RequestId, BrokerLinkError> {
        self.0.shared.next_request()
    }

    pub(super) fn runtime(&self) -> &WriterRuntime {
        &self.0.runtime
    }
    pub(super) fn local(&self) -> NodeId {
        self.0.config.local
    }
    pub(super) fn clock(&self) -> OwnerClock {
        self.0.shared.clock.clone()
    }

    pub(super) async fn closed(&self) {
        self.0.shared.stop.closed().await;
    }

    pub(super) fn closed_error(&self) -> BrokerLinkError {
        self.0
            .shared
            .failure
            .get()
            .cloned()
            .map_or(BrokerLinkError::Closed, BrokerLinkError::Failed)
    }

    /// Open or fence one logical writer on the selected partition leader. On
    /// uncertainty, retry the exact supplied operation ID and expected epoch.
    pub async fn open_producer(
        &self,
        broker: NodeId,
        open: producer::Open,
        policy: Policy,
    ) -> Result<producer::Opened, BrokerLinkError> {
        let expected = match open.mode {
            producer::Mode::Resume => open.expected_epoch,
            producer::Mode::Create => Some(1),
            producer::Mode::Fence => Some(
                open.expected_epoch
                    .and_then(|epoch| epoch.checked_add(1))
                    .ok_or(BrokerLinkError::Configuration)?,
            ),
        };
        let message = self
            .request(broker, driver::Body::Open(open))
            .await?
            .message()?;
        let packet = driver::packet(&message, broker, self.0.config.parameters.receive.envelope)?;
        let opened = producer::decode_opened(packet, self.0.config.parameters.receive.envelope)?;
        if opened.authority.group_id != open.authority.group_id
            || opened.authority.config_epoch != open.authority.config_epoch
            || opened.authority.view < open.authority.view
            || opened.partition != open.partition
            || opened.producer != open.producer
            || opened.policy != policy
            || expected.is_some_and(|epoch| opened.epoch != epoch)
        {
            return Err(BrokerLinkError::Response);
        }
        Ok(opened)
    }

    /// When a request sent now times out.
    fn request_deadline(&self) -> Duration {
        self.0
            .config
            .clock
            .now()
            .saturating_add(self.0.config.request_timeout)
    }

    async fn request(
        &self,
        broker: NodeId,
        body: driver::Body,
    ) -> Result<driver::Reply, BrokerLinkError> {
        self.request_until(broker, body, self.request_deadline())
            .await
    }

    /// Send `body` to `broker` and wait for its reply. `deadline` also covers
    /// the wait for a control slot and for the link. After a timeout or a
    /// dropped call, the broker may still act on the request.
    async fn request_until(
        &self,
        broker: NodeId,
        body: driver::Body,
        deadline: Duration,
    ) -> Result<driver::Reply, BrokerLinkError> {
        let peer = self
            .0
            .peers
            .get(&broker)
            .ok_or(BrokerLinkError::Configuration)?;
        // Only a cancellation is for one session: its subscription ends with
        // that one. The others go to whatever link the broker has by then.
        let scope = match &body {
            driver::Body::Unsubscribe { session, .. } => Some(*session),
            _ => None,
        };
        let work = async {
            let id = self.next_request()?;
            let (reply, received) = oneshot::channel();
            let mut observer = ReplyObserver {
                received: Some(received),
                doorbell: &peer.doorbell,
            };
            let request = driver::Request {
                body,
                id,
                deadline,
                reply,
            };
            peer.queue(self.0.runtime.driver(), request);
            let Some(received) = observer.received.as_mut() else {
                return Err(self.closed_error());
            };
            received.await.map_err(|_| self.closed_error())?
        };
        tokio::select! {
            result = work => result,
            () = async {
                let Some(session) = scope else {
                    return std::future::pending::<()>().await;
                };
                loop {
                    let seen = self.0.shared.changed.generation();
                    if self.session(broker) != Some(session) {
                        return;
                    }
                    self.0.shared.changed.changed_after(seen).await;
                }
            } => Err(BrokerLinkError::Session),
            () = self.0.shared.stop.closed() => Err(self.closed_error()),
            () = peer.closed.closed() => Err(self.closed_error()),
            () = self.0.shared.clock.until(deadline) => Err(BrokerLinkError::Timeout),
        }
    }

    /// Close all links and observe socket teardown on the owned SDK runtime.
    /// Canceling it stops only the waiting: the links still close.
    ///
    /// Ends every writer and reader on these links, of all clones, without
    /// draining them: close those first.
    pub async fn shutdown(&self) -> Result<(), BrokerLinkError> {
        self.0.stop();
        self.0.lanes.stop();
        let owner = self.torn_down().await;
        let lanes = self.0.lanes.torn_down().await;
        owner.and(lanes)
    }

    /// Once stopped, wait until this owner's links are closed, without those of
    /// its lanes.
    async fn torn_down(&self) -> Result<(), BrokerLinkError> {
        for peer in self.0.peers.values() {
            peer.closed.closed().await;
        }
        for link in &self.0.publications {
            link.closed.closed().await;
        }
        match self.0.shared.failure.get().cloned() {
            Some(reason) => Err(BrokerLinkError::Failed(reason)),
            None => Ok(()),
        }
    }
}

impl Inner {
    /// Have this owner's links close. Nothing waits for that here.
    fn stop(&self) {
        self.shared.stop.close();
        for peer in self.peers.values() {
            peer.slots.close();
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Shared {
    fn next_request(&self) -> Result<RequestId, BrokerLinkError> {
        Ok(RequestId::from_bytes(
            self.request_ids.next()?.to_be_bytes(),
        ))
    }
}
