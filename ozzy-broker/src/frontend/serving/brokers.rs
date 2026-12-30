//! The dispatcher that serves the other brokers of a replicated deployment.

use super::ingress::{Ingress, Source, TURN_BYTES, TURN_MESSAGES};
use super::publisher::Publisher;
use super::{DispatcherContext, FollowerRoutes, StartupError, error, failure, fatal};
use crate::frontend::{
    followers::{Followers, Publication},
    sockets::BrokerSockets,
};
use omq_tokio::{
    Endpoint, IdentitySocket, Message, MonitorEvent, MonitorRecvError, MonitorStream, Socket,
};
use ozzy_proto::NodeId;
use ozzy_runtime::frontend::{Kind, ReceiveBuffers, Service};
use ozzy_runtime::profiling::{self, Event};
use std::{collections::BTreeMap, time::Duration};

/// The other brokers of a deployment, and how this one reaches them.
#[derive(Clone, Debug, Default)]
pub(crate) struct RemoteBrokers {
    /// PEER endpoint of each.
    pub peers: BTreeMap<NodeId, Endpoint>,
    /// Follower publication and repair routes between the brokers.
    pub followers: FollowerRoutes,
}

/// Constructed on the brokers' dispatcher after affinity and all binds
/// succeed. The factory owns bounded session and routing work here, never
/// partition actors.
#[derive(Debug)]
pub(crate) struct BrokerFrontend {
    pub context: DispatcherContext,
    /// Addressed socket the other brokers connect to, and dial from.
    pub peer: IdentitySocket,
    /// PUB socket for live canonical follower replication.
    pub follower_pub: Socket,
    /// Monitor of the PUB socket, taken before bind.
    monitor: MonitorStream,
    /// What the addressed socket binds.
    endpoint: Endpoint,
    /// Origin of the service's clock sampling, when it samples.
    clock: Option<crate::serving::Timer>,
    /// Broker peers whose traffic this simulated broker drops.
    #[cfg(feature = "simulation")]
    cut: crate::serving::CutPeers,
}

impl BrokerFrontend {
    pub(in crate::frontend) fn new(
        context: DispatcherContext,
        sockets: &BrokerSockets,
        monitor: MonitorStream,
        endpoint: Endpoint,
    ) -> Self {
        Self {
            context,
            peer: sockets.peer.clone(),
            follower_pub: sockets.follower.clone(),
            monitor,
            endpoint,
            clock: None,
            #[cfg(feature = "simulation")]
            cut: crate::serving::CutPeers::default(),
        }
    }

    /// Run the service's clock sampling on `timer` while serving.
    pub(crate) fn sample_clock(&mut self, timer: crate::serving::Timer) {
        self.clock = Some(timer);
    }

    /// Drop the traffic from the peers in `cut`.
    #[cfg(feature = "simulation")]
    pub(crate) fn cut_peers(&mut self, cut: crate::serving::CutPeers) {
        self.cut = cut;
    }

    /// Serve the other brokers until shutdown. Control uses one connection per
    /// pair; repair uses one per remote destination shard. Readiness does not
    /// wait for every broker. The service owns no partition authority. An
    /// unfinished handshake is tried again every `retry`.
    pub(crate) async fn serve(
        self,
        mut service: Service,
        brokers: RemoteBrokers,
        buffers: ReceiveBuffers,
        retry: Duration,
    ) -> Result<(), StartupError> {
        self.check(&service, &brokers, &buffers, retry)?;
        for (&peer, endpoint) in &brokers.peers {
            if self.context.local < peer {
                tokio::select! {
                    () = self.context.shutdown.closed() => return Ok(()),
                    result = self.dial(peer, endpoint.clone()) => result.map_err(failure)?,
                }
            }
            service.start(peer).map_err(failure)?;
        }
        let followers = Followers::open(&self.context, &brokers.peers, brokers.followers).await?;
        // Dispatch consumes this frontend before followers close. The dispatcher
        // thread still owns the bound sockets and OMQ context until we return.
        let served = (&followers, &brokers.peers);
        let result = self.dispatch(&mut service, served, &buffers, retry).await;
        let closed = followers.close().await;
        result.and(closed.map_err(failure))
    }

    /// Connect the addressed socket to broker `peer`.
    async fn dial(&self, peer: NodeId, endpoint: Endpoint) -> Result<(), omq_tokio::Error> {
        let security = self.context.security.as_ref();
        let key = security.and_then(|security| security.broker(peer));
        ozzy_runtime::security::connect(&self.peer, endpoint, key).await
    }

    /// Check identity, retry interval, transport sizes, broker authorization,
    /// and follower routes before connecting anywhere.
    fn check(
        &self,
        service: &Service,
        brokers: &RemoteBrokers,
        buffers: &ReceiveBuffers,
        retry: Duration,
    ) -> Result<(), StartupError> {
        if retry.is_zero() {
            return Err(error("invalid handshake retry interval"));
        }
        let publications = brokers.followers.publications.values();
        let endpoints = brokers.peers.values().chain(publications);
        let endpoints = std::iter::once(&self.endpoint).chain(endpoints);
        self.context.check(service, buffers, endpoints)?;
        let unauthorized = |peer: &NodeId| {
            let access = service.admission().access(*peer);
            access.is_none_or(|access| access.kind != Kind::Broker)
        };
        if brokers.peers.keys().any(unauthorized) {
            return Err(error("outbound broker lacks independent authorization"));
        }
        check_routes(self.context.local, brokers)
    }

    /// Publish readiness, then serve until shutdown: admit PEER input and
    /// publications, publish to followers, progress replies, and retry
    /// handshakes.
    async fn dispatch(
        mut self,
        service: &mut Service,
        (followers, brokers): (&Followers, &BTreeMap<NodeId, Endpoint>),
        buffers: &ReceiveBuffers,
        retry: Duration,
    ) -> Result<(), StartupError> {
        self.context.ready()?;
        let shutdown = &self.context.shutdown;
        let source = Source::Brokers {
            routes: &followers.routes,
            #[cfg(feature = "simulation")]
            cut: &self.cut,
        };
        let mut input = Ingress::new(&self.peer, source, shutdown, buffers);
        let mut publications = followers.publications();
        let mut publisher = Publisher::new(&self.follower_pub, Event::ReplicaPublicationSendWait);
        let mut tick = tokio::time::interval(retry);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut retrying = false;
        // Beats run on the clock sampling's timer.
        let alarm = || self.clock.as_ref().map(crate::serving::Timer::alarm);
        let (mut clock, mut beat) = (alarm(), alarm());
        loop {
            // Process lifecycle changes before dequeuing native input. Once
            // received, admit synchronously before observing another cutover.
            input.prepare(service).await?;
            publisher.publish(service)?;
            // Only an unfinished handshake needs the retry timer; idle links
            // do not wake the dispatcher.
            let pending = brokers.keys().any(|&peer| service.retrying(peer));
            if pending && !retrying {
                tick.reset();
            }
            retrying = pending;
            tokio::select! {
                () = shutdown.closed() => return Ok(()),
                changed = input.changed() => changed?,
                message = input.socket.recv_with_receipt(None) => {
                    input.receive(service, message.map_err(failure)?).await?;
                }
                Some(lane) = input.paused.writable() => {
                    input.retry(lane, service)?;
                }
                publication = publications.receive() => {
                    let result = input.receive_publications(service, publication);
                    // A shard that stopped first has closed its queues.
                    if !shutdown.is_closed() {
                        result?;
                    }
                }
                () = publisher.ready() => publisher.retry()?,
                event = self.monitor.recv() => observe(&event)?,
                () = clock_due(&mut clock, service.clock_deadline()) => service.clock_tick(),
                () = clock_due(&mut beat, service.beat_deadline()) => service.beat_tick(),
                result = service.progress_with(
                    |message| followers.send(&self.peer, message),
                    |probe| followers.wait(&self.peer, probe),
                ) => {
                    if !shutdown.is_closed() {
                        result.map_err(failure)?;
                    }
                },
                _ = tick.tick(), if retrying => {
                    for &peer in brokers.keys() {
                        service.retry(peer).map_err(failure)?;
                    }
                }
            }
        }
    }
}

impl Ingress<'_> {
    /// Admit a publication, and what waits behind it up to one turn.
    fn receive_publications(
        &self,
        service: &mut Service,
        (publisher, socket, received): Publication,
    ) -> Result<(), StartupError> {
        let mut next = Some(received.map_err(failure)?);
        let (mut messages, mut bytes) = (0, 0usize);
        while let Some(message) = next.take() {
            messages += 1;
            bytes = bytes.saturating_add(message.max_message_size_len());
            self.receive_publication(service, publisher, &message)?;
            if messages < TURN_MESSAGES && bytes < TURN_BYTES {
                next = match socket.try_recv() {
                    Ok(message) => Some(message),
                    // The next wait for a publication reports a closed socket.
                    Err(omq_tokio::Error::WouldBlock | omq_tokio::Error::Closed) => None,
                    Err(error) => return Err(failure(error)),
                };
            }
        }
        Ok(())
    }

    /// Admit one follower publication. PUB receive is lossy; it never holds a
    /// source on capacity, and only fatal admission failures stop the broker.
    fn receive_publication(
        &self,
        service: &mut Service,
        publisher: NodeId,
        message: &Message,
    ) -> Result<(), StartupError> {
        profiling::event(Event::DispatcherReceived);
        if !self.hears(publisher) {
            return Ok(());
        }
        if let Ok((message, retained)) = self.buffers.prepare_borrowed(message)
            && let Err(reason) = service.receive_publication(publisher, &message, retained)
            && fatal(&reason)
        {
            return Err(failure(reason));
        }
        Ok(())
    }
}

/// Count a subscription that the follower PUB refused.
fn observe(event: &Result<MonitorEvent, MonitorRecvError>) -> Result<(), StartupError> {
    match event {
        Ok(MonitorEvent::SubscribeRejected { .. }) => {
            profiling::event(Event::FollowerSubscriptionRejected);
        }
        Ok(_) | Err(MonitorRecvError::Lagged(_)) => {}
        Err(_) => return Err(error("publication monitor closed")),
    }
    Ok(())
}

/// Ready once the deadline of the clock sampling or the beats passes.
/// Without an alarm or a deadline, never.
async fn clock_due(alarm: &mut Option<crate::serving::Alarm>, deadline: Option<Duration>) {
    std::future::poll_fn(|cx| match alarm {
        Some(alarm) => alarm.poll_at(cx, deadline),
        None => std::task::Poll::Pending,
    })
    .await;
}

/// Every publication, repair, and lane belongs to a broker of the deployment.
fn check_routes(local: NodeId, remote: &RemoteBrokers) -> Result<(), StartupError> {
    let brokers = &remote.peers;
    let routes = &remote.followers;
    if !(routes.publications.keys()).all(|publisher| brokers.contains_key(publisher)) {
        return Err(error("unknown follower publisher"));
    }
    for (&alias, &(sender, lane)) in &routes.incoming {
        if !brokers.contains_key(&sender)
            || alias != FollowerRoutes::identity(sender, local, lane)
            || alias == local
            || brokers.contains_key(&alias)
        {
            return Err(error("invalid follower repair alias"));
        }
    }
    for (broker, group) in routes.destinations.keys() {
        if !brokers.contains_key(broker) || !routes.local.contains_key(group) {
            return Err(error("unmapped follower repair destination"));
        }
    }
    Ok(())
}
