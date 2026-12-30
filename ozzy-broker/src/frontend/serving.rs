//! Ordinary receive and transport lifecycle. Partition work stays on shards.

use omq_tokio::Endpoint;
use ozzy_proto::NodeId;
use ozzy_runtime::frontend::{
    DataPressure, Kind, ReceiveBuffers, ReceiveError, Rejection, Service,
};
use std::{collections::BTreeMap, time::Duration};

use super::{FollowerRoutes, FrontendContext, StartupError, error, followers::Followers};

mod ingress;
mod publishers;
mod subscribers;
use ingress::{Ingress, TURN_BYTES, TURN_MESSAGES};
use publishers::Publishers;
use subscribers::Subscribers;
pub(super) use subscribers::{Monitors, monitor_capacity};

/// Remote brokers a frontend serves: control endpoints and follower routes.
#[derive(Clone, Debug, Default)]
pub(crate) struct RemoteBrokers {
    /// Control PEER endpoint of each remote broker.
    pub control: BTreeMap<NodeId, Endpoint>,
    /// Follower publication and repair routes between the brokers.
    pub followers: FollowerRoutes,
}

/// What the serving loop reads but never changes.
#[derive(Clone, Copy)]
struct Serving<'a> {
    /// Remote broker control endpoints; each tick retries their handshakes.
    brokers: &'a BTreeMap<NodeId, Endpoint>,
    /// Follower publication and repair transport.
    followers: &'a Followers,
    /// Receive backing and bounds of all inbound messages.
    buffers: &'a ReceiveBuffers,
    /// Handshake retry interval.
    retry: Duration,
    /// Broker peers whose traffic this simulated broker drops.
    #[cfg(feature = "simulation")]
    cut: &'a crate::serving::CutPeers,
}

impl FrontendContext {
    /// Connect the control socket to broker `peer`.
    async fn dial(&self, peer: NodeId, endpoint: Endpoint) -> Result<(), omq_tokio::Error> {
        let security = self.security.as_ref();
        let key = security.and_then(|security| security.broker(peer));
        ozzy_runtime::security::connect(&self.peer, endpoint, key).await
    }

    /// Serve an already assembled bounded frontend on its owned dispatcher.
    /// Broker control uses one connection per pair; repair uses one per remote
    /// destination shard. Readiness
    /// does not wait for every broker. The service owns no partition authority.
    /// Input rejection drops this attempt; native record retry identity remains
    /// with the sender. Accounting failures stop the frontend; connection changes
    /// resynchronize from the socket's ready connection set.
    pub(crate) async fn serve(
        self,
        mut service: Service,
        brokers: RemoteBrokers,
        buffers: ReceiveBuffers,
        retry: Duration,
    ) -> Result<(), StartupError> {
        self.check_serving(&service, &brokers, &buffers, retry)?;
        for (&peer, endpoint) in &brokers.control {
            if self.local < peer {
                tokio::select! {
                    () = self.shutdown.closed() => return Ok(()),
                    result = self.dial(peer, endpoint.clone()) => result.map_err(failure)?,
                }
            }
            service.start(peer).map_err(failure)?;
        }
        let followers = Followers::open(&self, brokers.followers).await?;
        #[cfg(feature = "simulation")]
        let cut = self.options.cut.clone();
        let serving = Serving {
            brokers: &brokers.control,
            followers: &followers,
            buffers: &buffers,
            retry,
            #[cfg(feature = "simulation")]
            cut: &cut,
        };
        // Dispatch consumes this context before followers close. The dispatcher
        // thread still owns the bound sockets and OMQ context until we return.
        let result = self.dispatch(&mut service, serving).await;
        let closed = followers.close().await;
        result.and(closed.map_err(failure))
    }

    /// Check identity, retry interval, transport sizes, broker authorization,
    /// and follower routes before connecting anywhere.
    fn check_serving(
        &self,
        service: &Service,
        brokers: &RemoteBrokers,
        buffers: &ReceiveBuffers,
        retry: Duration,
    ) -> Result<(), StartupError> {
        if service.local() != self.local || retry.is_zero() {
            return Err(error(
                "invalid serving identity or handshake retry interval",
            ));
        }
        for endpoint in &self.endpoints {
            buffers
                .check_transport(endpoint, self.limits.message_bytes)
                .map_err(failure)?;
        }
        for (&peer, endpoint) in &brokers.control {
            buffers
                .check_transport(endpoint, self.limits.message_bytes)
                .map_err(failure)?;
            if service
                .admission()
                .access(peer)
                .is_none_or(|access| access.kind != Kind::Broker)
            {
                return Err(error("outbound broker lacks independent authorization"));
            }
        }
        check_followers(self, brokers, buffers)
    }

    /// Publish readiness, then serve until shutdown: admit PEER input on both
    /// lanes, forward publications, revoke reader topics whose subscription
    /// ended, progress replies, and retry handshakes.
    async fn dispatch(
        mut self,
        service: &mut Service,
        serving: Serving<'_>,
    ) -> Result<(), StartupError> {
        let mut publications = serving.followers.publications();
        self.ready()?;
        let mut control = Ingress::new(&self.peer, false, &self.shutdown, serving);
        control.arrivals = self.options.arrivals.as_ref();
        let mut data = Ingress::new(&self.data, true, &self.shutdown, serving);
        let mut publishers = Publishers::new(self.follower_pub.as_ref(), &self.reader_pub);
        let mut subscribers = Subscribers::new(&self.reader_pub, &self.grants, self.monitors);
        let mut tick = tokio::time::interval(serving.retry);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut retrying = false;
        // Beats run on the clock sampling's timer.
        let (mut clock, mut beat) = (self.options.alarm(), self.options.alarm());
        loop {
            // Process lifecycle changes before dequeuing native input. Once
            // received, admit synchronously before observing another cutover.
            cut_over(service, &mut control, &mut data, &mut subscribers).await?;
            publishers.publish(service)?;
            // Only an unfinished handshake needs the retry timer; idle links
            // do not wake the dispatcher.
            let pending = serving.brokers.keys().any(|&peer| service.retrying(peer));
            if pending && !retrying {
                tick.reset();
            }
            retrying = pending;
            tokio::select! {
                () = self.shutdown.closed() => return Ok(()),
                changed = control.socket.connections_changed(control.seen.unwrap_or_default()) => {
                    changed.map_err(failure)?;
                }
                message = control.socket.recv_with_receipt(None) => {
                    control.receive(service, message.map_err(failure)?).await?;
                }
                changed = data.socket.connections_changed(data.seen.unwrap_or_default()) => {
                    changed.map_err(failure)?;
                }
                message = data.socket.recv_with_receipt(None) => {
                    data.receive(service, message.map_err(failure)?).await?;
                }
                () = service.admission().policy_change() => {}
                (publisher, socket, received) = publications.receive() => {
                    let result = receive_publications(service, serving, publisher, &socket, received);
                    // A shard that stopped first has closed its queues.
                    if !self.shutdown.is_closed() {
                        result?;
                    }
                }
                socket = publishers.ready() => publishers.retry(socket)?,
                watched = subscribers.next() => subscribers.turn(watched).await?,
                Some(lane) = control.paused.writable() => {
                    control.retry(lane, service)?;
                }
                Some(lane) = data.paused.writable() => {
                    data.retry(lane, service)?;
                }
                () = clock_due(&mut clock, service.clock_deadline()) => service.clock_tick(),
                () = clock_due(&mut beat, service.beat_deadline()) => service.beat_tick(),
                result = service.progress_with(|message| serving.followers.send(outbound_socket(&self.peer, &self.data, &message), message), |probe| serving.followers.wait(outbound_socket(&self.peer, &self.data, &probe), probe)) => {
                    if !self.shutdown.is_closed() {
                        result.map_err(failure)?;
                    }
                },
                _ = tick.tick(), if retrying => retry_handshakes(service, serving.brokers)?,
            }
        }
    }
}

/// Close the connections of clients whose rights changed, then track what
/// both lanes are connected to.
async fn cut_over(
    service: &mut Service,
    control: &mut Ingress<'_>,
    data: &mut Ingress<'_>,
    subscribers: &mut Subscribers<'_>,
) -> Result<(), StartupError> {
    if service.admission().policy_changed() {
        let changed = service.apply_policy();
        subscribers.cut(&changed).await?;
        control.recheck(&changed).await?;
        data.recheck(&changed).await?;
    }
    control.prepare(service).await?;
    data.prepare(service).await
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

fn retry_handshakes(
    service: &mut Service,
    brokers: &BTreeMap<NodeId, Endpoint>,
) -> Result<(), StartupError> {
    for &peer in brokers.keys() {
        service.retry(peer).map_err(failure)?;
    }
    Ok(())
}

/// Admit a publication, and what waits behind it up to one turn.
fn receive_publications(
    service: &mut Service,
    serving: Serving<'_>,
    publisher: NodeId,
    socket: &omq_tokio::Socket,
    received: Result<omq_tokio::Message, omq_tokio::Error>,
) -> Result<(), StartupError> {
    let mut next = Some(received.map_err(failure)?);
    let (mut messages, mut bytes) = (0, 0usize);
    while let Some(message) = next.take() {
        messages += 1;
        bytes = bytes.saturating_add(message.max_message_size_len());
        receive_publication(service, serving, publisher, &message)?;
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
/// source on capacity, and only fatal admission failures stop the frontend.
fn receive_publication(
    service: &mut Service,
    serving: Serving<'_>,
    publisher: NodeId,
    message: &omq_tokio::Message,
) -> Result<(), StartupError> {
    ozzy_runtime::profiling::event(ozzy_runtime::profiling::Event::DispatcherReceived);
    // A simulated network partition drops what the cut peers publish.
    #[cfg(feature = "simulation")]
    if !serving.cut.hears(publisher) {
        return Ok(());
    }
    if let Ok((message, retained)) = serving.buffers.prepare_borrowed(message)
        && let Err(reason) = service.receive_publication(publisher, &message, retained)
        && fatal(&reason)
    {
        return Err(failure(reason));
    }
    Ok(())
}

fn outbound_socket<'a>(
    control: &'a omq_tokio::IdentitySocket,
    data: &'a omq_tokio::IdentitySocket,
    message: &omq_tokio::Message,
) -> &'a omq_tokio::IdentitySocket {
    if message.part_slice(1).is_some_and(|header| {
        header.get(5).is_some_and(|opcode| {
            [
                ozzy_proto::Opcode::Records as u8,
                ozzy_proto::Opcode::PrepareFlow as u8,
                ozzy_proto::Opcode::Ops as u8,
                ozzy_proto::Opcode::SnapshotChunk as u8,
            ]
            .contains(opcode)
        })
    }) {
        data
    } else {
        control
    }
}

fn check_followers(
    frontend: &FrontendContext,
    remote: &RemoteBrokers,
    buffers: &ReceiveBuffers,
) -> Result<(), StartupError> {
    let brokers = &remote.control;
    let routes = &remote.followers;
    for (&publisher, endpoint) in &routes.publications {
        if !brokers.contains_key(&publisher) {
            return Err(error("unknown follower publisher"));
        }
        buffers
            .check_transport(endpoint, frontend.limits.message_bytes)
            .map_err(failure)?;
    }
    for (&broker, endpoint) in &routes.repairs {
        if brokers
            .get(&broker)
            .is_none_or(|control| control == endpoint)
        {
            return Err(error("invalid follower data endpoint"));
        }
        buffers
            .check_transport(endpoint, frontend.limits.message_bytes)
            .map_err(failure)?;
    }
    for (&alias, &(sender, lane)) in &routes.incoming {
        if !brokers.contains_key(&sender)
            || alias != FollowerRoutes::identity(sender, frontend.local, lane)
            || alias == frontend.local
            || brokers.contains_key(&alias)
        {
            return Err(error("invalid follower repair alias"));
        }
    }
    for &(broker, group) in routes.destinations.keys() {
        if !brokers.contains_key(&broker)
            || !routes.repairs.contains_key(&broker)
            || !routes.local.contains_key(&group)
        {
            return Err(error("unmapped follower repair destination"));
        }
    }
    if !routes.destinations.is_empty() && frontend.follower_pub.is_none() {
        return Err(error("follower PUB missing"));
    }
    Ok(())
}

fn fatal(error: &ReceiveError) -> bool {
    matches!(
        error,
        ReceiveError::Setup(_)
            | ReceiveError::DirectoryReply(_)
            | ReceiveError::Dispatch(Rejection::Data(
                DataPressure::Closed | DataPressure::Charge | DataPressure::Invalid
            ))
    )
}

fn failure(reason: impl std::fmt::Display) -> StartupError {
    error(reason.to_string())
}
