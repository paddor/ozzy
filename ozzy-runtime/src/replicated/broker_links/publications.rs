//! One bounded SUB socket per broker, shared across every topic reader.

use super::{
    Arc, BTreeMap, BrokerAddress, BrokerLinkError, BrokerLinksConfig, Bytes, NodeId, Shared,
    driver::drained, readers,
};
use crate::signal::CloseSignal;
use omq_tokio::{Socket, SocketType};
use ozzy_proto::EnvelopeLimits;
use std::{rc::Rc, time::Duration};

#[derive(Debug, Default)]
pub(super) struct Link {
    pub(super) closed: CloseSignal,
}

/// Receives one broker's publications, and keeps the socket's subscriptions in
/// step with the topics that the broker has accepted.
pub(super) struct Driver {
    socket: Socket,
    shared: Arc<Shared>,
    readers: Rc<readers::Registry>,
    link: Arc<Link>,
    broker: NodeId,
    /// A topic named the broker's reader endpoint, and the socket connected.
    connected: bool,
    /// Subscribed live topics, each with the acceptance it was sent for.
    prefixes: BTreeMap<Bytes, u64>,
    limits: EnvelopeLimits,
    /// The generation of reader interests that `desired` was read under.
    observed: Option<u64>,
    /// What `prefixes` should be.
    desired: BTreeMap<Bytes, u64>,
    /// The two may still differ.
    updating: bool,
}

impl Driver {
    pub(super) fn new(
        context: &omq_tokio::Context,
        shared: Arc<Shared>,
        readers: Rc<readers::Registry>,
        broker: &BrokerAddress,
        config: &BrokerLinksConfig,
    ) -> Result<(Arc<Link>, Self), BrokerLinkError> {
        let limits = config.reader.ok_or(BrokerLinkError::Configuration)?;
        // Not the client's own limits: OMQ closes the connection for a larger
        // message, and every partition of this broker would lose what it
        // publishes until the SUB is back. The registry drops what is too large.
        let maximum = crate::transport::message_size_limit(EnvelopeLimits::PUBLICATION)
            .and_then(|n| n.checked_add(16))
            .ok_or(BrokerLinkError::Configuration)?;
        // The broker admits a live topic by the subscription this node holds.
        let options = crate::transport::socket_options()
            .identity(crate::transport::peer_identity(config.local))
            .recv_hwm(limits.queue_messages as u32)
            .max_message_size(maximum)
            .linger(Duration::ZERO);
        let socket = context.socket(SocketType::Sub, config.secured(options, broker));
        let link = Arc::new(Link::default());
        Ok((
            link.clone(),
            Self {
                socket,
                shared,
                readers,
                link,
                broker: broker.node,
                connected: false,
                prefixes: BTreeMap::new(),
                limits: config.parameters.receive.envelope,
                observed: None,
                desired: BTreeMap::new(),
                updating: false,
            },
        ))
    }

    pub(super) async fn run(mut self) {
        let result = self.serve().await;
        let closed = self.socket.close().await.map_err(BrokerLinkError::from);
        if let Err(error) = result.and(closed) {
            let _ = self.shared.failure.set(error.to_string());
            self.shared.stop.close();
        }
        self.link.closed.close();
    }

    async fn serve(&mut self) -> Result<(), BrokerLinkError> {
        let mut turns = 0;
        loop {
            if self.shared.stop.is_closed() {
                return Ok(());
            }
            let seen = self.readers.interests.generation();
            if self.observed != Some(seen) {
                self.desired = self.readers.admitted(self.broker);
                self.observed = Some(seen);
                self.updating = true;
            }
            if !self.connected
                && let Some(endpoint) = self.readers.endpoint(self.broker)
            {
                self.socket.connect(endpoint).await?;
                self.connected = true;
            }
            if self.updating && self.filters().await? {
                tokio::task::yield_now().await;
                continue;
            }
            tokio::select! {
                () = self.shared.stop.closed() => return Ok(()),
                () = self.readers.interests.changed_after(seen) => {},
                message = self.socket.recv() => {
                    self.readers.publication(self.broker, &message?, self.limits);
                    let more = self.receive();
                    self.readers.announce();
                    turns += 1;
                    if more? || turns == 16 { turns = 0; tokio::task::yield_now().await; }
                }
            }
        }
    }

    /// Take the other publications that are ready. `true` with possibly more.
    fn receive(&self) -> Result<bool, BrokerLinkError> {
        drained(|| match self.socket.try_recv() {
            Ok(message) => {
                self.readers.publication(self.broker, &message, self.limits);
                Ok(Some(message.byte_len()))
            }
            Err(omq_tokio::Error::WouldBlock) => Ok(None),
            Err(error) => Err(error.into()),
        })
    }

    /// Move one subscription toward the accepted topics. A newer acceptance
    /// renews its SUBSCRIBE: the broker admitted none sent before it, nor a
    /// replay after the subscription was dropped and reopened.
    async fn filters(&mut self) -> Result<bool, BrokerLinkError> {
        let gone = self
            .prefixes
            .keys()
            .find(|p| !self.desired.contains_key(*p));
        if let Some(prefix) = gone.cloned() {
            self.socket.unsubscribe(prefix.clone()).await?;
            self.prefixes.remove(&prefix);
            return Ok(true);
        }
        let renewed = (self.desired.iter())
            .find(|&(p, token)| self.prefixes.get(p).is_none_or(|sent| sent < token));
        if let Some((prefix, &token)) = renewed {
            let prefix = prefix.clone();
            self.socket.subscribe(prefix.clone()).await?;
            // SUB counts its subscriptions and cancels only the last one, so
            // the topic's other readers miss nothing during a renewal.
            if self.prefixes.insert(prefix.clone(), token).is_some() {
                self.socket.unsubscribe(prefix).await?;
            }
            return Ok(true);
        }
        self.updating = false;
        Ok(false)
    }
}
