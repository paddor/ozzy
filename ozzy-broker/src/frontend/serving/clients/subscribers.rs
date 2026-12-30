//! Live topics each reader PUB connection holds, to revoke those whose
//! subscription ended. Admission checks a SUBSCRIBE only when it arrives.

use super::{StartupError, error, failure};
use bytes::Bytes;
use omq_tokio::{
    MonitorEvent, MonitorRecvError, MonitorStream, PeerInfo, PeerSubscriptions, Socket,
};
use ozzy_proto::NodeId;
use ozzy_runtime::{
    frontend::ReaderGrants,
    profiling::{self, Event},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

/// Interval between checks of held topics against the grants. A connection
/// that holds the same revoked topic at two checks in a row is closed, so a
/// client has at least this long to cancel each one.
const CHECK: Duration = Duration::from_secs(1);
/// Connections one check closes at most, so a mass revocation spreads
/// reconnects.
const REVOCATIONS: usize = 64;

/// Monitor capacity of a reader PUB with up to `peers` connections: room for
/// each one's handshake and a few subscriptions at once, so a reconnect burst
/// does not lag the watch.
pub(in crate::frontend) fn monitor_capacity(peers: usize) -> usize {
    peers.saturating_mul(16).clamp(1024, 1 << 16)
}

/// What the monitor told, or `None` when a check is due.
type Watched = Option<Result<MonitorEvent, MonitorRecvError>>;

/// Watches the reader PUB's subscriptions and closes connections that keep a
/// revoked topic. The SUB reconnects, and admission checks its replay.
pub(super) struct Subscribers<'a> {
    socket: &'a Socket,
    grants: &'a ReaderGrants,
    /// Taken before bind, so it sees every connection.
    monitor: MonitorStream,
    held: Held,
    check: tokio::time::Interval,
}

impl<'a> Subscribers<'a> {
    pub(super) fn new(
        socket: &'a Socket,
        grants: &'a ReaderGrants,
        monitor: MonitorStream,
    ) -> Self {
        let mut check = tokio::time::interval(CHECK);
        check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        Self {
            socket,
            grants,
            monitor,
            held: Held::default(),
            check,
        }
    }

    /// The next monitor event, or a due check while any connection exists.
    pub(super) async fn next(&mut self) -> Watched {
        let watching = !self.held.connections.is_empty();
        tokio::select! {
            event = self.monitor.recv() => Some(event),
            _ = self.check.tick(), if watching => None,
        }
    }

    pub(super) async fn turn(&mut self, watched: Watched) -> Result<(), StartupError> {
        match watched {
            Some(Ok(event)) => {
                if matches!(event, MonitorEvent::SubscribeRejected { .. }) {
                    profiling::event(Event::ReaderSubscriptionRejected);
                }
                self.held.observe(&event);
            }
            Some(Err(MonitorRecvError::Lagged(_))) => self.resync().await?,
            Some(Err(_)) => return Err(error("publication monitor closed")),
            None => self.revoke().await?,
        }
        Ok(())
    }

    /// The monitor lost events: reload every connection's subscriptions and
    /// watch on from that snapshot.
    async fn resync(&mut self) -> Result<(), StartupError> {
        profiling::event(Event::ReaderSubscriptionLag);
        let (monitor, peers) = (self.socket.monitor_with_subscriptions().await).map_err(failure)?;
        self.monitor = monitor;
        let peers = (peers.into_iter()).map(|PeerSubscriptions { peer, prefixes }| {
            (peer.connection_id, node(&peer), prefixes)
        });
        self.held.rebuild(peers);
        Ok(())
    }

    async fn revoke(&mut self) -> Result<(), StartupError> {
        let revoked = self.held.check(self.grants);
        self.close(revoked).await
    }

    /// Close the connections of `nodes`, whose rights changed and whose links
    /// are gone. They come back only with a subscription of a new link.
    pub(super) async fn cut(&mut self, nodes: &[NodeId]) -> Result<(), StartupError> {
        if nodes.is_empty() {
            return Ok(());
        }
        self.grants.withdraw(nodes);
        let cut = self.held.take(nodes);
        self.close(cut).await
    }

    async fn close(&self, connections: Vec<u64>) -> Result<(), StartupError> {
        for connection in connections {
            match self.socket.disconnect_peer(connection).await {
                Ok(()) => profiling::event(Event::ReaderSubscriptionRevoked),
                Err(omq_tokio::Error::Unroutable) => {}
                Err(error) => return Err(failure(error)),
            }
        }
        Ok(())
    }
}

/// The node a peer's routing identity names, if any.
fn node(peer: &PeerInfo) -> Option<NodeId> {
    (peer.peer_identity.as_deref()).and_then(ozzy_runtime::transport::decode_peer_identity)
}

/// Topics each reader PUB connection holds, as its monitor reported them.
#[derive(Debug, Default)]
struct Held {
    connections: BTreeMap<u64, Connection>,
}

#[derive(Debug, Default)]
struct Connection {
    /// Its routing identity's node. Without one, any held topic is revoked.
    node: Option<NodeId>,
    /// Admitted SUBSCRIBEs not yet cancelled. PUB counts repeats.
    topics: BTreeMap<Bytes, u32>,
    /// Those of `topics` that were revoked at the last check. When many
    /// partitions change their leader one after another, each check may find
    /// some, but not the same ones.
    revoked: BTreeSet<Bytes>,
}

impl Held {
    fn observe(&mut self, event: &MonitorEvent) {
        match event {
            MonitorEvent::HandshakeSucceeded { peer, .. } => {
                self.connections.entry(peer.connection_id).or_default().node = node(peer);
            }
            MonitorEvent::SubscribeReceived {
                connection_id,
                prefix,
            } => {
                let connection = self.connections.entry(*connection_id).or_default();
                *connection.topics.entry(prefix.clone()).or_default() += 1;
            }
            MonitorEvent::UnsubscribeReceived {
                connection_id,
                prefix,
            } => {
                if let Some(connection) = self.connections.get_mut(connection_id)
                    && let Some(count) = connection.topics.get_mut(prefix)
                {
                    *count -= 1;
                    if *count == 0 {
                        connection.topics.remove(prefix);
                        connection.revoked.remove(prefix);
                    }
                }
            }
            MonitorEvent::Disconnected { peer, .. } => {
                self.connections.remove(&peer.connection_id);
            }
            _ => {}
        }
    }

    /// Replace the table with the socket's snapshot of each connection's
    /// node and admitted prefixes, after lost events. The monitor resumes
    /// right after the snapshot. A connection keeps its grace, so a lag
    /// never extends it.
    fn rebuild(&mut self, peers: impl IntoIterator<Item = (u64, Option<NodeId>, Vec<Bytes>)>) {
        let mut connections = BTreeMap::new();
        for (id, node, prefixes) in peers {
            let known = self.connections.remove(&id);
            let mut connection = Connection {
                node,
                revoked: known.map(|known| known.revoked).unwrap_or_default(),
                ..Connection::default()
            };
            for prefix in prefixes {
                *connection.topics.entry(prefix).or_default() += 1;
            }
            connections.insert(id, connection);
        }
        self.connections = connections;
    }

    /// The connections of `nodes`, which are forgotten here.
    fn take(&mut self, nodes: &[NodeId]) -> Vec<u64> {
        let of_nodes = |connection: &Connection| {
            let node = connection.node;
            node.is_some_and(|node| nodes.contains(&node))
        };
        let taken = self
            .connections
            .extract_if(.., |_, connection| of_nodes(connection));
        taken.map(|(id, _)| id).collect()
    }

    /// Connections to close: each held the same revoked topic at this check
    /// and the last one. They are forgotten here.
    fn check(&mut self, grants: &ReaderGrants) -> Vec<u64> {
        let mut close = Vec::new();
        for (&id, connection) in &mut self.connections {
            let node = connection.node;
            let revoked: BTreeSet<_> = (connection.topics.keys())
                .filter(|topic| node.is_none_or(|node| grants.revokes(topic, node)))
                .cloned()
                .collect();
            if !revoked.is_disjoint(&connection.revoked) && close.len() < REVOCATIONS {
                close.push(id);
            }
            connection.revoked = revoked;
        }
        for id in &close {
            self.connections.remove(id);
        }
        close
    }
}

#[cfg(test)]
mod tests;
