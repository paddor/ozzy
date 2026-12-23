//! Where each peer of the control socket is connected from, and since when,
//! for the admin owner to list the clients.

use arc_swap::ArcSwap;
use omq_tokio::ConnectionStatus;
use ozzy_proto::NodeId;
use ozzy_runtime::transport::decode_peer_identity;
use std::{collections::BTreeMap, net::IpAddr, sync::Arc, time::Instant};

/// One connection of a peer.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Arrival {
    connection: u64,
    /// Absent for a peer on this host that came over `ipc://`.
    pub(crate) address: Option<IpAddr>,
    pub(crate) since: Instant,
}

/// Each peer's newest connection. The dispatcher replaces the table when a
/// connection comes or goes; others read the latest one.
#[derive(Clone, Debug, Default)]
pub(crate) struct Arrivals(Arc<ArcSwap<BTreeMap<NodeId, Arrival>>>);

impl Arrivals {
    pub(crate) fn get(&self) -> Arc<BTreeMap<NodeId, Arrival>> {
        self.0.load_full()
    }

    /// Take over the socket's `connections`. One it had before keeps its
    /// time.
    pub(super) fn update(&self, connections: &[ConnectionStatus]) {
        let before = self.0.load();
        let now = Instant::now();
        let mut table = BTreeMap::new();
        for info in connections.iter().filter_map(|one| one.peer_info.as_ref()) {
            let identity = info.peer_identity.as_deref();
            let Some(peer) = identity.and_then(decode_peer_identity) else {
                continue;
            };
            let known = before.get(&peer);
            let known = known.filter(|known| known.connection == info.connection_id);
            let arrival = known.copied().unwrap_or(Arrival {
                connection: info.connection_id,
                address: info.peer_address.map(|address| address.ip()),
                since: now,
            });
            let newest = table.entry(peer).or_insert(arrival);
            if arrival.connection > newest.connection {
                *newest = arrival;
            }
        }
        self.0.store(Arc::new(table));
    }
}
