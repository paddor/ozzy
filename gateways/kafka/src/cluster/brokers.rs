//! The Kafka brokers clients see: each is the gateway beside one Ozzy
//! broker, and its position among the gateways is its Kafka node ID.

use super::ViewError;
use crate::api::sentinel;
use crate::metadata::{Broker, Nodes};
use ozzy::{BrokerLinks, NodeId};

/// Every gateway as a Kafka broker, and which one this is.
#[derive(Debug)]
pub struct Brokers {
    links: BrokerLinks,
    /// The Ozzy broker each gateway runs beside, by Kafka node ID.
    nodes: Vec<NodeId>,
    /// Each gateway's ID and address, by Kafka node ID.
    gateways: Vec<Broker>,
    /// This gateway's Kafka node ID.
    local: i32,
    /// The cluster's ID, as Kafka clients are told.
    cluster: String,
}

impl Brokers {
    /// The `gateways`, each an Ozzy broker and the `host:port` of the
    /// gateway beside it, with the gateway beside `local` as this one.
    /// `links` tell which brokers this one reaches.
    ///
    /// # Errors
    ///
    /// Fails when an address is not `host:port`, or no gateway is beside
    /// `local`.
    pub fn new(
        links: BrokerLinks,
        gateways: &[(NodeId, String)],
        local: NodeId,
        cluster: String,
    ) -> Result<Self, ViewError> {
        let mut listed = Vec::with_capacity(gateways.len());
        for (id, (_, address)) in gateways.iter().enumerate() {
            let invalid = || ViewError::Address(address.clone());
            let (host, port) = address.rsplit_once(':').ok_or_else(invalid)?;
            let port: u16 = port.parse().map_err(|_| invalid())?;
            // IPv6 hosts are bracketed in an address and bare in Metadata.
            let host = host.trim_start_matches('[').trim_end_matches(']');
            if host.is_empty() {
                return Err(invalid());
            }
            listed.push(Broker {
                id: node_id(id),
                host: host.to_owned(),
                port: i32::from(port),
            });
        }
        let nodes: Vec<NodeId> = gateways.iter().map(|(node, _)| *node).collect();
        let local = nodes.iter().position(|node| *node == local);
        Ok(Self {
            links,
            local: node_id(local.ok_or(ViewError::Local)?),
            nodes,
            gateways: listed,
            cluster,
        })
    }

    /// This gateway's Kafka node ID.
    pub const fn local(&self) -> i32 {
        self.local
    }

    /// The Kafka node ID of broker `node`, or [`sentinel::NO_NODE`].
    pub fn id(&self, node: NodeId) -> i32 {
        self.position(node).map_or(sentinel::NO_NODE, node_id)
    }

    /// The gateway beside broker `node` as Kafka clients know it.
    pub fn gateway(&self, node: NodeId) -> Option<&Broker> {
        self.gateways.get(self.position(node)?)
    }

    /// Where broker `node` is among the gateways.
    fn position(&self, node: NodeId) -> Option<usize> {
        self.nodes.iter().position(|other| *other == node)
    }

    /// Every gateway, the cluster's ID, and the controller.
    pub fn nodes(&self) -> Nodes<'_> {
        Nodes {
            brokers: &self.gateways,
            cluster: &self.cluster,
            controller: self.controller(),
        }
    }

    /// The gateway beside the first broker this one has a link to, or
    /// this one. Clients send topic administration to the controller, so
    /// they read what they wrote: brokers learn of a created or deleted
    /// topic one after another.
    fn controller(&self) -> i32 {
        let local = usize::try_from(self.local).ok();
        let linked = |(position, node): (usize, &NodeId)| {
            Some(position) == local || self.links.session(*node).is_some()
        };
        let first = self.nodes.iter().enumerate().find(|&entry| linked(entry));
        first.map_or(self.local, |(position, _)| node_id(position))
    }
}

/// The Kafka node ID of the gateway at `position`. Deployments have one or
/// three brokers.
fn node_id(position: usize) -> i32 {
    i32::try_from(position).unwrap_or(i32::MAX)
}
