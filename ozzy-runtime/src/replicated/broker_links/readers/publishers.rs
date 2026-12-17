//! Where each broker publishes live records for this client.

use super::super::{BrokerLinkError, BrokerLinksConfig};
use ozzy_proto::NodeId;
use std::{cell::RefCell, collections::BTreeMap};

/// The reader PUB endpoint of each broker. Topic metadata names it, unless
/// the configuration fixes one for a broker: a client on a broker's host
/// reads from that broker's local endpoint.
#[derive(Debug)]
pub(in super::super) struct Publishers {
    known: RefCell<BTreeMap<NodeId, Option<omq_tokio::Endpoint>>>,
    fixed: std::collections::BTreeSet<NodeId>,
}

impl Publishers {
    pub(in super::super) fn new(config: &BrokerLinksConfig) -> Self {
        let brokers = config.brokers.iter();
        Self {
            known: RefCell::new(
                brokers
                    .clone()
                    .map(|broker| (broker.node, broker.reader_endpoint.clone()))
                    .collect(),
            ),
            fixed: brokers
                .filter(|broker| broker.reader_endpoint.is_some())
                .map(|broker| broker.node)
                .collect(),
        }
    }

    /// Take the endpoints topic metadata names for `brokers`. An unknown
    /// broker, or an endpoint that differs from an earlier answer, is a
    /// configuration error and installs nothing.
    pub(in super::super) fn install(
        &self,
        brokers: &[ozzy_proto::directory::BrokerEndpoint],
    ) -> Result<(), BrokerLinkError> {
        let endpoints = brokers
            .iter()
            .filter(|broker| !self.fixed.contains(&broker.node))
            .map(|broker| {
                broker
                    .reader_pub
                    .parse::<omq_tokio::Endpoint>()
                    .map(|endpoint| (broker.node, endpoint))
                    .map_err(BrokerLinkError::from)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut known = self.known.borrow_mut();
        if endpoints.iter().any(|(node, endpoint)| {
            known
                .get(node)
                .is_none_or(|old| old.as_ref().is_some_and(|old| old != endpoint))
        }) {
            return Err(BrokerLinkError::Configuration);
        }
        for (node, endpoint) in endpoints {
            known.insert(node, Some(endpoint));
        }
        Ok(())
    }

    pub(in super::super) fn get(&self, node: NodeId) -> Option<omq_tokio::Endpoint> {
        self.known.borrow().get(&node).cloned().flatten()
    }
}
