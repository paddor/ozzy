#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![cfg_attr(
    test,
    allow(
        clippy::unwrap_used,
        clippy::expect_used,
        clippy::panic,
        clippy::unreachable,
        clippy::too_many_lines,
        clippy::too_many_arguments,
        reason = "product code is linted without cfg(test)"
    )
)]

use ozzy::{
    BrokerAddress, NodeId,
    deployment::{Deployment, DeploymentError},
};
use std::fmt;

/// Why a gateway's settings could not be read from a deployment.
#[derive(Debug)]
pub enum SettingsError {
    /// The deployment could not be read, or has no such broker.
    Deployment(DeploymentError),
    /// The deployment's brokers set no `kafka` endpoint.
    NoListener(String),
}

impl fmt::Display for SettingsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Deployment(error) => error.fmt(f),
            Self::NoListener(broker) => {
                write!(f, "broker {broker} has no kafka endpoint in the deployment")
            }
        }
    }
}

impl std::error::Error for SettingsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Deployment(error) => Some(error),
            Self::NoListener(_) => None,
        }
    }
}

impl From<DeploymentError> for SettingsError {
    fn from(error: DeploymentError) -> Self {
        Self::Deployment(error)
    }
}

/// What the gateway beside one broker needs from the deployment.
#[derive(Debug, Clone)]
pub struct Settings {
    /// The broker this gateway runs beside.
    pub node: NodeId,
    /// `host:port` the gateway listens on for Kafka clients.
    pub listen: String,
    /// `host:port` Kafka clients reach each broker's gateway at, in the
    /// order of the broker names.
    pub gateways: Vec<(NodeId, String)>,
    /// Every broker's SDK address. The broker beside this gateway is
    /// reached over its local endpoints when it has them.
    pub brokers: Vec<BrokerAddress>,
}

impl Settings {
    /// The settings of the gateway beside broker `broker`.
    pub fn new(deployment: &Deployment, broker: &str) -> Result<Self, SettingsError> {
        let node = deployment.node(broker)?;
        let listener = (deployment.config().broker(broker))
            .ok()
            .and_then(|broker| broker.endpoints.kafka.as_deref())
            .ok_or_else(|| SettingsError::NoListener(broker.to_owned()))?;
        Ok(Self {
            node,
            listen: address(listener).to_owned(),
            gateways: (deployment.kafka().into_iter())
                .map(|(node, endpoint)| (node, address(endpoint).to_owned()))
                .collect(),
            brokers: deployment.brokers(Some(broker))?,
        })
    }
}

/// The `host:port` of a validated `tcp://host:port` endpoint.
fn address(endpoint: &str) -> &str {
    endpoint.strip_prefix("tcp://").unwrap_or(endpoint)
}

#[cfg(test)]
mod tests;
