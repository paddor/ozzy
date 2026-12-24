//! A client's view of a deployment: the deployment TOML and the shared
//! identity file give every broker's ID and endpoints. Gateways,
//! connectors, and tools read them here instead of taking addresses by hand.

use crate::{BrokerAddress, Endpoint, NodeId, SecretKey, admin::Address, client::Target};
use ozzy_config::{ConfigError, DeploymentIdentity, ValidatedDeployment};
use std::{
    fmt,
    path::{Path, PathBuf},
};

/// Largest deployment or identity document a client reads.
const MAX_BYTES: u64 = 16 * 1024 * 1024;

/// Why a deployment could not be read.
#[derive(Debug)]
pub enum DeploymentError {
    /// The TOML or the identity is invalid, or they do not belong together.
    Config(ConfigError),
    /// A file could not be read, or is not a regular file within bounds.
    Io {
        /// The file.
        path: PathBuf,
        /// What reading it returned.
        source: std::io::Error,
    },
    /// The deployment has no broker of this name.
    UnknownBroker(String),
    /// The brokers have public keys and the client no secret key, or the
    /// other way round.
    Key {
        /// Whether the brokers have public keys.
        needed: bool,
    },
    /// A broker's endpoint is not one this SDK connects to.
    Endpoint {
        /// The broker's configured name.
        broker: String,
        /// What the transport said about the endpoint.
        reason: String,
    },
}

impl fmt::Display for DeploymentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => error.fmt(f),
            Self::Io { path, source } => write!(f, "{}: {source}", path.display()),
            Self::UnknownBroker(name) => write!(f, "unknown broker {name}"),
            Self::Key { needed: true } => {
                f.write_str("the brokers have public keys, so a secret key is needed")
            }
            Self::Key { needed: false } => {
                f.write_str("the brokers have no public keys, so they take no secret key")
            }
            Self::Endpoint { broker, reason } => write!(f, "broker {broker}: {reason}"),
        }
    }
}

impl std::error::Error for DeploymentError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Config(error) => Some(error),
            Self::Io { source, .. } => Some(source),
            Self::UnknownBroker(_) | Self::Key { .. } | Self::Endpoint { .. } => None,
        }
    }
}

impl From<ConfigError> for DeploymentError {
    fn from(error: ConfigError) -> Self {
        Self::Config(error)
    }
}

/// Where broker `name` of `config` answers admin requests, for a client with
/// `key`. `None` when the broker has no admin endpoint.
pub fn admin_address(
    config: &ozzy_config::Deployment,
    name: &str,
    key: Option<&SecretKey>,
) -> Result<Option<Address>, DeploymentError> {
    let broker = config.brokers.get(name);
    let broker = broker.ok_or_else(|| DeploymentError::UnknownBroker(name.to_owned()))?;
    let keys = match (key, broker.public_key) {
        (Some(key), Some(broker)) => Some((key.clone(), broker)),
        (None, None) => None,
        (_, broker) => {
            let needed = broker.is_some();
            return Err(DeploymentError::Key { needed });
        }
    };
    let endpoint = broker.endpoints.admin.clone();
    Ok(endpoint.map(|endpoint| Address { endpoint, keys }))
}

/// Where broker `name` of `config`, whose persistent ID is `node`, serves
/// clients. A client on the host of broker `beside` reaches that one over its
/// `local` endpoints when it has them.
pub fn broker_address(
    config: &ozzy_config::Deployment,
    name: &str,
    node: NodeId,
    beside: Option<&str>,
) -> Result<BrokerAddress, DeploymentError> {
    let broker = config.brokers.get(name);
    let broker = broker.ok_or_else(|| DeploymentError::UnknownBroker(name.to_owned()))?;
    let parse = |endpoint: &str| {
        endpoint.parse::<Endpoint>().map_err(|error| {
            let (broker, reason) = (name.to_owned(), error.to_string());
            DeploymentError::Endpoint { broker, reason }
        })
    };
    let (peer, data, reader) = broker.endpoints.client(beside == Some(name));
    Ok(BrokerAddress {
        node,
        endpoint: parse(peer)?,
        data_endpoint: parse(data)?,
        reader_endpoint: reader.map(parse).transpose()?,
        public_key: broker.public_key,
    })
}

/// A validated deployment with the identity its brokers share.
#[derive(Debug, Clone)]
pub struct Deployment {
    config: ValidatedDeployment,
    identity: DeploymentIdentity,
}

impl Deployment {
    /// Validate a deployment TOML and check the shared identity against it.
    pub fn parse(config: &str, identity: &str) -> Result<Self, DeploymentError> {
        let config = ozzy_config::Deployment::parse(config)?.validate()?;
        let identity = DeploymentIdentity::decode(identity)?;
        config.check_identity(&identity)?;
        Ok(Self { config, identity })
    }

    /// Read and check the deployment TOML at `config` and the shared
    /// identity file at `identity`.
    pub fn load(config: &Path, identity: &Path) -> Result<Self, DeploymentError> {
        Self::parse(&read(config)?, &read(identity)?)
    }

    /// The deployment's settings.
    pub fn config(&self) -> &ozzy_config::Deployment {
        self.config.deployment()
    }

    /// The identity every broker of the deployment shares.
    pub fn identity(&self) -> &DeploymentIdentity {
        &self.identity
    }

    /// The persistent ID of broker `name`.
    pub fn node(&self, name: &str) -> Result<NodeId, DeploymentError> {
        (self.identity.brokers.get(name))
            .map(|id| NodeId::from_bytes(*id.as_bytes()))
            .ok_or_else(|| DeploymentError::UnknownBroker(name.to_owned()))
    }

    /// What a client with `key` connects to: [`Self::brokers`].
    pub fn target(
        &self,
        beside: Option<&str>,
        key: Option<SecretKey>,
    ) -> Result<Target, DeploymentError> {
        let needed = self.config().authenticated();
        if needed != key.is_some() {
            return Err(DeploymentError::Key { needed });
        }
        let brokers = self.brokers(beside)?;
        Ok(Target { brokers, key })
    }

    /// The address of every broker, in the order of their names.
    ///
    /// A client on the host of broker `beside` reaches that broker over its
    /// `local` endpoints when it has them, and every other broker over its
    /// main endpoints.
    pub fn brokers(&self, beside: Option<&str>) -> Result<Vec<BrokerAddress>, DeploymentError> {
        if let Some(name) = beside {
            self.node(name)?;
        }
        (self.identity.brokers.keys())
            .map(|name| broker_address(self.config(), name, self.node(name)?, beside))
            .collect()
    }

    /// The address Kafka clients reach each broker's gateway at, in the
    /// order of the broker names. Empty when the deployment has no gateway.
    pub fn kafka(&self) -> Vec<(NodeId, &str)> {
        (self.identity.brokers.iter())
            .filter_map(|(name, id)| {
                let endpoints = &self.config().broker(name).ok()?.endpoints;
                Some((
                    NodeId::from_bytes(*id.as_bytes()),
                    endpoints.kafka_address()?,
                ))
            })
            .collect()
    }
}

/// The text of the regular file at `path`, within [`MAX_BYTES`].
fn read(path: &Path) -> Result<String, DeploymentError> {
    let failed = |source| {
        let path = path.to_owned();
        DeploymentError::Io { path, source }
    };
    let metadata = std::fs::metadata(path).map_err(failed)?;
    if !metadata.is_file() || metadata.len() > MAX_BYTES {
        let reason = "not a regular file of at most 16 MiB";
        return Err(failed(std::io::Error::other(reason)));
    }
    std::fs::read_to_string(path).map_err(failed)
}

#[cfg(test)]
mod tests;
