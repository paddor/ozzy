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

pub mod altering;
pub mod api;
pub mod batch;
pub mod catalog;
pub mod cluster;
pub mod configs;
pub mod coordinator;
pub mod cursors;
pub mod deleting;
pub mod fetch;
pub mod gateway;
pub mod groups;
pub mod listing;
pub mod membership;
pub mod metadata;
pub mod offsets;
pub mod produce;
pub mod record;
pub mod rights;
pub mod routes;
pub mod sasl;
pub mod scram;
pub mod server;
pub mod tls;
pub mod topics;
pub mod users;
pub mod wire;
pub mod writers;

use ozzy::{
    NodeId, SecretKey,
    admin::Address,
    client::Target,
    deployment::{Deployment, DeploymentError, admin_address},
};
use std::{fmt, time::Duration};

/// Why a gateway's settings could not be read from a deployment.
#[derive(Debug)]
pub enum SettingsError {
    /// The deployment could not be read, or has no such broker.
    Deployment(DeploymentError),
    /// The deployment's brokers set no `kafka` endpoint.
    NoListener(String),
    /// The groups topic breaks a rule it must meet.
    Groups(String),
    /// Users cannot sign in without this.
    Users(&'static str),
}

impl fmt::Display for SettingsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Deployment(error) => error.fmt(f),
            Self::NoListener(broker) => {
                write!(f, "broker {broker} has no kafka endpoint in the deployment")
            }
            Self::Groups(rule) => f.write_str(rule),
            Self::Users(missing) => write!(f, "Kafka users need {missing}"),
        }
    }
}

impl std::error::Error for SettingsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Deployment(error) => Some(error),
            Self::NoListener(_) | Self::Groups(_) | Self::Users(_) => None,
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
    /// Every broker's SDK address, and the gateway's key in a deployment with
    /// keys. The broker beside this gateway is reached over its local
    /// endpoints when it has them.
    pub target: Target,
    /// The cluster's ID.
    pub cluster: String,
    /// The topics of the deployment TOML, by name, with what it sets.
    pub topics: Vec<(String, configs::Topic)>,
    /// Partitions the gateway may route to: those of the TOML's topics and
    /// the room for topics created later.
    pub partitions: usize,
    /// The groups topic, if the TOML declares one. Without it the gateway
    /// serves no consumer groups.
    pub groups: Option<groups::topic::Declared>,
    /// The admin endpoint of the gateway's broker. Without it, Kafka
    /// clients create, delete, and list no topics at run time.
    pub admin: Option<Address>,
    /// What topics created at run time have.
    pub class: catalog::Class,
    /// The certificate Kafka clients see before their users sign in. Without
    /// it the network is trusted, and every client may do what the gateway
    /// may.
    pub users: Option<tls::Files>,
}

impl Settings {
    /// The settings of the gateway beside broker `broker`. In a deployment
    /// with keys it acts as the principal that holds `key`.
    pub fn new(
        deployment: &Deployment,
        broker: &str,
        key: Option<SecretKey>,
    ) -> Result<Self, SettingsError> {
        let node = deployment.node(broker)?;
        let groups = (deployment.config().topics.get(groups::topic::NAME)).map(|topic| {
            groups::topic::Declared {
                partitions: topic.partitions,
                segment_bytes: topic.segment_bytes,
                max_age_secs: topic.retention.max_age_secs,
                max_bytes: topic.retention.max_bytes,
                delayed: topic.delay.is_some(),
            }
        });
        if let Some(declared) = &groups {
            declared.check().map_err(SettingsError::Groups)?;
        }
        let endpoints = (deployment.config().broker(broker)).ok();
        let endpoints = endpoints.map(|broker| &broker.endpoints);
        let listener = endpoints
            .and_then(|endpoints| endpoints.kafka.as_deref())
            .ok_or_else(|| SettingsError::NoListener(broker.to_owned()))?;
        let config = deployment.config();
        let class = class(deployment);
        let copies = class.copies;
        Ok(Self {
            node,
            listen: address(listener).to_owned(),
            gateways: (deployment.kafka().into_iter())
                .map(|(node, endpoint)| (node, address(endpoint).to_owned()))
                .collect(),
            admin: admin_address(config, broker, key.as_ref())?,
            target: deployment.target(Some(broker), key)?,
            cluster: deployment.identity().cluster.to_string(),
            // TODO: create the groups topic `kafka-groups` through the SDK
            // once the SDK can create topics, as Kafka creates its offsets
            // topic on first use. Until then the deployment TOML declares it.
            // The groups topic is the gateway's own, not a Kafka topic.
            topics: {
                (config.topics.iter())
                    .filter(|(name, _)| *name != groups::topic::NAME)
                    .map(|(name, topic)| {
                        let declared = configs::Topic {
                            segment_bytes: topic.segment_bytes,
                            retention_secs: topic.retention.max_age_secs,
                            retention_bytes: topic.retention.max_bytes,
                            copies,
                            created: false,
                        };
                        (name.clone(), declared)
                    })
                    .collect()
            },
            partitions: {
                let listed = config
                    .topics
                    .values()
                    .map(|topic| topic.partitions as usize);
                let created = config.runtime_topics.as_ref();
                listed.sum::<usize>() + created.map_or(0, |class| class.max_partitions)
            },
            groups,
            class,
            users: None,
        })
    }

    /// Have users sign in, over TLS with the certificate and key of `files`.
    ///
    /// # Errors
    ///
    /// Fails without a key of the gateway's own or an admin endpoint beside
    /// it: its broker tells it the users there.
    pub fn with_users(self, files: tls::Files) -> Result<Self, SettingsError> {
        let missing = match &self.admin {
            None => "an admin endpoint on the gateway's broker",
            Some(address) if address.keys.is_none() => "a deployment with keys, and the gateway's",
            Some(_) => {
                let users = Some(files);
                return Ok(Self { users, ..self });
            }
        };
        Err(SettingsError::Users(missing))
    }

    /// The cluster as this gateway tells Kafka clients about it.
    pub fn view(&self) -> cluster::View {
        cluster::View {
            cluster: self.cluster.clone(),
            local: self.node,
            gateways: self.gateways.clone(),
            topics: self.topics.clone(),
            class: self.class,
            cached_topics: 1024,
            leader_wait: Duration::from_millis(500),
        }
    }
}

/// What the topics Kafka clients create in `deployment` have.
fn class(deployment: &Deployment) -> catalog::Class {
    let config = deployment.config();
    let created = config.runtime_topics.as_ref();
    let dedup = created.and_then(|class| class.deduplication);
    let dedup = dedup.map(|dedup| [dedup.window_millis, dedup.max_entries, dedup.max_bytes]);
    let segment_bytes = created.map_or(0, |class| class.segment_bytes);
    catalog::Class::new(config.brokers.len(), segment_bytes, dedup)
}

/// The `host:port` of a validated `tcp://host:port` endpoint.
fn address(endpoint: &str) -> &str {
    endpoint.strip_prefix("tcp://").unwrap_or(endpoint)
}

#[cfg(test)]
mod tests;
