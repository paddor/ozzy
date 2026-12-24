use std::fs::OpenOptions;
use std::io::{self, Read};
use std::path::Path;

use ozzy_config::{
    BrokerIdentity, BrokerPlan, Deployment, DeploymentIdentity, HostResources, ValidatedDeployment,
};
use ozzy_proto::{GroupId, NodeId, PartitionIncarnation, TopicId, directory};
use ozzy_runtime::{SecretKey, frontend::TopicCatalog, replicated::BrokerAddress};
use uuid::Uuid;

use crate::{StartupError, files, io_error};

const MAX_CONFIG_BYTES: u64 = 16 * 1024 * 1024;

/// Validated metadata and local topology, not an opened/recovered partition store.
#[derive(Debug, Clone)]
pub struct CheckedConfig {
    /// Validated shared deployment settings.
    pub deployment: ValidatedDeployment,
    /// Exact persistent cluster and broker bindings.
    pub identity: DeploymentIdentity,
    /// Validated broker-local resources and partition placement.
    pub plan: BrokerPlan,
}

/// Draws node IDs for a broker's own SDK clients, under the broker's key when
/// it has one.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ClientIds(Option<ozzy_proto::access::PublicKey>);

impl ClientIds {
    pub(crate) fn fresh(self) -> NodeId {
        self.0.map_or_else(NodeId::new, |key| key.fresh_node_id())
    }
}

impl CheckedConfig {
    /// Node IDs for the SDK clients this broker runs itself.
    pub(crate) fn client_ids(&self) -> Result<ClientIds, StartupError> {
        Ok(ClientIds(self.local_broker()?.public_key))
    }

    /// This broker's entry in the checked deployment.
    pub fn local_broker(&self) -> Result<&ozzy_config::Broker, StartupError> {
        Ok(self.deployment.deployment().broker(&self.plan.name)?)
    }

    /// The root of this broker's first device, which holds the broker's
    /// own markers and records.
    pub(crate) fn first_device_root(&self) -> Result<Option<&Path>, StartupError> {
        let devices = &self.local_broker()?.devices;
        Ok(devices.values().next().map(|device| device.root.as_path()))
    }

    /// [`Self::broker_addresses`] for the SDK clients this broker runs
    /// itself. A broker that serves without its `key` is a simulated one,
    /// and its peers prove nothing either.
    pub(crate) fn own_addresses(
        &self,
        key: Option<&SecretKey>,
    ) -> Result<Vec<BrokerAddress>, StartupError> {
        let mut brokers = self.broker_addresses()?;
        if key.is_none() {
            for broker in &mut brokers {
                broker.public_key = None;
            }
        }
        Ok(brokers)
    }

    /// SDK addresses of every configured broker, in persistent order.
    pub fn broker_addresses(&self) -> Result<Vec<BrokerAddress>, StartupError> {
        let deployment = self.deployment.deployment();
        self.identity
            .brokers
            .iter()
            .map(|(name, id)| {
                let endpoints = &deployment.broker(name)?.endpoints;
                let parse = |endpoint: &str| {
                    endpoint
                        .parse()
                        .map_err(|error| StartupError::Frontend(format!("broker {name}: {error}")))
                };
                Ok(BrokerAddress {
                    node: NodeId::from_bytes(*id.as_bytes()),
                    endpoint: parse(&endpoints.peer)?,
                    data_endpoint: parse(&endpoints.data_peer)?,
                    reader_endpoint: None,
                    public_key: deployment.broker(name)?.public_key,
                })
            })
            .collect()
    }

    /// The endpoints of every configured broker as topic metadata names
    /// them, in persistent order.
    pub(crate) fn broker_endpoints(&self) -> Result<Vec<directory::BrokerEndpoint>, StartupError> {
        let deployment = self.deployment.deployment();
        self.identity
            .brokers
            .iter()
            .map(|(name, id)| {
                let endpoints = &deployment.broker(name)?.endpoints;
                Ok(directory::BrokerEndpoint {
                    node: NodeId::from_bytes(*id.as_bytes()),
                    peer: endpoints.peer.clone(),
                    reader_pub: endpoints.reader_pub.clone(),
                    follower_pub: endpoints.follower_pub.clone(),
                })
            })
            .collect()
    }

    /// SDK-visible immutable topic identity from the checked deployment record.
    /// Neither local shard placement nor runtime leader guesses enter this table.
    pub fn topic_catalog(&self) -> Result<TopicCatalog, StartupError> {
        let deployment = self.deployment.deployment();
        let brokers = self.broker_endpoints()?;
        let mut pages = Vec::new();
        let policy = self.identity.mode.policy();
        for (name, topic) in &self.identity.topics {
            for chunk in topic
                .partitions
                .chunks(directory::Limits::default().partitions)
            {
                let partitions = chunk.iter().map(topic_partition).collect();
                pages.push(directory::TopicPage {
                    id: TopicId::from_bytes(*topic.id.as_bytes()),
                    name: name.clone(),
                    partitioner_seed: topic.partitioner_seed,
                    total: topic.partitions.len() as u32,
                    policy,
                    brokers: brokers.clone(),
                    first: chunk[0].partition,
                    partitions,
                });
            }
        }
        TopicCatalog::new(
            pages,
            deployment.limits.max_topics,
            deployment.limits.max_partitions,
        )
        .map_err(|error| StartupError::Runtime(error.to_string()))
    }
}

/// The directory entry of one partition in the identity record.
fn topic_partition(partition: &ozzy_config::PartitionIdentity) -> directory::TopicPartition {
    directory::TopicPartition {
        number: partition.partition,
        group: GroupId::from_bytes(*partition.group.as_bytes()),
        config_epoch: partition.config_epoch,
        incarnation: PartitionIncarnation::from_bytes(*partition.incarnation.as_bytes()),
        members: partition
            .members
            .iter()
            .map(|id| NodeId::from_bytes(*id.as_bytes()))
            .collect(),
    }
}

/// Load a bounded config document without formatting or opening any stores.
pub fn load_deployment(path: &Path) -> Result<ValidatedDeployment, StartupError> {
    Ok(Deployment::parse(&read_bounded(path, MAX_CONFIG_BYTES)?)?.validate()?)
}

/// Publish shared identity once. Existing files, including damaged ones, are never
/// replaced. Generate on one host, then distribute the exact record to all brokers.
/// The parent directory must already exist; no storage roots are created here.
pub fn initialize_identity(
    deployment: &ValidatedDeployment,
    path: &Path,
    next_id: impl FnMut() -> Uuid,
) -> Result<DeploymentIdentity, StartupError> {
    let identity = deployment.initialize(next_id)?;
    files::publish(path, &identity.encode()?, false)?;
    Ok(identity)
}

/// Persist expected local volume/store IDs before explicit segment formatting.
/// This never discovers IDs from data directories or opens partition stores.
pub fn initialize_broker_identity(
    checked: &CheckedConfig,
    path: &Path,
    next_id: impl FnMut() -> Uuid,
) -> Result<BrokerIdentity, StartupError> {
    let identity = checked.deployment.initialize_broker_identity(
        &checked.identity,
        &checked.plan.name,
        next_id,
    )?;
    files::publish(path, &identity.encode()?, false)?;
    Ok(identity)
}

/// Load exact local bindings for startup. Missing or damaged identity is fatal.
pub fn load_broker_identity(
    checked: &CheckedConfig,
    path: &Path,
) -> Result<BrokerIdentity, StartupError> {
    let bytes = read_bounded(path, identity_byte_limit(&checked.deployment)?)?;
    let identity = BrokerIdentity::decode(&bytes)?;
    checked
        .deployment
        .check_broker_identity(&checked.identity, &checked.plan.name, &identity)?;
    Ok(identity)
}

/// Read established identity and validate selected placement. Missing, corrupt or
/// incompatible identity is an error, never an instruction to create a new one.
pub fn check_config(
    deployment: ValidatedDeployment,
    identity_path: &Path,
    broker: &str,
    host: &HostResources,
) -> Result<CheckedConfig, StartupError> {
    let maximum = identity_byte_limit(&deployment)?;
    let identity = DeploymentIdentity::decode(&read_bounded(identity_path, maximum)?)?;
    checked(deployment, identity, broker, host)
}

/// Validate selected placement against an identity already in hand.
pub(crate) fn checked(
    deployment: ValidatedDeployment,
    identity: DeploymentIdentity,
    broker: &str,
    host: &HostResources,
) -> Result<CheckedConfig, StartupError> {
    deployment.check_identity(&identity)?;
    let plan = deployment.broker_plan(broker, host)?;
    crate::check_partition_limits(&deployment, &plan)?;
    Ok(CheckedConfig {
        deployment,
        identity,
        plan,
    })
}

pub(crate) fn identity_byte_limit(deployment: &ValidatedDeployment) -> Result<u64, StartupError> {
    let config = deployment.deployment();
    let partitions: u64 = config
        .topics
        .values()
        .map(|topic| u64::from(topic.partitions))
        .sum();
    partitions
        .checked_mul(1024)
        .and_then(|size| size.checked_add(MAX_CONFIG_BYTES))
        .ok_or_else(|| StartupError::Host("identity size limit overflow".to_owned()))
}

pub(crate) fn read_bounded(path: &Path, maximum: u64) -> Result<String, StartupError> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        // Do not follow a final symlink or block on a FIFO disguised as config.
        options.custom_flags(
            (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK)
                .bits()
                .cast_signed(),
        );
    }
    let file = options.open(path).map_err(|error| io_error(path, error))?;
    let metadata = file.metadata().map_err(|error| io_error(path, error))?;
    if !metadata.is_file() || metadata.len() > maximum {
        return Err(io_error(
            path,
            io::Error::new(io::ErrorKind::InvalidData, "expected bounded regular file"),
        ));
    }
    let mut contents = String::new();
    file.take(maximum + 1)
        .read_to_string(&mut contents)
        .map_err(|error| io_error(path, error))?;
    if contents.len() as u64 > maximum {
        return Err(io_error(
            path,
            io::Error::new(
                io::ErrorKind::InvalidData,
                "file grew beyond configured bound",
            ),
        ));
    }
    Ok(contents)
}
