//! Shared deployment placement for short integration and sustained simulation.
use ozzy_broker::CheckedConfig;
use ozzy_config::{
    Affinity, Broker, BrokerIdentity, Deployment, DeploymentMode, Endpoints, HostResources,
    IoBackend, QueueBudget, Shard,
};
use std::path::Path;
use uuid::Uuid;

const SINGLE: &str = include_str!("../../../ozzy-config/tests/fixtures/single.toml");

/// The cluster mode and the one topic's partition count.
#[derive(Clone, Copy, Debug)]
pub struct Shape {
    /// Single broker or a three-broker group.
    pub mode: DeploymentMode,
    /// Topic partition count.
    pub partitions: u32,
}

/// A host that fits every simulated deployment.
pub fn host() -> HostResources {
    HostResources {
        cpus: [(0, Some(0))].into(),
        memory_nodes: [0].into(),
        memory_bytes: 16 << 30,
        open_files: 1 << 20,
        linux_aio: true,
    }
}

/// Build trusted inproc endpoints and bounded shards without opening journal files.
pub fn deployment_with_resources(
    root: &Path,
    shape: Shape,
    resources: &HostResources,
    configure: impl FnOnce(&mut Deployment),
) -> Vec<(CheckedConfig, BrokerIdentity)> {
    let Shape { mode, partitions } = shape;
    let mut config = Deployment::parse(SINGLE).unwrap();
    config.cluster.mode = mode;
    let topic = config.topics.get_mut("orders").unwrap();
    topic.partitions = partitions;
    topic.segment_bytes = 1024 * 1024;
    topic.max_append_bytes = 64 * 1024;
    let template = config.brokers.remove("laptop").unwrap();
    for index in 0..if mode == DeploymentMode::Single { 1 } else { 3 } {
        let broker = inproc_broker(&template, root, mode, index);
        config.brokers.insert(format!("broker-{index}"), broker);
    }
    configure(&mut config);
    let deployment = config.validate().unwrap();
    let identity = deployment
        .initialize({
            let mut value = 0;
            move || {
                value += 1;
                Uuid::from_u128(value)
            }
        })
        .unwrap();
    identity
        .brokers
        .keys()
        .map(|name| {
            let local = deployment
                .initialize_broker_identity(&identity, name, Uuid::now_v7)
                .unwrap();
            (
                CheckedConfig {
                    plan: deployment.broker_plan(name, resources).unwrap(),
                    deployment: deployment.clone(),
                    identity: identity.clone(),
                },
                local,
            )
        })
        .collect()
}

/// Broker `index` from the template: fresh inproc endpoints, its own device
/// root with one pool writer, and `index + 1` shards.
fn inproc_broker(template: &Broker, root: &Path, mode: DeploymentMode, index: u32) -> Broker {
    let mut broker = template.clone();
    let namespace = uuid::Uuid::now_v7();
    broker.endpoints.peer = format!("inproc://{namespace}-peer");
    broker.endpoints.data_peer = format!("inproc://{namespace}-data");
    broker.endpoints.reader_pub = format!("inproc://{namespace}-readers");
    if mode == DeploymentMode::Three {
        connect_brokers(&mut broker.endpoints);
    }
    let device = broker.devices.get_mut("ssd").unwrap();
    device.root = root.join(format!("broker-{index}"));
    device.workers.backend = IoBackend::Pool;
    device.workers.write_threads = 1;
    broker.topology.shards = (0..=index)
        .map(|shard| Shard {
            id: shard * 7,
            device: "ssd".into(),
            affinity: Affinity::default(),
            budget: QueueBudget::default(),
        })
        .collect();
    broker
}

/// Give `endpoints` those that the other brokers connect to.
fn connect_brokers(endpoints: &mut Endpoints) {
    let namespace = Uuid::now_v7();
    endpoints.broker_peer = Some(format!("inproc://{namespace}-brokers"));
    endpoints.follower_pub = Some(format!("inproc://{namespace}-followers"));
}

/// The three-broker deployment that expands the single broker of `single`:
/// its entry stays, two inproc brokers join it, and `cluster.expanded_from`
/// names it. `configure` changes the rest. Returns every broker's checked
/// configuration with the expanded identity: the source first, which keeps
/// `local`, though its name sorts between those of the other two. So it
/// leads a later view than the first of some partitions.
pub fn expansion(
    single: &CheckedConfig,
    local: &BrokerIdentity,
    resources: &HostResources,
    configure: impl FnOnce(&mut Deployment),
) -> Vec<(CheckedConfig, BrokerIdentity)> {
    let source = single.plan.name.clone();
    let mut config = single.deployment.deployment().clone();
    config.cluster.mode = DeploymentMode::Three;
    config.cluster.expanded_from = Some(source.clone());
    let template = config.brokers[&source].clone();
    let root = template.devices["ssd"].root.parent().unwrap().to_path_buf();
    connect_brokers(&mut config.brokers.get_mut(&source).unwrap().endpoints);
    for (index, name) in [(1, "a-newcomer"), (2, "z-newcomer")] {
        let broker = inproc_broker(&template, &root, DeploymentMode::Three, index);
        config.brokers.insert(name.to_owned(), broker);
    }
    configure(&mut config);
    let deployment = config.validate().unwrap();
    let identity = deployment
        .expand_identity(&single.identity, {
            let mut value = 1000;
            move || {
                value += 1;
                Uuid::from_u128(value)
            }
        })
        .unwrap();
    let newcomers = identity.brokers.keys().filter(|name| **name != source);
    std::iter::once(&source)
        .chain(newcomers)
        .map(|name| {
            let local = if *name == source {
                local.clone()
            } else {
                deployment
                    .initialize_broker_identity(&identity, name, Uuid::now_v7)
                    .unwrap()
            };
            (
                CheckedConfig {
                    plan: deployment.broker_plan(name, resources).unwrap(),
                    deployment: deployment.clone(),
                    identity: identity.clone(),
                },
                local,
            )
        })
        .collect()
}
