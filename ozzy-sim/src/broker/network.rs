//! TCP setup shared by installed language packages and their benchmarks.
#![allow(clippy::unwrap_used)]
use super::Cluster;
use ozzy_config::{Admin, Deployment, DeploymentMode};
use ozzy_io::simulation::ImageLimits;
use ozzy_proto::access::PublicKey;
use ozzy_runtime::SecretKey;
use std::{net::TcpListener, path::Path};

/// Start the real broker with bounded memory storage and ephemeral TCP endpoints.
/// Optional layout supplies segment bytes and retention bytes per partition.
pub async fn cluster(
    mode: DeploymentMode,
    transport: &str,
    bytes: usize,
    layout: Option<(u64, u64)>,
) -> Cluster {
    cluster_configured(mode, transport, bytes, layout, |_| {}).await
}

/// [`cluster`], with `configure` changing the deployment before its
/// endpoints are chosen.
pub async fn cluster_configured(
    mode: DeploymentMode,
    transport: &str,
    bytes: usize,
    layout: Option<(u64, u64)>,
    configure: impl FnOnce(&mut ozzy_config::Deployment),
) -> Cluster {
    let mut limits = media(bytes);
    if let Some((segment, _)) = layout {
        limits.file_bytes = limits.file_bytes.max(segment as usize);
    }
    Cluster::configured_sized(mode, None, limits, |deployment| {
        let topic = deployment.topics.get_mut("orders").unwrap();
        topic.max_append_bytes = 256 * 1024;
        if let Some((segment, bytes)) = layout {
            topic.retention.max_bytes = Some(bytes);
            topic.segment_bytes = segment;
        }
        configure(deployment);
        listen(deployment, transport);
    })
    .await
}

/// [`cluster`] over TCP, where every broker has a key and `client` is the key
/// of an administrator. `configure` changes the deployment first.
pub async fn cluster_keyed(
    mode: DeploymentMode,
    bytes: usize,
    client: PublicKey,
    configure: impl FnOnce(&mut Deployment),
) -> Cluster {
    let count = if mode == DeploymentMode::Single { 1 } else { 3 };
    let keys: Vec<_> = (0..count).map(|_| SecretKey::generate()).collect();
    let brokers: Vec<_> = keys.iter().map(SecretKey::public).collect();
    Cluster::configured_keyed(mode, media(bytes), keys, |deployment| {
        deployment
            .topics
            .get_mut("orders")
            .unwrap()
            .max_append_bytes = 256 * 1024;
        for (broker, key) in deployment.brokers.values_mut().zip(brokers) {
            broker.public_key = Some(key);
        }
        let admin = Admin { keys: vec![client] };
        deployment.admins.insert("client".into(), admin);
        configure(deployment);
        listen(deployment, "tcp");
    })
    .await
}

/// The cluster a packaged binding is tested against. With `transport`
/// "curve" it is TCP between brokers and a client with keys, and the client's
/// key goes to `key_file`.
pub async fn cluster_packaged(mode: DeploymentMode, transport: &str, key_file: &Path) -> Cluster {
    let bytes = 256 * 1024 * 1024;
    if transport != "curve" {
        return cluster(mode, transport, bytes, None).await;
    }
    let client = SecretKey::generate();
    client.create(key_file).unwrap();
    cluster_keyed(mode, bytes, client.public(), |_| {}).await
}

/// The default media bounds with room for `bytes` in all.
fn media(bytes: usize) -> ImageLimits {
    ImageLimits {
        total_bytes: bytes,
        ..super::IMAGE_LIMITS
    }
}

/// Give every broker unused endpoints of `transport`.
fn listen(deployment: &mut Deployment, transport: &str) {
    // Keep all probes bound until the complete deployment has unique ports.
    let mut listeners = Vec::new();
    let mut endpoint = || {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("{transport}://{}", listener.local_addr().unwrap());
        listeners.push(listener);
        endpoint
    };
    for broker in deployment.brokers.values_mut() {
        broker.endpoints.peer = endpoint();
        broker.endpoints.data_peer = endpoint();
        broker.endpoints.reader_pub = endpoint();
        if broker.endpoints.broker_peer.is_some() {
            broker.endpoints.broker_peer = Some(endpoint());
            broker.endpoints.follower_pub = Some(endpoint());
        }
    }
}

/// The public key of every broker, in the order of [`addresses`]. Empty in a
/// cluster without keys.
pub fn public_keys(cluster: &Cluster) -> Vec<String> {
    let keys = (cluster.configs.iter())
        .filter_map(|(checked, _)| checked.local_broker().unwrap().public_key);
    keys.map(|key| key.to_string()).collect()
}

/// Persistent IDs and control/data endpoints for clients of this cluster.
pub fn addresses(cluster: &Cluster) -> Vec<(String, String, String)> {
    cluster
        .configs
        .iter()
        .map(|(checked, local)| {
            let endpoints = &checked.deployment.deployment().brokers[&checked.plan.name].endpoints;
            (
                local.broker.to_string(),
                endpoints.peer.clone(),
                endpoints.data_peer.clone(),
            )
        })
        .collect()
}
