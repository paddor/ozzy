//! Broker routes from the checked configuration: peers, followers, and repairs.

use super::super::failure;
use crate::{CheckedConfig, StartupError};
use omq_tokio::Endpoint;
use ozzy_proto::{NodeId, access::PublicKey};
use std::collections::BTreeMap;

/// Where every other configured broker takes the traffic of its peers.
pub(super) fn peer_endpoints(
    checked: &CheckedConfig,
    local: NodeId,
) -> Result<BTreeMap<NodeId, Endpoint>, StartupError> {
    let deployment = checked.deployment.deployment();
    checked
        .identity
        .brokers
        .iter()
        .filter(|(_, id)| NodeId::from_bytes(*id.as_bytes()) != local)
        .map(|(name, id)| {
            let endpoint = deployment.broker(name)?.endpoints.broker_peer.as_ref();
            let endpoint = endpoint.ok_or_else(|| failure(BROKER_ENDPOINTS))?;
            let node = NodeId::from_bytes(*id.as_bytes());
            Ok((node, endpoint.parse().map_err(failure)?))
        })
        .collect()
}

pub(super) fn follower_routes(
    checked: &CheckedConfig,
    local: NodeId,
    brokers: &BTreeMap<NodeId, Endpoint>,
    runtime: &ozzy_runtime::frontend::RuntimeRoutes,
) -> Result<crate::FollowerRoutes, StartupError> {
    let deployment = checked.deployment.deployment();
    let mut followers = crate::FollowerRoutes {
        runtime: runtime.clone(),
        ..crate::FollowerRoutes::default()
    };
    followers.local = local_placements(checked)?;
    for (name, id) in &checked.identity.brokers {
        let broker = NodeId::from_bytes(*id.as_bytes());
        if broker == local {
            continue;
        }
        if let Some(endpoint) = &deployment.broker(name)?.endpoints.follower_pub {
            followers
                .publications
                .insert(broker, endpoint.parse().map_err(failure)?);
        }
        let mut shards = checked.deployment.shard_ids(name)?;
        shards.sort_unstable();
        followers.shards.insert(broker, shards);
        for placement in checked.deployment.partition_placements(name)? {
            let partition = checked
                .identity
                .partition(&placement.topic, placement.partition)?;
            followers.destinations.insert(
                (
                    broker,
                    ozzy_proto::GroupId::from_bytes(*partition.group.as_bytes()),
                ),
                placement.shard,
            );
        }
        for lane in 0..crate::frontend::REPAIR_LANES {
            let alias = crate::FollowerRoutes::identity(broker, local, lane);
            if alias == local
                || brokers.contains_key(&alias)
                || followers.incoming.insert(alias, (broker, lane)).is_some()
            {
                return Err(failure("repair identity collision"));
            }
        }
    }
    Ok(followers)
}

/// The key behind every identity that belongs to one broker: its node ID,
/// and the labels of its repair links to this one.
pub(super) fn broker_keys(
    checked: &CheckedConfig,
    followers: &crate::FollowerRoutes,
) -> Result<BTreeMap<NodeId, PublicKey>, StartupError> {
    let deployment = checked.deployment.deployment();
    let mut keys = BTreeMap::new();
    for (name, id) in &checked.identity.brokers {
        let key = deployment.broker(name)?.public_key;
        let key = key.ok_or_else(|| failure(format!("broker {name} has no public key")))?;
        keys.insert(NodeId::from_bytes(*id.as_bytes()), key);
    }
    for (&label, (broker, _)) in &followers.incoming {
        let key = keys.get(broker).copied();
        keys.insert(label, key.ok_or_else(|| failure("unknown repair broker"))?);
    }
    Ok(keys)
}

/// The shard of every configured partition on this broker.
fn local_placements(
    checked: &CheckedConfig,
) -> Result<BTreeMap<ozzy_proto::GroupId, u32>, StartupError> {
    let mut local = BTreeMap::new();
    for placement in &checked.plan.partitions {
        let partition = checked
            .identity
            .partition(&placement.topic, placement.partition)?;
        local.insert(
            ozzy_proto::GroupId::from_bytes(*partition.group.as_bytes()),
            placement.shard,
        );
    }
    Ok(local)
}

const BROKER_ENDPOINTS: &str =
    "replicated brokers each need a broker_peer and a follower_pub endpoint";

/// Replicated brokers each need the endpoints that the others connect to.
pub(super) fn require_broker_endpoints(checked: &CheckedConfig) -> Result<(), StartupError> {
    let brokers = &checked.deployment.deployment().brokers;
    let complete = brokers.values().all(|broker| {
        broker.endpoints.broker_peer.is_some() && broker.endpoints.follower_pub.is_some()
    });
    if checked.identity.brokers.len() == 3 && !complete {
        return Err(failure(BROKER_ENDPOINTS));
    }
    Ok(())
}
