//! Owner configuration: broker addresses, shared-link bounds, and their
//! validation before any socket opens.

use super::{AppendLinkLimits, BrokerLinkError, ReaderLinkLimits, SdkClock, readers};
use crate::SecretKey;
use omq_tokio::{Endpoint, Options};
use ozzy_proto::{
    NodeId,
    access::{KeyTag, PublicKey},
    handshake,
};
use std::{collections::BTreeSet, time::Duration};

/// One configured broker address. Shard placement never enters the SDK table.
#[derive(Clone, Debug)]
pub struct BrokerAddress {
    /// Persistent broker identity, independently trusted or authenticated.
    pub node: NodeId,
    /// Shared native PEER endpoint.
    pub endpoint: Endpoint,
    /// Independent APPEND and replay data endpoint.
    pub data_endpoint: Endpoint,
    /// Reader PUB endpoint to use for this broker instead of the one topic
    /// metadata names: the broker's local endpoint, for a client on its
    /// host. With it, `endpoint` may differ from the metadata's too.
    pub reader_endpoint: Option<Endpoint>,
    /// The key this broker has to prove on every endpoint. A deployment has
    /// one for each broker, or for none.
    pub public_key: Option<PublicKey>,
}

/// Fixed shared-link and control-resource bounds for one SDK owner.
///
/// The limits belong together, and [`Self::validate`] refuses a combination
/// that cannot work. `client::Config::new` of the `ozzy` crate sizes them from
/// a few numbers. To do it by hand, set `parameters`, `requests`, and
/// `brokers` first, then
///
/// - `control_bytes` with [`Self::control_reservation_bytes`],
/// - `routing_bytes` with [`TopicRoutes::reservation_bytes`] of each topic,
/// - `append` with `SharedTopicWriterConfig::link_reservation`,
/// - `reader` with [`ReaderLinkLimits::reservation_bytes`].
///
/// [`TopicRoutes::reservation_bytes`]: super::TopicRoutes::reservation_bytes
#[derive(Clone, Debug)]
pub struct BrokerLinksConfig {
    /// SDK process identity used across its broker connections. With `key`
    /// it is a node ID of that key ([`PublicKey::fresh_node_id`]).
    pub local: NodeId,
    /// What this client proves itself with, and encrypts its connections.
    /// Brokers with a `public_key` need it, and others refuse it.
    pub key: Option<SecretKey>,
    /// One or three brokers, each exactly once.
    pub brokers: Vec<BrokerAddress>,
    /// Shared negotiation profile for writer and reader commands.
    pub parameters: handshake::Parameters,
    /// Aggregate control-frame slots, including unread raw reply aliases.
    /// Decoded reader/processing completions use their owner reservation instead.
    /// At least one per broker, which share them evenly, and at most 4096. A
    /// request without a free slot waits for one.
    pub requests: usize,
    /// Aggregate control storage, including unused slots and encoding scratch.
    pub control_bytes: usize,
    /// Aggregate cached topic identity, watch registrations, and hints. Zero
    /// disables routing watches. Idle cached interests stay bounded here.
    pub routing_bytes: usize,
    /// Aggregate APPEND transport capacity across logical writers and brokers.
    /// Absent for control-only owners. Writer intake has separate bounds.
    pub append: Option<AppendLinkLimits>,
    /// Bounded shared reader inboxes. Absent for writer-only owners.
    pub reader: Option<ReaderLinkLimits>,
    /// Most partitions this client may use, over all its topics: 1 to 65,536.
    /// A topic that exceeds them, or gets more later, fails with
    /// [`BrokerLinkError::Partitions`].
    pub maximum_partitions: usize,
    /// How long a topic lookup or another control request may take, including
    /// link negotiation and waiting for local control admission. At most 24
    /// hours. Waits for records, room, and confirmations have no timeout.
    pub request_timeout: Duration,
    /// Retry interval of link negotiation and reader control while a broker
    /// is unavailable or asks to try later. At most `request_timeout`.
    pub retry_interval: Duration,
    /// Production monotonic clock or an injected deterministic clock.
    pub clock: SdkClock,
}

impl BrokerLinksConfig {
    /// Storage for every declared control slot and each broker's receive and
    /// encoding scratch. This includes unused capacity. Arithmetic overflow
    /// returns `None`; it does not validate identities or negotiation settings.
    pub fn control_reservation_bytes(&self) -> Option<usize> {
        let (scratch, slot) = control_sizes(self)?;
        self.requests.checked_mul(slot)?.checked_add(scratch)
    }

    /// Validate fixed admission and negotiation without starting an SDK owner
    /// or creating sockets. Smaller byte budgets may admit fewer request slots.
    pub fn validate(&self) -> Result<(), BrokerLinkError> {
        validate(self).map(|_| ())
    }

    /// Whether either both sides prove a key, or neither. A client never
    /// falls back to an open connection.
    fn keys_match(&self) -> bool {
        let mut brokers = self.brokers.iter().map(|broker| broker.public_key);
        match &self.key {
            Some(key) => {
                key.public().tag() == KeyTag::of(self.local) && brokers.all(|key| key.is_some())
            }
            None => brokers.all(|key| key.is_none()),
        }
    }

    /// A fresh node ID for another owner of this client.
    pub(super) fn fresh_local(&self) -> NodeId {
        let key = self.key.as_ref().map(SecretKey::public);
        key.map_or_else(NodeId::new, |key| key.fresh_node_id())
    }

    /// `options` for a socket that connects to `broker`.
    pub(super) fn secured(&self, options: Options, broker: &BrokerAddress) -> Options {
        match (&self.key, &broker.public_key) {
            (Some(key), Some(server)) => key.client(options, server),
            _ => options,
        }
    }
}

pub(super) fn validate(config: &BrokerLinksConfig) -> Result<usize, BrokerLinkError> {
    config.parameters.validate()?;
    if let Some(append) = config.append {
        append.validate()?;
        if config.parameters.capabilities & handshake::OWNER_STREAM == 0
            || config.parameters.roles & handshake::PRODUCER == 0
        {
            return Err(BrokerLinkError::Configuration);
        }
    }
    let metadata = config.parameters.receive.envelope.max_metadata_bytes;
    let (scratch, slot_bytes) = control_sizes(config).ok_or(BrokerLinkError::Configuration)?;
    let slots = config
        .requests
        .min(config.control_bytes.saturating_sub(scratch) / slot_bytes);
    let mut unique = BTreeSet::new();
    if config.local.as_bytes() == &[0; 16]
        || !matches!(config.brokers.len(), 1 | 3)
        || config.requests > 4096
        || slots < config.brokers.len()
        || !(90..=65536).contains(&metadata)
        || !(1..=65536).contains(&config.maximum_partitions)
        || config.request_timeout.is_zero()
        || config.request_timeout > Duration::from_hours(24)
        || config.retry_interval.is_zero()
        || config.retry_interval > config.request_timeout
        || config.parameters.roles == 0
        || config.parameters.roles & !(handshake::PRODUCER | handshake::CONSUMER) != 0
        || config.brokers.iter().any(|broker| {
            broker.node == config.local
                || broker.node.as_bytes() == &[0; 16]
                || !unique.insert(broker.node)
                || !supported(&broker.endpoint)
                || broker.data_endpoint == broker.endpoint
                || !supported(&broker.data_endpoint)
                || broker.reader_endpoint.as_ref().is_some_and(|reader| {
                    !supported(reader)
                        || reader == &broker.endpoint
                        || reader == &broker.data_endpoint
                })
        })
    {
        return Err(BrokerLinkError::Configuration);
    }
    if !config.keys_match() {
        return Err(BrokerLinkError::Key);
    }
    readers::Admission::capacity(config)?;
    Ok(slots)
}

fn supported(endpoint: &Endpoint) -> bool {
    match endpoint {
        Endpoint::Tcp { .. } | Endpoint::Ipc(_) | Endpoint::Inproc { .. } => true,
        #[cfg(feature = "lz4-transport")]
        Endpoint::Lz4Tcp { .. } => true,
        #[cfg(feature = "zstd-transport")]
        Endpoint::ZstdTcp { .. } => true,
        _ => false,
    }
}

fn control_sizes(config: &BrokerLinksConfig) -> Option<(usize, usize)> {
    let envelope = config.parameters.receive.envelope;
    let scratch = envelope
        .max_metadata_bytes
        .checked_add(envelope.max_payload_bytes)?
        .checked_mul(4)?
        .checked_add(8192)?
        .checked_mul(config.brokers.len())?;
    let slot = envelope
        .max_metadata_bytes
        .checked_mul(2)?
        .checked_add(envelope.max_payload_bytes)?
        .checked_add(8192)?;
    Some((scratch, slot))
}
