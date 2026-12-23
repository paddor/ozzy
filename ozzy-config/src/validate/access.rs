//! Keys of brokers and administrators: all brokers have one or none does,
//! and nobody shares a key.

use ozzy_proto::access::{MAX_KEYS, Policy, Subject};
use ozzy_proto::directory::EndpointScheme;

use super::{require, safe_name};
use crate::{Broker, ConfigError, Deployment, TopicClass, invalid};

impl Deployment {
    /// Whether everybody proves who they are with a key. Otherwise the
    /// network is trusted, and every peer may do everything.
    pub fn authenticated(&self) -> bool {
        self.brokers.values().any(keyed)
    }

    /// The keys this document names and what their holders may do. `None`
    /// for a deployment that trusts its network.
    pub fn configured_policy(&self) -> Result<Option<Policy>, ConfigError> {
        if !self.authenticated() {
            return Ok(None);
        }
        let brokers = self.brokers.iter().map(|(name, broker)| {
            let keys = broker.public_key.into_iter().collect();
            (Subject::Broker(name.clone()), keys)
        });
        let admins = self.admins.iter();
        let admins = admins.map(|(name, admin)| (Subject::Admin(name.clone()), admin.keys.clone()));
        Policy::configured(brokers.chain(admins))
            .map(Some)
            .map_err(|error| invalid("public_key", error.to_string()))
    }
}

impl Deployment {
    /// The class of the topics the catalog orders. A deployment with keys
    /// keeps its principals there, so it has a catalog without
    /// `[runtime_topics]` too: one with no room for topics, whose sizes
    /// fit every configured topic.
    pub fn catalog_class(&self) -> Option<TopicClass> {
        let keys_alone = || {
            let appends = self.topics.values().map(|topic| topic.max_append_bytes);
            let max_append_bytes = appends.min()?;
            let segment_bytes = max_append_bytes.saturating_mul(2).max(1 << 20);
            Some(TopicClass {
                max_topics: 0,
                max_partitions: 0,
                segment_bytes: segment_bytes.checked_next_multiple_of(4096)?,
                max_append_bytes,
                deduplication: None,
            })
        };
        self.runtime_topics
            .or_else(|| self.authenticated().then(keys_alone).flatten())
    }
}

pub(super) fn validate(config: &Deployment) -> Result<(), ConfigError> {
    if !config.authenticated() {
        return require(
            config.admins.is_empty(),
            "admins",
            "admins need a public_key on every broker",
        );
    }
    require(
        config.brokers.values().all(keyed),
        "brokers",
        "every broker has a public_key, or none does",
    )?;
    for (name, admin) in &config.admins {
        safe_name(name, "admins")?;
        require(
            (1..=MAX_KEYS).contains(&admin.keys.len()),
            &format!("admins.{name}.keys"),
            "an admin has 1 to 8 keys",
        )?;
    }
    config.configured_policy()?;
    // The size of a compressed frame tells what its encryption hides. A
    // deployment compresses all of its transports or none.
    let compressed = |broker: &Broker| {
        EndpointScheme::parse(&broker.endpoints.peer).is_some_and(|(scheme, _)| scheme.compressed())
    };
    require(
        !config.brokers.values().any(compressed),
        "brokers",
        "brokers with keys cannot use compressed endpoints",
    )
}

fn keyed(broker: &Broker) -> bool {
    broker.public_key.is_some()
}
