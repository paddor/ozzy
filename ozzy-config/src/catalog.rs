use ozzy_proto::access::Principal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod principal;

use crate::{ConfigError, RecordedTopic, RetentionChange};

/// The name of the topic that orders topic creation and deletion across
/// the brokers of a deployment. Every broker that may hold runtime topics
/// holds it. A leading underscore marks a name no deployment configures
/// and no client creates.
pub const CATALOG_TOPIC: &str = "__catalog";

/// Separates this ID from every other use of the hash.
const CATALOG_CONTEXT: &str = "ozzy-config 2026-12 catalog topic identity";

/// The topic ID of the catalog of deployment `cluster`. Every broker
/// computes the same one.
pub fn catalog_topic_id(cluster: Uuid) -> Uuid {
    let mut hasher = blake3::Hasher::new_derive_key(CATALOG_CONTEXT);
    hasher.update(cluster.as_bytes());
    crate::hashed_id(&hasher)
}

/// One record of the catalog topic: an operation every broker applies in
/// offset order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum CatalogEntry {
    /// Create a topic.
    Create {
        /// Bytes per segment file, or the class's `segment_bytes`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        segment_bytes: Option<u64>,
        /// Created while the deployment was a single broker. After its
        /// expansion that broker holds the topic, and the other two take
        /// their copies from it.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        single: bool,
        /// The topic as its partition 0 records it.
        topic: RecordedTopic,
    },
    /// Delete the topic with this ID.
    Delete(Uuid),
    /// Give a topic other retention targets. Those the entry leaves out stay
    /// as the entries before it made them.
    SetRetention {
        /// The topic's ID.
        topic: Uuid,
        /// What changes per partition.
        retention: RetentionChange,
    },
    /// Give a principal these keys and rights, in place of all it had.
    SetPrincipal {
        /// The offset of the entry that set it last, or `None` for a new
        /// one. The entry has no effect once another change came first.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        replaces: Option<u64>,
        /// The whole principal.
        #[serde(with = "principal")]
        principal: Principal,
    },
    /// Take a principal's keys and rights away.
    RemovePrincipal {
        /// The principal's name.
        name: String,
        /// The offset of the entry that set it last.
        replaces: u64,
    },
    /// Take every principal away, also those in entries nobody can read.
    ResetPrincipals {},
}

impl CatalogEntry {
    /// Encode a checksummed entry.
    pub fn encode(&self) -> Result<String, ConfigError> {
        crate::record::encode("catalog", self)
    }

    /// Check integrity and parse an entry.
    pub fn decode(input: &str) -> Result<Self, ConfigError> {
        crate::record::decode("catalog", input)
    }
}
