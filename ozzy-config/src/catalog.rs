use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{ConfigError, RecordedTopic, invalid};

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

/// One record of the catalog topic: a topic operation every broker applies
/// in offset order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogEntry {
    /// Create a topic.
    Create {
        /// The topic as its partition 0 records it.
        topic: RecordedTopic,
        /// Bytes per segment file, or the class's `segment_bytes`.
        segment_bytes: Option<u64>,
    },
    /// Delete the topic with this ID.
    Delete(Uuid),
}

/// The entry as TOML holds it: exactly one of the two tables.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    delete: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    segment_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    create: Option<RecordedTopic>,
}

impl CatalogEntry {
    /// Encode a checksummed entry.
    pub fn encode(&self) -> Result<String, ConfigError> {
        let stored = match self {
            Self::Create {
                topic,
                segment_bytes,
            } => Stored {
                delete: None,
                segment_bytes: *segment_bytes,
                create: Some(topic.clone()),
            },
            Self::Delete(id) => Stored {
                delete: Some(*id),
                segment_bytes: None,
                create: None,
            },
        };
        crate::record::encode("catalog", &stored)
    }

    /// Check integrity and parse an entry.
    pub fn decode(input: &str) -> Result<Self, ConfigError> {
        let stored: Stored = crate::record::decode("catalog", input)?;
        match (stored.create, stored.delete, stored.segment_bytes) {
            (Some(topic), None, segment_bytes) => Ok(Self::Create {
                topic,
                segment_bytes,
            }),
            (None, Some(id), None) => Ok(Self::Delete(id)),
            _ => Err(invalid("catalog", "entry must create or delete one topic")),
        }
    }
}
