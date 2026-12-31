//! The gateways' own topics as the deployment TOML declares them, and the rules
//! they must meet.

use ozzy_config::Topic;

/// Segments the topic keeps per partition at least, so that one deletion
/// takes a small share of what is kept.
pub const SEGMENTS: u64 = 8;

/// What the gateway needs to know of such a topic's declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Declared {
    /// Partitions: each is coordinated by the gateway beside its leader.
    pub partitions: u32,
    /// Bytes of one segment.
    pub segment_bytes: u64,
    /// Retention by age, which the topic must not have.
    pub max_age_secs: Option<u64>,
    /// Retention by bytes per partition.
    pub max_bytes: Option<u64>,
    /// Whether records may be delayed.
    pub delayed: bool,
}

impl From<&Topic> for Declared {
    fn from(topic: &Topic) -> Self {
        Self {
            partitions: topic.partitions,
            segment_bytes: topic.segment_bytes,
            max_age_secs: topic.retention.max_age_secs,
            max_bytes: topic.retention.max_bytes,
            delayed: topic.delay.is_some(),
        }
    }
}

impl Declared {
    /// Check the rules for topic `name`: retention by bytes only, over at least
    /// [`SEGMENTS`] segments, and no delay. Retention by age would delete
    /// the offsets of a group that is idle, or of every group while the
    /// gateways are down; without retention the partitions fill.
    pub fn check(&self, name: &str) -> Result<(), String> {
        if self.max_age_secs.is_some() {
            return Err(format!(
                "topic {name} must not set retention max_age_secs: it would delete what idle clients left"
            ));
        }
        let Some(bytes) = self.max_bytes else {
            return Err(format!("topic {name} needs retention max_bytes"));
        };
        if bytes < SEGMENTS.saturating_mul(self.segment_bytes) {
            return Err(format!(
                "topic {name} retention max_bytes must cover at least {SEGMENTS} segments"
            ));
        }
        if self.delayed {
            return Err(format!("topic {name} must not delay records"));
        }
        if self.partitions == 0 {
            return Err(format!("topic {name} needs partitions"));
        }
        Ok(())
    }
}
