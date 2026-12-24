//! How much of a topic is kept, and changes of that.

use serde::{Deserialize, Serialize};

/// Optional age and stored segment capacity targets. Either limit expires the
/// oldest sealed prefix; omitted limits keep history indefinitely.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TopicRetention {
    /// Positive age in seconds, using broker append timestamps.
    pub max_age_secs: Option<u64>,
    /// Positive selected segment capacities, including the active segment.
    pub max_bytes: Option<u64>,
}

/// Other retention targets for a topic. One that is left out stays as it is,
/// and zero takes a target away.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionChange {
    /// Age in seconds, or 0 for no limit.
    pub max_age_secs: Option<u64>,
    /// Stored bytes of a partition, or 0 for no limit.
    pub max_bytes: Option<u64>,
}

impl RetentionChange {
    /// What a topic with the targets `now` has after this change.
    pub fn of(self, now: TopicRetention) -> TopicRetention {
        let target = |new: Option<u64>, now| new.map_or(now, |new| (new != 0).then_some(new));
        TopicRetention {
            max_age_secs: target(self.max_age_secs, now.max_age_secs),
            max_bytes: target(self.max_bytes, now.max_bytes),
        }
    }
}

impl From<TopicRetention> for RetentionChange {
    /// The change that ends with exactly these targets.
    fn from(targets: TopicRetention) -> Self {
        Self {
            max_age_secs: Some(targets.max_age_secs.unwrap_or(0)),
            max_bytes: Some(targets.max_bytes.unwrap_or(0)),
        }
    }
}
