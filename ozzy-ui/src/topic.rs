//! What a topic created here gets, and what it can still be given later.

use crate::units;
use ozzy_proto::{
    TopicId,
    admin::{Request, TopicPolicy},
};
use std::fmt;

/// Deduplication identities and index bytes per partition, and held scheduled
/// records per partition: what a topic gets that asks only for the feature.
const DEDUP_ENTRIES: u64 = 200_000;
const DEDUP_BYTES: u64 = 256 << 20;
const DELAY_ENTRIES: u64 = 100_000;

/// The limits an operator chooses. Zero leaves a limit or a feature off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "terminal", derive(clap::Args))]
pub(crate) struct Limits {
    /// Delete records older than this, for example `7d`.
    #[cfg_attr(
        feature = "terminal",
        arg(long = "retention-age", value_name = "AGE", value_parser = crate::units::age,
            default_value = "0", hide_default_value = true)
    )]
    pub(crate) retention_age_secs: u64,
    /// Delete the oldest records of a partition beyond this, for example
    /// `50GiB`.
    #[cfg_attr(
        feature = "terminal",
        arg(long = "retention-bytes", value_name = "SIZE", value_parser = crate::units::size,
            default_value = "0", hide_default_value = true)
    )]
    pub(crate) retention_bytes: u64,
    /// Refuse a message ID seen within this time.
    #[cfg_attr(
        feature = "terminal",
        arg(long = "dedup-window", value_name = "AGE", value_parser = crate::units::age,
            default_value = "0", hide_default_value = true)
    )]
    pub(crate) dedup_window_secs: u64,
    /// Allow records to be scheduled this far ahead.
    #[cfg_attr(
        feature = "terminal",
        arg(long = "max-delay", value_name = "AGE", value_parser = crate::units::age,
            default_value = "0", hide_default_value = true)
    )]
    pub(crate) max_delay_secs: u64,
}

impl Limits {
    pub(crate) const fn policy(self) -> TopicPolicy {
        let window = self.dedup_window_secs.saturating_mul(1000);
        let delay = self.max_delay_secs;
        TopicPolicy {
            retention_age_secs: self.retention_age_secs,
            retention_bytes: self.retention_bytes,
            dedup_window_millis: window,
            dedup_entries: if window == 0 { 0 } else { DEDUP_ENTRIES },
            dedup_bytes: if window == 0 { 0 } else { DEDUP_BYTES },
            delay_secs: delay,
            delay_entries: if delay == 0 { 0 } else { DELAY_ENTRIES },
        }
    }
}

/// How long a topic keeps its records. Zero is no limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Retention {
    pub(crate) age_secs: u64,
    pub(crate) bytes: u64,
}

impl Retention {
    pub(crate) const fn of(policy: &TopicPolicy) -> Self {
        Self {
            age_secs: policy.retention_age_secs,
            bytes: policy.retention_bytes,
        }
    }

    pub(crate) const fn request(self, topic: TopicId) -> Request {
        Request::SetRetention {
            topic,
            age_secs: self.age_secs,
            bytes: self.bytes,
        }
    }

    /// Whether records that `self` keeps may go under `new`.
    pub(crate) const fn drops_under(self, new: Self) -> bool {
        const fn less(old: u64, new: u64) -> bool {
            new != 0 && (old == 0 || new < old)
        }
        less(self.age_secs, new.age_secs) || less(self.bytes, new.bytes)
    }
}

impl fmt::Display for Retention {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let limits = [
            (self.age_secs, units::show_age(self.age_secs)),
            (self.bytes, units::show_size(self.bytes)),
        ];
        let set = limits.into_iter().filter(|(limit, _)| *limit != 0);
        let set: Vec<_> = set.map(|(_, shown)| shown).collect();
        match set.as_slice() {
            [] => f.write_str("everything"),
            set => write!(f, "at most {}", set.join(" and ")),
        }
    }
}
