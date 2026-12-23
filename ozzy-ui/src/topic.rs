//! What a topic created here gets.

use ozzy_proto::admin::TopicPolicy;

/// Deduplication identities and index bytes per partition, and held scheduled
/// records per partition: what a topic gets that asks only for the feature.
const DEDUP_ENTRIES: u64 = 200_000;
const DEDUP_BYTES: u64 = 256 << 20;
const DELAY_ENTRIES: u64 = 100_000;

/// The limits an operator chooses. Zero leaves a limit or a feature off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "terminal", derive(clap::Args))]
pub(crate) struct Limits {
    /// Delete records older than this many seconds.
    #[cfg_attr(
        feature = "terminal",
        arg(long, default_value_t = 0, hide_default_value = true)
    )]
    pub(crate) retention_age_secs: u64,
    /// Delete the oldest records of a partition beyond this many bytes.
    #[cfg_attr(
        feature = "terminal",
        arg(long, default_value_t = 0, hide_default_value = true)
    )]
    pub(crate) retention_bytes: u64,
    /// Refuse a message ID seen within this many seconds.
    #[cfg_attr(
        feature = "terminal",
        arg(long, default_value_t = 0, hide_default_value = true)
    )]
    pub(crate) dedup_window_secs: u64,
    /// Allow records to be scheduled this many seconds ahead.
    #[cfg_attr(
        feature = "terminal",
        arg(long, default_value_t = 0, hide_default_value = true)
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
