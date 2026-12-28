use serde::Deserialize;

/// One class for every topic created at run time. Such a topic has its own
/// partition count, retention, deduplication and delay; the class fixes
/// what the broker sizes at start. Omitted refuses every such topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicClass {
    /// Topics created at run time that one broker may hold at once.
    pub max_topics: usize,
    /// Partitions of such topics that one broker may hold at once.
    pub max_partitions: usize,
    /// Physical bytes per segment file of a topic that names no size of
    /// its own.
    #[serde(default = "default_segment_bytes")]
    pub segment_bytes: u64,
    /// Maximum canonical append body of every such topic.
    #[serde(default = "default_append_bytes")]
    pub max_append_bytes: u64,
    /// Deduplication of every topic a Kafka client creates through the
    /// gateway. Kafka has no config for it, so the class sets it; other
    /// creators name their own. Omitted, such a topic stores every retry.
    pub deduplication: Option<super::TopicDeduplication>,
}

impl TopicClass {
    /// The sizes of a topic of this class that names none.
    pub const fn sizes(&self) -> crate::LogSizes {
        crate::LogSizes {
            segment_bytes: self.segment_bytes,
            max_append_bytes: self.max_append_bytes,
        }
    }

    /// Whether a topic of this class may have segments of `bytes`: at
    /// least 1 MiB, aligned to 4 KiB, and twice the class's append bound.
    pub const fn segment_fits(&self, bytes: u64) -> bool {
        super::segment_fits(bytes, self.max_append_bytes)
    }
}

const fn default_segment_bytes() -> u64 {
    64 * 1024 * 1024
}

const fn default_append_bytes() -> u64 {
    1024 * 1024
}
