use serde::Deserialize;

/// One class for every log created at run time. Such a log has one
/// partition, one writer, and no retention policy, deduplication or delay
/// of its own. The class is fixed while any of its logs exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LogClass {
    /// Physical bytes per segment file of a log that names no size of its
    /// own.
    #[serde(default = "default_log_segment_bytes")]
    pub segment_bytes: u64,
    /// Maximum canonical append body.
    #[serde(default = "default_log_append_bytes")]
    pub max_append_bytes: u64,
    /// Logs one broker may hold at once.
    pub max_logs: usize,
}

impl LogClass {
    /// The sizes of a log of this class that names none.
    pub const fn sizes(&self) -> crate::LogSizes {
        crate::LogSizes {
            segment_bytes: self.segment_bytes,
            max_append_bytes: self.max_append_bytes,
        }
    }

    /// Whether a log of this class may have segments of `bytes`: at least
    /// 1 MiB, aligned to 4 KiB, and twice the class's append bound.
    pub const fn segment_fits(&self, bytes: u64) -> bool {
        super::segment_fits(bytes, self.max_append_bytes)
    }
}

const fn default_log_segment_bytes() -> u64 {
    2 * 1024 * 1024
}

const fn default_log_append_bytes() -> u64 {
    1024 * 1024
}
