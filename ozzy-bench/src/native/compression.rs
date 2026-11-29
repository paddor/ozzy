//! APPEND compressor selected for the native writer and recorded in result rows.

use std::{fmt, str::FromStr};

/// Writer compression for a benchmark case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PayloadCompression {
    /// Try whole-batch LZ4 when eligible.
    Adaptive,
    /// Disable writer compression.
    Off,
    /// Try a dictionary-free Zstd frame at this fixed level.
    Zstd(i32),
}

impl PayloadCompression {
    /// Stable comparison row label, including the Zstd level.
    pub fn label(self) -> String {
        match self {
            Self::Adaptive => "adaptive-lz4".into(),
            Self::Off => "none".into(),
            Self::Zstd(_) => self.to_string(),
        }
    }
}

impl fmt::Display for PayloadCompression {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Adaptive => f.write_str("adaptive"),
            Self::Off => f.write_str("off"),
            Self::Zstd(level) => write!(f, "zstd:{level}"),
        }
    }
}

impl FromStr for PayloadCompression {
    type Err = &'static str;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "adaptive" => Ok(Self::Adaptive),
            "off" => Ok(Self::Off),
            _ => s
                .strip_prefix("zstd:")
                .and_then(|level| level.parse::<i32>().ok())
                .filter(|level| (-7..=4).contains(level))
                .map(Self::Zstd)
                .ok_or("expected adaptive, off, or zstd:<level> from -7 through 4"),
        }
    }
}
