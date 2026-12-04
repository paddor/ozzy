use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

/// A shard's read window: memory for written operations kept for readers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ReadBytes {
    /// `"auto"`: a sixteenth of host memory split evenly across the
    /// broker's shards, at least 64 MiB each. A NUMA-placed shard also stays
    /// within the room its memory pool has left.
    #[default]
    Auto,
    /// A fixed byte count.
    Bytes(u64),
}

impl ReadBytes {
    /// The fixed byte count, zero when automatic.
    pub const fn fixed(self) -> u64 {
        match self {
            Self::Auto => 0,
            Self::Bytes(bytes) => bytes,
        }
    }
}

impl<'de> Deserialize<'de> for ReadBytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Bytes(u64),
            Word(String),
        }
        match Raw::deserialize(deserializer)? {
            Raw::Bytes(bytes) => Ok(Self::Bytes(bytes)),
            Raw::Word(word) if word == "auto" => Ok(Self::Auto),
            Raw::Word(_) => Err(D::Error::custom(
                "read_bytes must be a byte count or \"auto\"",
            )),
        }
    }
}

impl Serialize for ReadBytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Auto => serializer.serialize_str("auto"),
            Self::Bytes(bytes) => serializer.serialize_u64(*bytes),
        }
    }
}
