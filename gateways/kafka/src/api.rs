//! The APIs this gateway answers: their keys and versions, the request
//! header, response framing, and `ApiVersions` itself.

use crate::wire::{Malformed, Reader, Writer};

/// Kafka error codes the gateway sends.
pub mod error {
    /// No error.
    pub const NONE: i16 = 0;
    /// The offset is past the partition's end or before what it keeps.
    pub const OFFSET_OUT_OF_RANGE: i16 = 1;
    /// The topic or partition does not exist.
    pub const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
    /// The gateway failed in a way no other code names.
    pub const UNKNOWN_SERVER_ERROR: i16 = -1;
    /// A record batch failed its checks.
    pub const CORRUPT_MESSAGE: i16 = 2;
    /// No leader is known right now. Clients ask again.
    pub const LEADER_NOT_AVAILABLE: i16 = 5;
    /// The brokers did not confirm in time. The outcome is unknown.
    pub const REQUEST_TIMED_OUT: i16 = 7;
    /// This gateway's broker does not lead the partition. Clients ask
    /// Metadata again.
    pub const NOT_LEADER_OR_FOLLOWER: i16 = 6;
    /// A record is larger than the topic takes.
    pub const MESSAGE_TOO_LARGE: i16 = 10;
    /// The name cannot be a topic's.
    pub const INVALID_TOPIC_EXCEPTION: i16 = 17;
    /// `acks` is not -1, 0, or 1.
    pub const INVALID_REQUIRED_ACKS: i16 = 21;
    /// The request's version is outside the advertised range.
    pub const UNSUPPORTED_VERSION: i16 = 35;
    /// A partition's records are not one batch with a record in it.
    pub const INVALID_RECORD: i16 = 87;
    /// The gateway has no transactions.
    pub const TRANSACTIONAL_ID_AUTHORIZATION_FAILED: i16 = 53;
}

/// One API the gateway answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Api {
    /// Append record batches.
    Produce,
    /// Read record batches.
    Fetch,
    /// A partition's offset for a time, or its first or end offset.
    ListOffsets,
    /// Brokers, topics, and partition leaders.
    Metadata,
    /// The APIs and versions this gateway answers.
    ApiVersions,
    /// An ID for an idempotent producer.
    InitProducerId,
}

impl Api {
    /// Every API, by ascending key.
    pub const ALL: [Self; 6] = [
        Self::Produce,
        Self::Fetch,
        Self::ListOffsets,
        Self::Metadata,
        Self::ApiVersions,
        Self::InitProducerId,
    ];

    /// Kafka's key of the API.
    pub const fn key(self) -> i16 {
        match self {
            Self::Produce => 0,
            Self::Fetch => 1,
            Self::ListOffsets => 2,
            Self::Metadata => 3,
            Self::ApiVersions => 18,
            Self::InitProducerId => 22,
        }
    }

    /// The first and last version the gateway answers. A version is listed
    /// once a test covers it.
    pub const fn versions(self) -> (i16, i16) {
        match self {
            Self::Produce => (3, 9),
            Self::Fetch => (4, 12),
            Self::ListOffsets => (1, 6),
            Self::Metadata => (4, 9),
            Self::ApiVersions => (0, 3),
            Self::InitProducerId => (0, 4),
        }
    }

    /// The first version with compact lengths and tagged fields.
    const fn flexible_from(self) -> i16 {
        match self {
            Self::Produce | Self::Metadata => 9,
            Self::Fetch => 12,
            Self::ListOffsets => 6,
            Self::ApiVersions => 3,
            Self::InitProducerId => 2,
        }
    }

    /// The API of `key`, if the gateway answers it.
    pub fn of(key: i16) -> Option<Self> {
        Self::ALL.into_iter().find(|api| api.key() == key)
    }

    /// Whether the gateway answers `version` of the API.
    pub const fn supports(self, version: i16) -> bool {
        let (first, last) = self.versions();
        first <= version && version <= last
    }

    /// Whether `version` of the API uses compact lengths and tagged fields.
    pub const fn flexible(self, version: i16) -> bool {
        version >= self.flexible_from()
    }
}

/// Why a request gets no ordinary answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refused {
    /// An unknown API, a version outside the advertised range, or bytes
    /// that are not the request they claim to be. Without the request's
    /// layout there is no answer to give: the connection closes.
    Close,
    /// An `ApiVersions` request of an unknown version. Its layout is unknown
    /// too, but every client can read the version 0 answer that tells it
    /// which versions to use.
    Versions {
        /// The request's correlation ID.
        correlation: i32,
    },
}

impl From<Malformed> for Refused {
    fn from(_: Malformed) -> Self {
        Self::Close
    }
}

/// What every request starts with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header<'a> {
    /// The API asked for, in a version the gateway answers.
    pub api: Api,
    /// The version of the request and of its answer.
    pub version: i16,
    /// Echoed in the answer.
    pub correlation: i32,
    /// The client's name for itself.
    pub client: Option<&'a str>,
}

impl<'a> Header<'a> {
    /// Read a request's header. The reader is left at the request's body.
    pub fn read(reader: &mut Reader<'a>) -> Result<Self, Refused> {
        let (key, version, correlation) = (reader.i16()?, reader.i16()?, reader.i32()?);
        let api = Api::of(key).ok_or(Refused::Close)?;
        if !api.supports(version) {
            return Err(match api {
                Api::ApiVersions => Refused::Versions { correlation },
                _ => Refused::Close,
            });
        }
        // The client ID keeps its 16-bit length in every header version.
        let client = reader.nullable_string(false)?;
        if api.flexible(version) {
            reader.tags()?;
        }
        Ok(Self {
            api,
            version,
            correlation,
            client,
        })
    }

    /// Whether the answer's header ends with tagged fields. `ApiVersions`
    /// answers never do, so a client can read one before it knows the
    /// gateway's versions.
    pub const fn tagged_answer(&self) -> bool {
        self.api.flexible(self.version) && !matches!(self.api, Api::ApiVersions)
    }
}

/// Start an answer in `out`: room for its size, then the response header.
/// [`seal`] completes it.
pub fn begin(out: &mut Vec<u8>, correlation: i32, tagged: bool) -> Writer<'_> {
    out.clear();
    let mut writer = Writer::new(out);
    writer.i32(0);
    writer.i32(correlation);
    writer.tags(tagged);
    writer
}

/// Write the size of the answer started with [`begin`] in front of it.
pub fn seal(out: &mut [u8]) {
    let size = (out.len().saturating_sub(4)) as u32;
    if let Some(prefix) = out.first_chunk_mut::<4>() {
        *prefix = size.to_be_bytes();
    }
}

/// Read the body of an `ApiVersions` request. Nothing in it changes the
/// answer.
pub fn read_versions(reader: &mut Reader<'_>, version: i16) -> Result<(), Malformed> {
    if Api::ApiVersions.flexible(version) {
        let _software_name = reader.string(true)?;
        let _software_version = reader.string(true)?;
        reader.tags()?;
    }
    Ok(())
}

/// Write the body of an `ApiVersions` answer.
pub fn write_versions(writer: &mut Writer<'_>, version: i16, error: i16) {
    let flexible = Api::ApiVersions.flexible(version);
    writer.i16(error);
    writer.count(Some(Api::ALL.len()), flexible);
    for api in Api::ALL {
        let (first, last) = api.versions();
        writer.i16(api.key());
        writer.i16(first);
        writer.i16(last);
        writer.tags(flexible);
    }
    if version >= 1 {
        // Throttle time: the gateway never throttles.
        writer.i32(0);
    }
    writer.tags(flexible);
}

#[cfg(test)]
pub(crate) mod tests;
