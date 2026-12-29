//! Where a reader starts; adapters supply validated retained matches.

use ozzy_proto::{
    Offset,
    reader::{IdPolicy, Start},
};

/// History selectors never guess when an application ID is missing or ambiguous.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum SeekError {
    /// The ID may have expired or never existed; no retained match is available.
    #[error("record ID not found in retained history, earliest offset {earliest:?}")]
    NotFound {
        /// Earliest visible retained offset.
        earliest: Offset,
    },
    /// The default policy requires an explicit choice for repeated IDs.
    #[error("record ID is ambiguous: first {first:?}, last {last:?}")]
    Ambiguous {
        /// Oldest retained match.
        first: Offset,
        /// Newest retained match.
        last: Offset,
    },
}

/// Resolve `start` once, over the confirmed records from `floor` up to `end`.
/// `matched` is the first and the last of them that match a timestamp or an ID.
/// Later deliveries advance ordinary offsets, with no filter.
pub fn resolve(
    start: Start,
    floor: Offset,
    end: Offset,
    matched: Option<(Offset, Offset)>,
) -> Result<Offset, SeekError> {
    match start {
        Start::Earliest => Ok(floor),
        Start::Latest => Ok(end),
        Start::Offset(offset) => Ok(Offset::new(offset)),
        Start::Timestamp(_) => Ok(matched.map_or(end, |(first, _)| first)),
        Start::RecordId { policy, .. } => {
            let (first, last) = matched.ok_or(SeekError::NotFound { earliest: floor })?;
            match policy {
                IdPolicy::RequireUnique if first != last => {
                    Err(SeekError::Ambiguous { first, last })
                }
                IdPolicy::RequireUnique | IdPolicy::FirstRetained => Ok(first),
                IdPolicy::LastRetained => Ok(last),
            }
        }
    }
}
