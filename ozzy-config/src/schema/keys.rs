//! Public keys in TOML, as Z85 text.

use ozzy_proto::access::PublicKey;
use serde::{Deserialize, Deserializer, de::Error};

pub(super) fn list<'de, D: Deserializer<'de>>(from: D) -> Result<Vec<PublicKey>, D::Error> {
    let keys = Vec::<String>::deserialize(from)?;
    keys.iter()
        .map(|key| key.parse().map_err(D::Error::custom))
        .collect()
}

pub(super) fn optional<'de, D: Deserializer<'de>>(from: D) -> Result<Option<PublicKey>, D::Error> {
    let key = String::deserialize(from)?;
    key.parse().map(Some).map_err(D::Error::custom)
}
