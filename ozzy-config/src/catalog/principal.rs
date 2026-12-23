//! A principal in TOML. Reading one checks it.

use ozzy_proto::access::{AccessError, Principal};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
use std::str::FromStr;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    name: String,
    keys: Vec<String>,
    read: Vec<String>,
    write: Vec<String>,
    manage: Vec<String>,
    observe: bool,
}

pub(super) fn serialize<S: Serializer>(principal: &Principal, to: S) -> Result<S::Ok, S::Error> {
    fn texts(items: &[impl ToString]) -> Vec<String> {
        items.iter().map(ToString::to_string).collect()
    }
    let stored = Stored {
        name: principal.name.clone(),
        keys: texts(&principal.keys),
        read: texts(&principal.read),
        write: texts(&principal.write),
        manage: texts(&principal.manage),
        observe: principal.observe,
    };
    stored.serialize(to)
}

pub(super) fn deserialize<'de, D: Deserializer<'de>>(from: D) -> Result<Principal, D::Error> {
    parse(Stored::deserialize(from)?).map_err(D::Error::custom)
}

fn parse(stored: Stored) -> Result<Principal, AccessError> {
    fn items<T: FromStr<Err = AccessError>>(texts: &[String]) -> Result<Vec<T>, AccessError> {
        texts.iter().map(|text| text.parse()).collect()
    }
    let principal = Principal {
        keys: items(&stored.keys)?,
        read: items(&stored.read)?,
        write: items(&stored.write)?,
        manage: items(&stored.manage)?,
        observe: stored.observe,
        name: stored.name,
    };
    principal.check()?;
    Ok(principal)
}
