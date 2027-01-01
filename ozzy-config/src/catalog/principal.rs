//! A principal in TOML. Reading one checks it.

use ozzy_proto::access::{AccessError, Principal};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};
use std::str::FromStr;

/// A principal as the catalog has it, with each key, pattern, and the password
/// verifier in its text form.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    name: String,
    keys: Vec<String>,
    read: Vec<String>,
    write: Vec<String>,
    manage: Vec<String>,
    groups: Vec<String>,
    observe: bool,
    gateway: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    password: Option<String>,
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
        groups: texts(&principal.groups),
        observe: principal.observe,
        gateway: principal.gateway,
        password: principal.password.as_ref().map(ToString::to_string),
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
        groups: items(&stored.groups)?,
        observe: stored.observe,
        gateway: stored.gateway,
        password: stored
            .password
            .map(|text| text.parse().map(Box::new))
            .transpose()?,
        name: stored.name,
    };
    principal.check()?;
    Ok(principal)
}
