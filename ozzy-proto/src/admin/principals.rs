//! Principals of a deployment: the list, and the requests that set and
//! remove one.

use super::{count, list, read_text, text};
use crate::{
    access::{GroupPattern, Password, Principal, PublicKey, ScramKeys, TopicPattern},
    data::CodecError,
    layout::Reader,
};

/// One principal and the version a change of it names.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrincipalRow {
    /// The catalog offset of the entry that set it last.
    pub version: u64,
    /// Its keys and rights.
    pub principal: Principal,
}

pub(super) fn encode_principal(out: &mut Vec<u8>, principal: &Principal) -> Result<(), CodecError> {
    text(out, &principal.name)?;
    count(out, principal.keys.len())?;
    for key in &principal.keys {
        out.extend_from_slice(key.as_bytes());
    }
    for patterns in [&principal.read, &principal.write, &principal.manage] {
        count(out, patterns.len())?;
        for pattern in patterns {
            text(out, pattern.as_str())?;
        }
    }
    count(out, principal.groups.len())?;
    for pattern in &principal.groups {
        text(out, pattern.as_str())?;
    }
    out.push(u8::from(principal.observe));
    out.push(u8::from(principal.gateway));
    encode_password(out, principal.password.as_deref());
    Ok(())
}

fn encode_password(out: &mut Vec<u8>, password: Option<&Password>) {
    out.push(u8::from(password.is_some()));
    let Some(password) = password else {
        return;
    };
    out.extend_from_slice(&password.iterations.to_be_bytes());
    let (sha256, sha512) = (&password.sha256, &password.sha512);
    let parts: [&[u8]; 5] = [
        &password.salt,
        &sha256.stored,
        &sha256.server,
        &sha512.stored,
        &sha512.server,
    ];
    for part in parts {
        out.extend_from_slice(part);
    }
}

fn decode_password(reader: &mut Reader<'_>) -> Result<Option<Box<Password>>, CodecError> {
    if !flag(reader)? {
        return Ok(None);
    }
    Ok(Some(Box::new(Password {
        iterations: reader.u32()?,
        salt: reader.array()?,
        sha256: ScramKeys {
            stored: reader.array()?,
            server: reader.array()?,
        },
        sha512: ScramKeys {
            stored: reader.array()?,
            server: reader.array()?,
        },
    })))
}

fn flag(reader: &mut Reader<'_>) -> Result<bool, CodecError> {
    match reader.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(CodecError::Profile),
    }
}

/// Keys and patterns are well formed. The broker checks the rest and says
/// what is wrong.
pub(super) fn decode_principal(reader: &mut Reader<'_>) -> Result<Principal, CodecError> {
    fn patterns(reader: &mut Reader<'_>) -> Result<Vec<TopicPattern>, CodecError> {
        list(reader, |reader| {
            let pattern = read_text(reader)?;
            pattern.parse().map_err(|_| CodecError::Profile)
        })
    }
    Ok(Principal {
        name: read_text(reader)?,
        keys: list(reader, |reader| {
            PublicKey::from_bytes(reader.array()?).ok_or(CodecError::Profile)
        })?,
        read: patterns(reader)?,
        write: patterns(reader)?,
        manage: patterns(reader)?,
        groups: list(reader, |reader| {
            let pattern = read_text(reader)?;
            (pattern.parse::<GroupPattern>()).map_err(|_| CodecError::Profile)
        })?,
        observe: flag(reader)?,
        gateway: flag(reader)?,
        password: decode_password(reader)?,
    })
}

pub(super) fn encode_principals(
    out: &mut Vec<u8>,
    rows: &[PrincipalRow],
) -> Result<(), CodecError> {
    count(out, rows.len())?;
    for row in rows {
        out.extend_from_slice(&row.version.to_be_bytes());
        encode_principal(out, &row.principal)?;
    }
    Ok(())
}

pub(super) fn decode_principals(reader: &mut Reader<'_>) -> Result<Vec<PrincipalRow>, CodecError> {
    list(reader, |reader| {
        Ok(PrincipalRow {
            version: reader.u64()?,
            principal: decode_principal(reader)?,
        })
    })
}

/// The version a new principal replaces is absent.
pub(super) fn encode_version(out: &mut Vec<u8>, version: Option<u64>) {
    out.push(u8::from(version.is_some()));
    if let Some(version) = version {
        out.extend_from_slice(&version.to_be_bytes());
    }
}

pub(super) fn decode_version(reader: &mut Reader<'_>) -> Result<Option<u64>, CodecError> {
    Ok(if flag(reader)? {
        Some(reader.u64()?)
    } else {
        None
    })
}
