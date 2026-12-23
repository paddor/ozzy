//! `SaslHandshake` 1 and `SaslAuthenticate` 0 to 2: a client names a
//! mechanism, then both ends exchange its tokens. Version 0 of
//! `SaslHandshake` sends the tokens outside Kafka requests, which no current
//! client needs.

use crate::api::Api;
use crate::wire::{Malformed, Reader, Writer};

/// How a user proves its password.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mechanism {
    /// The password itself, which TLS hides.
    Plain,
    /// SCRAM-SHA-256.
    Sha256,
    /// SCRAM-SHA-512.
    Sha512,
}

impl Mechanism {
    /// Every mechanism, as clients are told of them.
    pub const ALL: [Self; 3] = [Self::Sha256, Self::Sha512, Self::Plain];

    /// Its registered name.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::Sha256 => "SCRAM-SHA-256",
            Self::Sha512 => "SCRAM-SHA-512",
        }
    }

    /// The mechanism called `name`.
    pub fn of(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|known| known.name() == name)
    }
}

/// Read the mechanism a `SaslHandshake` names.
pub fn read_handshake<'a>(reader: &mut Reader<'a>) -> Result<&'a str, Malformed> {
    reader.string(false)
}

/// Write a `SaslHandshake` answer: the code and every mechanism.
pub fn write_handshake(writer: &mut Writer<'_>, error: i16) {
    writer.i16(error);
    writer.count(Some(Mechanism::ALL.len()), false);
    for mechanism in Mechanism::ALL {
        writer.string(mechanism.name(), false);
    }
}

/// Read the token of a `SaslAuthenticate`.
pub fn read_token<'a>(reader: &mut Reader<'a>, version: i16) -> Result<&'a [u8], Malformed> {
    let flexible = Api::SaslAuthenticate.flexible(version);
    let token = reader.nullable_bytes(flexible)?.ok_or(Malformed)?;
    reader.tags(flexible)?;
    Ok(token)
}

/// Write a `SaslAuthenticate` answer: the code, why, and the token. A user
/// stays signed in for as long as its connection lasts.
pub fn write_token(
    writer: &mut Writer<'_>,
    version: i16,
    error: i16,
    message: Option<&str>,
    token: &[u8],
) {
    let flexible = Api::SaslAuthenticate.flexible(version);
    writer.i16(error);
    writer.nullable_string(message, flexible);
    writer.nullable_bytes(Some(token), flexible);
    if version >= 1 {
        writer.i64(0);
    }
    writer.tags(flexible);
}

/// The user and password of a PLAIN token (RFC 4616). Nobody acts for
/// another user.
pub fn plain(token: &[u8]) -> Option<(&str, &str)> {
    let mut parts = std::str::from_utf8(token).ok()?.split('\0');
    let (acts_for, user, password) = (parts.next()?, parts.next()?, parts.next()?);
    let one = parts.next().is_none() && (acts_for.is_empty() || acts_for == user);
    one.then_some((user, password))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_plain_token_names_one_user() {
        assert_eq!(plain(b"\0alice\0secret"), Some(("alice", "secret")));
        assert_eq!(plain(b"alice\0alice\0secret"), Some(("alice", "secret")));
        for wrong in [
            &b"bob\0alice\0secret"[..],
            b"\0alice",
            b"\0alice\0sec\0ret",
            b"\0alice\0\xff",
            b"",
        ] {
            assert_eq!(plain(wrong), None, "{wrong:?}");
        }
    }
}
