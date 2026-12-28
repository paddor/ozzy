//! Why a broker did not do what an admin request asks.

use super::fields::{read_text, text};
use crate::{data::CodecError, layout::Reader};
use std::fmt;

/// What kind of refusal it is. The message says more.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RefusalKind {
    /// Something went wrong. A change may still take effect.
    Failed = 0,
    /// Not now: the broker works on something else, or is not ready for this.
    /// The same request may work later.
    Busy = 1,
    /// The request asks for something that cannot be.
    Invalid = 2,
    /// The caller has no right to it.
    NotAllowed = 3,
    /// What the request names is not there.
    Unknown = 4,
    /// Something else has the name, or a changed version is there.
    Exists = 5,
    /// The deployment holds as many as it may.
    Full = 6,
}

/// The answer to a request that the broker did not carry out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    /// What kind of refusal it is.
    pub kind: RefusalKind,
    /// Why, in words for a person.
    pub message: String,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

pub(super) fn encode(out: &mut Vec<u8>, refusal: &Refusal) -> Result<(), CodecError> {
    out.push(refusal.kind as u8);
    text(out, &refusal.message)
}

pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Refusal, CodecError> {
    let kind = match reader.u8()? {
        0 => RefusalKind::Failed,
        1 => RefusalKind::Busy,
        2 => RefusalKind::Invalid,
        3 => RefusalKind::NotAllowed,
        4 => RefusalKind::Unknown,
        5 => RefusalKind::Exists,
        6 => RefusalKind::Full,
        _ => return Err(CodecError::Profile),
    };
    let message = read_text(reader)?;
    Ok(Refusal { kind, message })
}
