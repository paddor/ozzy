//! Who may do what: public keys, the node IDs bound to them, and rights per
//! topic. Checking a right needs no cryptography. The transport proves that a
//! peer holds a key, and the peer's node ID names that key from then on.

mod key;
mod policy;
mod principal;

pub use key::{KeyTag, PublicKey};
pub use policy::{Policy, Subject};
pub use principal::{
    MAX_KEYS, MAX_NAME_BYTES, MAX_PATTERNS, Principal, TopicPattern, TopicRight, internal_topic,
};

/// Malformed or conflicting keys, names, and patterns.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum AccessError {
    /// Not the Z85 text of 32 bytes, or the zero key.
    #[error("a public key is 40 characters of Z85")]
    Key,
    /// Not an exact topic name or a prefix with a final `*`.
    #[error("a topic pattern is a lowercase name, or a prefix followed by *")]
    Pattern,
    /// A principal's name is empty, too long, or has other characters.
    #[error("a principal's name has 1 to 128 lowercase letters, digits, and any of -_.")]
    Name,
    /// No key, too many keys or patterns, or one listed twice.
    #[error("a principal has 1 to 8 keys and at most 64 patterns per right, none twice")]
    Bounds,
    /// Another key has the same tag, most likely because it is the same key.
    #[error("the key belongs to somebody else")]
    KeyTaken,
}
