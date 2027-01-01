//! Who may do what: public keys, the node IDs bound to them, passwords, and
//! rights per topic. Checking a right needs no cryptography. The transport
//! proves that a peer holds a key, and the peer's node ID names that key from
//! then on.

mod key;
pub(crate) mod password;
mod policy;
mod principal;
mod z85;

pub use key::{KeyTag, PublicKey};
pub use password::{MAX_ITERATIONS, MIN_ITERATIONS, Password, ScramKeys};
pub use policy::{Policy, Subject};
pub use principal::{
    GroupPattern, KAFKA_GROUPS_TOPIC, KAFKA_TRANSACTIONS_TOPIC, MAX_KEYS, MAX_NAME_BYTES,
    MAX_PATTERNS, Principal, TopicPattern, TopicRight, internal_topic,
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
    /// Not a consumer group name or a prefix with a final `*`.
    #[error("a group pattern is a name without spaces or commas, or a prefix followed by *")]
    GroupPattern,
    /// Not the text of a password verifier, or outside its bounds.
    #[error("a password verifier is malformed")]
    Password,
    /// A principal's name is empty, too long, or has other characters.
    #[error("a principal's name has 1 to 128 lowercase letters, digits, and any of -_.")]
    Name,
    /// Too many keys or patterns, or one listed twice.
    #[error("a principal has at most 8 keys and 64 patterns per right, none twice")]
    Bounds,
    /// Neither a key nor a password.
    #[error("a principal needs a key or a password")]
    Anonymous,
    /// Another key has the same tag, most likely because it is the same key.
    #[error("the key belongs to somebody else")]
    KeyTaken,
}
