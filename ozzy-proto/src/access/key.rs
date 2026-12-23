//! Curve25519 public keys and the node IDs bound to them.

use super::AccessError;
use crate::NodeId;
use std::{fmt, str::FromStr};

/// Separates this hash from every other use.
const TAG_CONTEXT: &str = "ozzy-proto 2026-12 client node identity";
const TAG_BYTES: usize = 8;
const Z85: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// A Curve25519 public key. Its text form is Z85, as `ZeroMQ` tools write it.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PublicKey([u8; 32]);

/// The first half of every node ID that belongs to one key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyTag([u8; TAG_BYTES]);

impl PublicKey {
    /// The key with these bytes. `None` for the zero key, which no secret
    /// key has.
    pub fn from_bytes(bytes: [u8; 32]) -> Option<Self> {
        (bytes != [0; 32]).then_some(Self(bytes))
    }

    /// The key's bytes.
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    /// What every node ID of this key starts with.
    pub fn tag(&self) -> KeyTag {
        let digest = blake3::derive_key(TAG_CONTEXT, &self.0);
        let mut tag = [0; TAG_BYTES];
        for (byte, digest) in tag.iter_mut().zip(digest) {
            *byte = digest;
        }
        KeyTag(tag)
    }

    /// The node ID of one link owner that holds this key. Each owner draws
    /// its own `random` bytes, so many processes may share a key.
    pub fn node_id(&self, random: [u8; 8]) -> NodeId {
        let mut bytes = [0; 16];
        let parts = self.tag().0.into_iter().chain(random);
        for (byte, part) in bytes.iter_mut().zip(parts) {
            *byte = part;
        }
        NodeId::from_bytes(bytes)
    }
}

impl PublicKey {
    /// A fresh node ID for one link owner that holds this key.
    pub fn fresh_node_id(&self) -> NodeId {
        // The second half of a UUIDv7 is random.
        let fresh = NodeId::new();
        let (_, random) = fresh.as_bytes().split_at(8);
        self.node_id(random.try_into().unwrap_or_default())
    }
}

impl KeyTag {
    /// The tag in `node`, whether or not some key has it.
    pub fn of(node: NodeId) -> Self {
        let mut tag = [0; TAG_BYTES];
        for (byte, part) in tag.iter_mut().zip(node.as_bytes()) {
            *byte = *part;
        }
        Self(tag)
    }
}

impl fmt::Display for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use fmt::Write;
        let (words, _) = self.0.as_chunks::<4>();
        for word in words {
            let word = u32::from_be_bytes(*word);
            for power in [85_u32.pow(4), 85_u32.pow(3), 85_u32.pow(2), 85, 1] {
                let digit = word.checked_div(power).unwrap_or(0) % 85;
                let digit = Z85.get(digit as usize).copied().unwrap_or(b'0');
                f.write_char(char::from(digit))?;
            }
        }
        Ok(())
    }
}

impl fmt::Debug for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PublicKey({self})")
    }
}

impl FromStr for PublicKey {
    type Err = AccessError;

    fn from_str(text: &str) -> Result<Self, AccessError> {
        let (groups, rest) = text.as_bytes().as_chunks::<5>();
        if groups.len() != 8 || !rest.is_empty() {
            return Err(AccessError::Key);
        }
        let mut bytes = [0; 32];
        let (words, _) = bytes.as_chunks_mut::<4>();
        for (word, group) in words.iter_mut().zip(groups) {
            let value = group.iter().try_fold(0_u32, |value, digit| {
                let digit = Z85.iter().position(|known| known == digit)?;
                value
                    .checked_mul(85)?
                    .checked_add(u32::try_from(digit).ok()?)
            });
            *word = value.ok_or(AccessError::Key)?.to_be_bytes();
        }
        Self::from_bytes(bytes).ok_or(AccessError::Key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The server key of the `ZeroMQ` CURVE manual page.
    const TEXT: &str = "rq:rM>}U?@Lns47E1%kR.o@n%FcmmsL/@{H8]yf7";

    #[test]
    fn keys_read_and_write_z85() {
        let key: PublicKey = TEXT.parse().unwrap();
        assert_eq!(key.as_bytes()[..4], [0x54, 0xfc, 0xba, 0x24]);
        assert_eq!(key.to_string(), TEXT);
        for bytes in [[0xff; 32], [1; 32]] {
            let key = PublicKey::from_bytes(bytes).unwrap();
            assert_eq!(key.to_string().parse(), Ok(key));
        }
    }

    #[test]
    fn malformed_keys_are_refused() {
        let zero = "0".repeat(40);
        let overflow = "#".repeat(40);
        let space = TEXT.replace('q', " ");
        for text in ["", &TEXT[1..], &zero, &overflow, &space] {
            assert_eq!(text.parse::<PublicKey>(), Err(AccessError::Key), "{text}");
        }
        assert_eq!(PublicKey::from_bytes([0; 32]), None);
    }

    #[test]
    fn a_node_id_names_its_key_and_nothing_else() {
        let key: PublicKey = TEXT.parse().unwrap();
        let other = PublicKey::from_bytes([1; 32]).unwrap();
        let (first, second) = (key.node_id([1; 8]), key.node_id([2; 8]));
        assert_ne!(first, second);
        assert_eq!(KeyTag::of(first), key.tag());
        assert_eq!(KeyTag::of(second), key.tag());
        assert_ne!(key.tag(), other.tag());
        assert_eq!(first.as_bytes()[8..], [1; 8]);
        let fresh = [key.fresh_node_id(), key.fresh_node_id()];
        assert_ne!(fresh[0], fresh[1]);
        assert_eq!(KeyTag::of(fresh[0]), key.tag());
        // Not a slice of the key itself, which could be chosen freely.
        assert_ne!(first.as_bytes()[..8], key.as_bytes()[..8]);
    }
}
