//! The server's side of SCRAM (RFC 5802), without I/O. The client proves that
//! it knows the password, the server that it knows what the deployment keeps
//! of it, and neither learns the password from the other.
//!
//! The user name and the nonces are text without commas. Kafka's clients send
//! names as they are; a name with an escaped comma belongs to no principal.

use base64::{Engine, engine::general_purpose::STANDARD};
use ozzy_proto::access::Password;
use ring::{digest, hmac};

/// The hash of a SCRAM mechanism.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hash {
    /// SCRAM-SHA-256.
    Sha256,
    /// SCRAM-SHA-512.
    Sha512,
}

impl Hash {
    fn sign(self, key: &[u8], message: &str) -> hmac::Tag {
        let algorithm = match self {
            Self::Sha256 => hmac::HMAC_SHA256,
            Self::Sha512 => hmac::HMAC_SHA512,
        };
        hmac::sign(&hmac::Key::new(algorithm, key), message.as_bytes())
    }

    fn digest(self, bytes: &[u8]) -> digest::Digest {
        let algorithm = match self {
            Self::Sha256 => &digest::SHA256,
            Self::Sha512 => &digest::SHA512,
        };
        digest::digest(algorithm, bytes)
    }

    /// The stored key and the server key `password` has for it.
    fn keys(self, password: &Password) -> (&[u8], &[u8]) {
        match self {
            Self::Sha256 => (&password.sha256.stored, &password.sha256.server),
            Self::Sha512 => (&password.sha512.stored, &password.sha512.server),
        }
    }
}

/// The client's first message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct First<'a> {
    /// Who signs in.
    pub user: &'a str,
    /// What the client says about channel binding, repeated in its last
    /// message.
    header: &'a str,
    /// The message after the header.
    bare: &'a str,
    nonce: &'a str,
}

impl<'a> First<'a> {
    /// Read the message, unless it is malformed, asks for channel binding,
    /// or acts for another user.
    pub fn read(message: &'a [u8]) -> Option<Self> {
        let message = std::str::from_utf8(message).ok()?;
        let (binding, rest) = message.split_once(',')?;
        let (acts_for, bare) = rest.split_once(',')?;
        let header = message.strip_suffix(bare)?;
        let mut attributes = bare.split(',');
        let user = attributes.next()?.strip_prefix("n=")?;
        let nonce = attributes.next()?.strip_prefix("r=")?;
        let own = acts_for.is_empty() || acts_for.strip_prefix("a=") == Some(user);
        (matches!(binding, "n" | "y") && own && !nonce.is_empty()).then_some(Self {
            user,
            header,
            bare,
            nonce,
        })
    }
}

/// An exchange that waits for the client's last message.
#[derive(Debug)]
pub struct Exchange {
    hash: Hash,
    password: Password,
    /// The client's last message without its proof.
    expected: String,
    /// What both ends sign, up to that message.
    signed: String,
}

impl Exchange {
    /// Answer `first` for a user with `password`. `nonce` is fresh random
    /// text. Gives the exchange and the server's first message.
    pub fn begin(hash: Hash, first: &First<'_>, password: Password, nonce: &str) -> (Self, String) {
        let nonce = format!("{}{nonce}", first.nonce);
        let salt = STANDARD.encode(password.salt);
        let challenge = format!("r={nonce},s={salt},i={}", password.iterations);
        let exchange = Self {
            hash,
            password,
            expected: format!("c={},r={nonce}", STANDARD.encode(first.header)),
            signed: format!("{},{challenge}", first.bare),
        };
        (exchange, challenge)
    }

    /// Check the client's last message. Gives the server's, if the client
    /// knows the password.
    pub fn finish(self, last: &[u8]) -> Option<String> {
        let last = std::str::from_utf8(last).ok()?;
        let (message, proof) = last.rsplit_once(",p=")?;
        if message != self.expected {
            return None;
        }
        let proof = STANDARD.decode(proof).ok()?;
        let signed = format!("{},{message}", self.signed);
        let (stored, server) = self.hash.keys(&self.password);
        let signature = self.hash.sign(stored, &signed);
        if proof.len() != signature.as_ref().len() {
            return None;
        }
        let client: Vec<u8> = (proof.iter().zip(signature.as_ref()))
            .map(|(proof, signature)| proof ^ signature)
            .collect();
        if !same(self.hash.digest(&client).as_ref(), stored) {
            return None;
        }
        let signature = self.hash.sign(server, &signed);
        Some(format!("v={}", STANDARD.encode(signature)))
    }
}

/// Whether two hashes are the same, in a time that does not tell where they
/// differ.
fn same(a: &[u8], b: &[u8]) -> bool {
    use subtle::ConstantTimeEq;
    a.ct_eq(b).into()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// A client that knows a password, as RFC 5802 computes its messages.
    pub(crate) struct Client {
        hash: Hash,
        bare: String,
    }

    impl Client {
        pub(crate) fn new(hash: Hash, user: &str, nonce: &str) -> Self {
            Self {
                hash,
                bare: format!("n={user},r={nonce}"),
            }
        }

        pub(crate) fn first(&self) -> String {
            format!("n,,{}", self.bare)
        }

        /// The last message in answer to `challenge`, and what the server
        /// then sends.
        pub(crate) fn last(&self, challenge: &str, password: &str) -> (String, String) {
            let field = |name: &str| {
                let mut fields = challenge.split(',');
                fields.find_map(|field| field.strip_prefix(name)).unwrap()
            };
            let salt = STANDARD.decode(field("s=")).unwrap();
            let salted = self.salted(password, &salt, field("i=").parse().unwrap());
            let message = format!("c=biws,r={}", field("r="));
            let signed = format!("{},{challenge},{message}", self.bare);
            let client = self.hash.sign(&salted, "Client Key");
            let stored = self.hash.digest(client.as_ref());
            let signature = self.hash.sign(stored.as_ref(), &signed);
            let proof: Vec<u8> = (client.as_ref().iter().zip(signature.as_ref()))
                .map(|(client, signature)| client ^ signature)
                .collect();
            let server = self.hash.sign(&salted, "Server Key");
            let server = self.hash.sign(server.as_ref(), &signed);
            (
                format!("{message},p={}", STANDARD.encode(proof)),
                format!("v={}", STANDARD.encode(server)),
            )
        }

        fn salted(&self, password: &str, salt: &[u8], iterations: u32) -> Vec<u8> {
            let (algorithm, length) = match self.hash {
                Hash::Sha256 => (ring::pbkdf2::PBKDF2_HMAC_SHA256, 32),
                Hash::Sha512 => (ring::pbkdf2::PBKDF2_HMAC_SHA512, 64),
            };
            let mut salted = vec![0; length];
            let iterations = iterations.try_into().unwrap();
            ring::pbkdf2::derive(
                algorithm,
                iterations,
                salt,
                password.as_bytes(),
                &mut salted,
            );
            salted
        }
    }

    #[test]
    fn both_ends_prove_what_they_know() {
        let password = Password::of("pencil").unwrap();
        for hash in [Hash::Sha256, Hash::Sha512] {
            let client = Client::new(hash, "alice", "abc");
            let first = client.first();
            let first = First::read(first.as_bytes()).unwrap();
            assert_eq!(first.user, "alice");
            let begin = || Exchange::begin(hash, &first, password.clone(), "xyz");
            let (exchange, challenge) = begin();
            assert!(challenge.starts_with("r=abcxyz,s="), "{challenge}");
            let (last, server) = client.last(&challenge, "pencil");
            assert_eq!(exchange.finish(last.as_bytes()), Some(server));

            let (guess, _) = client.last(&challenge, "pencils");
            assert_eq!(begin().0.finish(guess.as_bytes()), None);
            // Not the proof of another exchange.
            let (other, _) = Exchange::begin(hash, &first, password.clone(), "uvw");
            assert_eq!(other.finish(last.as_bytes()), None);
            for cut in ["", "c=biws,r=abcxyz", "c=biws,r=abcxyz,p=", "\u{e9}"] {
                assert_eq!(begin().0.finish(cut.as_bytes()), None, "{cut}");
            }
        }
    }

    #[test]
    fn a_first_message_names_one_user_without_channel_binding() {
        assert!(First::read(b"y,a=alice,n=alice,r=abc,t=1").is_some());
        for wrong in [
            "p=tls-unique,,n=alice,r=abc",
            "n,a=bob,n=alice,r=abc",
            "n,,m=x,n=alice,r=abc",
            "n,,n=alice,r=",
            "n,,n=alice",
            "n=alice,r=abc",
            "",
        ] {
            assert_eq!(First::read(wrong.as_bytes()), None, "{wrong}");
        }
    }
}
