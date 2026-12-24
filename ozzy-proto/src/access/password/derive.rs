//! Making and checking the verifier of a password.

use super::{Password, ScramKeys};
use ring::{
    digest, hmac, pbkdf2,
    rand::{SecureRandom, SystemRandom},
};
use std::{io, num::NonZeroU32};

/// What SCRAM signs to derive the server key.
const SERVER_KEY: &[u8] = b"Server Key";

/// The algorithms of one SCRAM mechanism.
struct Hash {
    pbkdf2: pbkdf2::Algorithm,
    hmac: hmac::Algorithm,
    digest: &'static digest::Algorithm,
}

const SHA256: Hash = Hash {
    pbkdf2: pbkdf2::PBKDF2_HMAC_SHA256,
    hmac: hmac::HMAC_SHA256,
    digest: &digest::SHA256,
};

const SHA512: Hash = Hash {
    pbkdf2: pbkdf2::PBKDF2_HMAC_SHA512,
    hmac: hmac::HMAC_SHA512,
    digest: &digest::SHA512,
};

impl Password {
    /// Hash iterations of a new verifier: as many as Kafka's own tools take
    /// at most. RFC 7677 asks for 15,000 or more.
    pub const ITERATIONS: u32 = 16_384;

    /// What to keep of `text`, under a fresh salt. Like Kafka, this takes the
    /// UTF-8 bytes as they are, without the normalization RFC 5802 asks for,
    /// which leaves ASCII alone.
    ///
    /// # Errors
    ///
    /// Fails when the text is empty, or the system gives no random bytes.
    pub fn of(text: &str) -> io::Result<Self> {
        if text.is_empty() {
            let empty = "a password has at least one character";
            return Err(io::Error::new(io::ErrorKind::InvalidInput, empty));
        }
        let mut salt = [0; 16];
        let random = SystemRandom::new().fill(&mut salt);
        random.map_err(|_| io::Error::other("the system gives no random bytes"))?;
        Ok(Self::derive(text, salt, Self::ITERATIONS))
    }

    /// Whether `text` is the password this was made from. It hashes as often
    /// as [`Self::of`] did, which takes milliseconds.
    pub fn matches(&self, text: &str) -> bool {
        let salted: [u8; 32] = salted(&SHA256, text, &self.salt, self.iterations);
        let key = hmac::Key::new(SHA256.hmac, &salted);
        // Compares in constant time.
        hmac::verify(&key, SERVER_KEY, &self.sha256.server).is_ok()
    }

    fn derive(text: &str, salt: [u8; 16], iterations: u32) -> Self {
        Self {
            salt,
            iterations,
            sha256: keys(&SHA256, text, &salt, iterations),
            sha512: keys(&SHA512, text, &salt, iterations),
        }
    }
}

fn keys<const N: usize>(hash: &Hash, text: &str, salt: &[u8], iterations: u32) -> ScramKeys<N> {
    let salted: [u8; N] = salted(hash, text, salt, iterations);
    let key = hmac::Key::new(hash.hmac, &salted);
    let client = hmac::sign(&key, b"Client Key");
    ScramKeys {
        stored: bytes(digest::digest(hash.digest, client.as_ref()).as_ref()),
        server: bytes(hmac::sign(&key, SERVER_KEY).as_ref()),
    }
}

fn salted<const N: usize>(hash: &Hash, text: &str, salt: &[u8], iterations: u32) -> [u8; N] {
    let iterations = NonZeroU32::new(iterations).unwrap_or(NonZeroU32::MIN);
    let mut salted = [0; N];
    pbkdf2::derive(hash.pbkdf2, iterations, salt, text.as_bytes(), &mut salted);
    salted
}

/// A hash of `N` bytes, as its algorithm makes.
fn bytes<const N: usize>(hash: &[u8]) -> [u8; N] {
    hash.try_into().unwrap_or([0; N])
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example of RFC 7677: its server signature and client proof follow
    /// from these keys.
    #[test]
    fn a_verifier_holds_the_keys_the_standard_derives() {
        let salt = [
            0x5b, 0x6d, 0x99, 0x68, 0x9d, 0x12, 0x35, 0x8e, 0xec, 0xa0, 0x4b, 0x14, 0x12, 0x36,
            0xfa, 0x81,
        ];
        let verifier = Password::derive("pencil", salt, 4096);
        let exchange = "n=user,r=rOprNGfwEbeRWgbNEkqO,\
                        r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
                        s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,\
                        c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
        let sign = |key: &[u8]| {
            let key = hmac::Key::new(hmac::HMAC_SHA256, key);
            hmac::sign(&key, exchange.as_bytes())
        };
        let signature = [
            0xea, 0xba, 0xe2, 0x4d, 0x10, 0x62, 0xdb, 0x75, 0xa9, 0x45, 0x1f, 0xf0, 0xb6, 0xea,
            0x7e, 0x98, 0xc8, 0x54, 0x65, 0x49, 0xff, 0x74, 0x1e, 0x67, 0x2d, 0x32, 0x51, 0xb2,
            0x39, 0x7d, 0xe4, 0x6e,
        ];
        assert_eq!(sign(&verifier.sha256.server).as_ref(), signature);
        let proof = [
            0x74, 0x7c, 0xdb, 0x65, 0xaa, 0x56, 0x22, 0x4e, 0x23, 0x52, 0x13, 0x7e, 0x52, 0xd7,
            0xbd, 0xca, 0xd6, 0xa0, 0xf7, 0x38, 0xdf, 0x30, 0x78, 0x2c, 0xaa, 0x69, 0xa2, 0xcf,
            0xb0, 0x27, 0x75, 0x54,
        ];
        let signed = sign(&verifier.sha256.stored);
        let client: Vec<u8> = proof
            .iter()
            .zip(signed.as_ref())
            .map(|(a, b)| a ^ b)
            .collect();
        let hashed = digest::digest(&digest::SHA256, &client);
        assert_eq!(hashed.as_ref(), verifier.sha256.stored);
    }

    #[test]
    fn only_the_password_matches_its_verifier() {
        let made = Password::of("correct horse").unwrap();
        assert!(made.matches("correct horse"));
        assert!(!made.matches("correct horses") && !made.matches(""));
        assert_ne!(Password::of("correct horse").unwrap(), made, "salts differ");
        assert!(Password::of("").is_err());
        assert_eq!(made.check(), Ok(()));
    }
}
