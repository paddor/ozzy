//! What the deployment keeps of a password: enough to check one, not enough
//! to sign in with. These are the verifiers of SCRAM (RFC 5802).

#[cfg(feature = "passwords")]
mod derive;

use super::{AccessError, z85};
use std::{fmt, str::FromStr};

/// Fewest hash iterations, as RFC 7677 sets them.
pub const MIN_ITERATIONS: u32 = 4096;
/// Most hash iterations. Whoever signs in with the plain password makes a
/// gateway compute them.
pub const MAX_ITERATIONS: u32 = 1 << 20;

/// The keys one SCRAM mechanism derives from a password.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct ScramKeys<const N: usize> {
    /// The hash of the key that proves the client knows the password.
    pub stored: [u8; N],
    /// The key that proves the server knows the verifier.
    pub server: [u8; N],
}

/// The verifier of one password, for both SCRAM mechanisms. Its text form
/// is the iterations, the salt, and the stored and the server key of SHA-256,
/// then of SHA-512, with spaces between them and the bytes in Z85.
#[derive(Clone, PartialEq, Eq)]
pub struct Password {
    /// Random bytes that go into the hash.
    pub salt: [u8; 16],
    /// Times the password is hashed.
    pub iterations: u32,
    /// For SCRAM-SHA-256.
    pub sha256: ScramKeys<32>,
    /// For SCRAM-SHA-512.
    pub sha512: ScramKeys<64>,
}

impl Password {
    /// Whether the iterations are within [`MIN_ITERATIONS`] and
    /// [`MAX_ITERATIONS`].
    pub(super) fn check(&self) -> Result<(), AccessError> {
        (MIN_ITERATIONS..=MAX_ITERATIONS)
            .contains(&self.iterations)
            .then_some(())
            .ok_or(AccessError::Password)
    }
}

/// The bytes stay out of logs and test failures.
impl<const N: usize> fmt::Debug for ScramKeys<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ScramKeys<{N}>")
    }
}

/// Says only that there is one.
impl fmt::Debug for Password {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Password({} iterations)", self.iterations)
    }
}

impl fmt::Display for Password {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.iterations)?;
        let (sha256, sha512) = (&self.sha256, &self.sha512);
        let parts: [&[u8]; 5] = [
            &self.salt,
            &sha256.stored,
            &sha256.server,
            &sha512.stored,
            &sha512.server,
        ];
        for part in parts {
            f.write_str(" ")?;
            z85::write(f, part)?;
        }
        Ok(())
    }
}

impl FromStr for Password {
    type Err = AccessError;

    fn from_str(text: &str) -> Result<Self, AccessError> {
        fn part<const N: usize>(text: &str) -> Result<[u8; N], AccessError> {
            z85::read(text).ok_or(AccessError::Password)
        }
        let parts: Vec<&str> = text.split(' ').collect();
        let [iterations, salt, stored, server, stored_512, server_512] = parts[..] else {
            return Err(AccessError::Password);
        };
        let password = Self {
            salt: part(salt)?,
            iterations: iterations.parse().map_err(|_| AccessError::Password)?,
            sha256: ScramKeys {
                stored: part(stored)?,
                server: part(server)?,
            },
            sha512: ScramKeys {
                stored: part(stored_512)?,
                server: part(server_512)?,
            },
        };
        password.check()?;
        Ok(password)
    }
}

#[cfg(test)]
pub(crate) fn sample(byte: u8) -> Password {
    Password {
        salt: [byte; 16],
        iterations: MIN_ITERATIONS,
        sha256: ScramKeys {
            stored: [byte + 1; 32],
            server: [byte + 2; 32],
        },
        sha512: ScramKeys {
            stored: [byte + 3; 64],
            server: [byte + 4; 64],
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_verifier_survives_its_text() {
        let password = sample(200);
        let text = password.to_string();
        assert_eq!(text.parse(), Ok(password.clone()));
        let few = text.replacen("4096", "4095", 1);
        let many = text.replacen("4096", "1048577", 1);
        for wrong in [
            "",
            "4096",
            &few,
            &many,
            &text[..text.len() - 5],
            &format!("{text} x"),
        ] {
            assert_eq!(
                wrong.parse::<Password>(),
                Err(AccessError::Password),
                "{wrong}"
            );
        }
        // Not what it is made of.
        assert_eq!(format!("{password:?}"), "Password(4096 iterations)");
    }
}
