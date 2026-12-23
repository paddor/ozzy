//! The secret key of one client, admin, or broker, and the file it lives in.

use omq_tokio::{CurveKeypair, CurveSecretKey};
use ozzy_proto::access::PublicKey;
use std::{
    fmt, fs,
    io::{self, Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

/// A key file holds a comment and 40 characters of key.
const FILE_BYTES: u64 = 1024;

/// A Curve25519 secret key with its public key. Clones share one copy, which
/// is overwritten in memory when the last one drops. `Debug` shows the public
/// key alone.
#[derive(Clone)]
pub struct SecretKey {
    secret: Arc<CurveSecretKey>,
    public: PublicKey,
}

/// Why a key file could not be written or read.
#[derive(Debug, thiserror::Error)]
pub enum KeyError {
    /// The file could not be created, opened, or read.
    #[error("{}: {source}", path.display())]
    File {
        /// The key file.
        path: PathBuf,
        /// What the system reported.
        source: io::Error,
    },
    /// Other users of the host may read or change the file.
    #[error("{}: other users can access this key file; allow its owner alone (chmod 600)", .0.display())]
    Shared(PathBuf),
    /// The file holds something else than one secret key.
    #[error("{}: not a key file", .0.display())]
    Malformed(PathBuf),
}

impl SecretKey {
    /// A new key from the system's random numbers.
    pub fn generate() -> Self {
        loop {
            if let Some(key) = Self::of(CurveKeypair::generate().secret) {
                return key;
            }
        }
    }

    /// `None` for a secret whose public key is zero. No secret has one.
    fn of(secret: CurveSecretKey) -> Option<Self> {
        let public = PublicKey::from_bytes(*secret.derive_public().as_bytes())?;
        let secret = Arc::new(secret);
        Some(Self { secret, public })
    }

    /// The public key, which names the holder to everybody else.
    pub const fn public(&self) -> PublicKey {
        self.public
    }

    /// The secret itself, to derive another one from. Never log it.
    pub fn expose(&self) -> &[u8; 32] {
        self.secret.as_bytes()
    }

    pub(crate) fn secret(&self) -> &CurveSecretKey {
        &self.secret
    }

    /// Write the key to a new file that its owner alone may read.
    ///
    /// # Errors
    ///
    /// Fails when the file exists, which then stays as it is, and on any
    /// other failure of the file system.
    pub fn create(&self, path: &Path) -> Result<(), KeyError> {
        let failed = |source| KeyError::File {
            path: path.to_path_buf(),
            source,
        };
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(path).map_err(failed)?;
        // No line of Z85 starts with `#`: such a word exceeds 32 bits.
        let text = format!(
            "# Ozzy secret key. Its public key is {}\n{}\n",
            self.public,
            self.secret.to_z85()
        );
        file.write_all(text.as_bytes())
            .and_then(|()| file.sync_all())
            .map_err(failed)
    }

    /// Read the key a file holds.
    ///
    /// # Errors
    ///
    /// Fails on a file that other users may access, on one that holds no
    /// key or more than one, and on any failure to read it.
    pub fn load(path: &Path) -> Result<Self, KeyError> {
        let failed = |source| KeyError::File {
            path: path.to_path_buf(),
            source,
        };
        // Opening a pipe would wait for a writer.
        if !fs::metadata(path).map_err(failed)?.is_file() {
            return Err(KeyError::Malformed(path.to_path_buf()));
        }
        let file = fs::File::open(path).map_err(failed)?;
        // The opened file counts, whatever is at the path by now.
        #[cfg(unix)]
        {
            let metadata = file.metadata().map_err(failed)?;
            if std::os::unix::fs::MetadataExt::mode(&metadata) & 0o077 != 0 {
                return Err(KeyError::Shared(path.to_path_buf()));
            }
        }
        let mut bytes = Vec::new();
        file.take(FILE_BYTES)
            .read_to_end(&mut bytes)
            .map_err(failed)?;
        let key = std::str::from_utf8(&bytes).ok().and_then(Self::parse);
        key.ok_or_else(|| KeyError::Malformed(path.to_path_buf()))
    }

    fn parse(text: &str) -> Option<Self> {
        let mut lines = text
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'));
        let secret = CurveSecretKey::from_z85(lines.next()?).ok()?;
        lines.next().is_none().then(|| Self::of(secret)).flatten()
    }
}

impl fmt::Debug for SecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SecretKey(of {})", self.public)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The client key pair of the `ZeroMQ` CURVE manual page.
    const PUBLIC: &str = "Yne@$w-vo<fVvi]a<NY6T1ed:M$fCG*[IaLV{hID";
    const SECRET: &str = "D:)Q[IlAW!ahhC2ac:9*A}h:p?([4%wOTJ%JR%cs";

    /// Write `text` to a file with `mode` and load it.
    fn loaded(text: &str, mode: u32) -> Result<SecretKey, KeyError> {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("key");
        fs::write(&path, text).unwrap();
        #[cfg(unix)]
        fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(mode)).unwrap();
        SecretKey::load(&path)
    }

    #[test]
    fn a_created_file_holds_the_key_and_is_never_replaced() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("key");
        let (key, other) = (SecretKey::generate(), SecretKey::generate());
        assert_ne!(key.public(), other.public());
        key.create(&path).unwrap();
        let refused = other.create(&path).unwrap_err();
        assert!(
            matches!(&refused, KeyError::File { source, .. } if source.kind() == io::ErrorKind::AlreadyExists),
            "{refused}"
        );
        let read = SecretKey::load(&path).unwrap();
        assert_eq!((read.public(), &read.secret), (key.public(), &key.secret));
        #[cfg(unix)]
        {
            let mode = std::os::unix::fs::MetadataExt::mode(&fs::metadata(&path).unwrap());
            assert_eq!(mode & 0o777, 0o600);
        }
    }

    #[test]
    fn a_secret_key_has_the_public_key_other_tools_derive() {
        for text in [
            SECRET.to_owned(),
            format!("# mine\n\n  {SECRET}\r\n"),
            format!("{SECRET}\n# {SECRET}\n"),
        ] {
            let key = loaded(&text, 0o400).unwrap();
            assert_eq!(key.public().to_string(), PUBLIC, "{text:?}");
        }
    }

    #[test]
    fn a_file_without_exactly_one_key_is_refused() {
        for text in [
            String::new(),
            format!("# {SECRET}\n"),
            format!("{SECRET}\n{SECRET}\n"),
            SECRET[1..].to_owned(),
            format!("{SECRET}00000"),
            format!("{}{SECRET}\n", "#\n".repeat(FILE_BYTES as usize)),
        ] {
            let refused = loaded(&text, 0o600);
            assert!(matches!(refused, Err(KeyError::Malformed(_))), "{text:?}");
        }
        let directory = tempfile::tempdir().unwrap();
        let refused = SecretKey::load(directory.path());
        assert!(matches!(refused, Err(KeyError::Malformed(_))));
        let missing = SecretKey::load(&directory.path().join("missing"));
        assert!(matches!(missing, Err(KeyError::File { .. })));
    }

    #[cfg(unix)]
    #[test]
    fn a_file_that_others_can_access_is_refused() {
        for mode in [0o640, 0o604, 0o620, 0o602] {
            let refused = loaded(SECRET, mode);
            assert!(matches!(refused, Err(KeyError::Shared(_))), "{mode:o}");
        }
    }

    #[test]
    fn the_secret_shows_in_no_message() {
        let key = loaded(SECRET, 0o600).unwrap();
        let shown = format!("{key:?}");
        assert!(shown.contains(PUBLIC) && !shown.contains(SECRET));
        let error = loaded(&format!("{SECRET}\n{SECRET}\n"), 0o600).unwrap_err();
        assert!(!format!("{error} {error:?}").contains(SECRET));
    }
}
