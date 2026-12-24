//! The gateway's TLS certificate and key, read again when they are renewed.

use std::{
    convert::Infallible,
    fmt, fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, SystemTime},
};
use tokio::sync::watch;
use tokio_rustls::rustls::{
    self, ServerConfig,
    crypto::ring,
    pki_types::{
        CertificateDer, PrivateKeyDer,
        pem::{self, PemObject},
    },
};

/// How often the gateway looks whether the files changed.
const REFRESH: Duration = Duration::from_secs(30);

/// Where the certificate and its key are, in PEM.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Files {
    /// The gateway's certificate, then those that lead to a root.
    pub cert: PathBuf,
    /// Its private key.
    pub key: PathBuf,
}

/// When the two files last changed.
type Times = [SystemTime; 2];

/// Why the gateway cannot serve TLS with its files.
#[derive(Debug)]
pub enum TlsError {
    /// A file could not be read as PEM.
    File(PathBuf, pem::Error),
    /// The certificate and the key do not work together.
    Config(rustls::Error),
}

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::File(path, error) => write!(f, "{}: {error}", path.display()),
            Self::Config(error) => write!(f, "TLS certificate: {error}"),
        }
    }
}

impl std::error::Error for TlsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::File(_, error) => Some(error),
            Self::Config(error) => Some(error),
        }
    }
}

impl Files {
    /// Read the files. This blocks.
    ///
    /// # Errors
    ///
    /// Fails when a file is missing or not PEM, or when the key is not the
    /// certificate's.
    pub fn load(&self) -> Result<Arc<ServerConfig>, TlsError> {
        fn within<T>(path: &Path, read: Result<T, pem::Error>) -> Result<T, TlsError> {
            read.map_err(|error| TlsError::File(path.to_owned(), error))
        }
        let chain = CertificateDer::pem_file_iter(&self.cert).and_then(Iterator::collect);
        let chain: Vec<_> = within(&self.cert, chain)?;
        let key = within(&self.key, PrivateKeyDer::from_pem_file(&self.key))?;
        let config = ServerConfig::builder_with_provider(Arc::new(ring::default_provider()))
            .with_safe_default_protocol_versions()
            .and_then(|config| config.with_no_client_auth().with_single_cert(chain, key))
            .map_err(TlsError::Config)?;
        Ok(Arc::new(config))
    }

    /// When each file last changed.
    fn changed(&self) -> io::Result<Times> {
        let changed = |path| fs::metadata(path)?.modified();
        Ok([changed(&self.cert)?, changed(&self.key)?])
    }

    /// The files as they are now, if they are not those of `loaded`.
    fn renewed(&self, loaded: Option<Times>) -> Result<Option<(Times, Arc<ServerConfig>)>, String> {
        let changed = self.changed().map_err(|error| error.to_string())?;
        if loaded == Some(changed) {
            return Ok(None);
        }
        let config = self.load().map_err(|error| error.to_string())?;
        Ok(Some((changed, config)))
    }

    /// Load the files again whenever they change, for the connections that
    /// come after, until the future is dropped. While they do not load, the
    /// certificate loaded last stays, and `report` gets each new reason.
    pub async fn follow(
        self,
        config: &watch::Sender<Arc<ServerConfig>>,
        mut report: impl FnMut(&str),
    ) -> Infallible {
        let (mut loaded, mut failing) = (None, None);
        loop {
            let files = self.clone();
            // Files can be on a network share.
            let looked = tokio::task::spawn_blocking(move || files.renewed(loaded));
            let failure = match looked.await {
                Ok(Ok(Some((times, renewed)))) => {
                    config.send_replace(renewed);
                    // The first look finds what the gateway started with.
                    if loaded.replace(times).is_some() {
                        report("took the renewed TLS certificate");
                    }
                    None
                }
                Ok(Err(reason)) => Some(reason),
                Ok(Ok(None)) | Err(_) => None,
            };
            if failure != failing {
                if let Some(reason) = &failure {
                    report(&format!("keeps its TLS certificate: {reason}"));
                }
                failing = failure;
            }
            tokio::time::sleep(REFRESH).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A certificate and its key, in PEM.
    fn made() -> [String; 2] {
        let made = rcgen::generate_simple_self_signed(["gateway.test".to_owned()]).unwrap();
        [made.cert.pem(), made.signing_key.serialize_pem()]
    }

    /// Write `text` as if it had not changed since `at`.
    fn write(path: &Path, text: &str, at: SystemTime) {
        fs::write(path, text).unwrap();
        let file = fs::File::options().write(true).open(path).unwrap();
        file.set_modified(at).unwrap();
    }

    #[test]
    fn a_renewal_that_did_not_load_is_tried_again() {
        let folder = tempfile::tempdir().unwrap();
        let files = Files {
            cert: folder.path().join("cert.pem"),
            key: folder.path().join("key.pem"),
        };
        let first = SystemTime::now() - Duration::from_mins(2);
        let [cert, key] = made();
        write(&files.cert, &cert, first);
        write(&files.key, &key, first);
        let (loaded, _) = files.renewed(None).unwrap().unwrap();
        assert!(files.renewed(Some(loaded)).unwrap().is_none());

        // The renewed key is not in place yet.
        let second = first + Duration::from_mins(1);
        let [cert, key] = made();
        write(&files.cert, &cert, second);
        assert!(files.renewed(Some(loaded)).is_err());
        fs::remove_file(&files.key).unwrap();
        assert!(files.renewed(Some(loaded)).is_err());
        // Once it is, its time says nothing new.
        write(&files.key, &key, first);
        let (renewed, _) = files.renewed(Some(loaded)).unwrap().unwrap();
        assert_ne!(renewed, loaded);
        assert!(files.renewed(Some(renewed)).unwrap().is_none());
    }
}
