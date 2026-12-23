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
    fn changed(&self) -> io::Result<[SystemTime; 2]> {
        let changed = |path| fs::metadata(path)?.modified();
        Ok([changed(&self.cert)?, changed(&self.key)?])
    }

    /// Load the files again whenever they change, for the connections that
    /// come after, until the future is dropped. While they do not load, the
    /// certificate loaded last stays, and `report` gets the reason once.
    pub async fn follow(
        self,
        config: &watch::Sender<Arc<ServerConfig>>,
        mut report: impl FnMut(&str),
    ) -> Infallible {
        let mut seen = None;
        loop {
            let files = self.clone();
            // Files can be on a network share.
            let looked = tokio::task::spawn_blocking(move || {
                let changed = files.changed().ok();
                let renewed = changed.is_some() && seen.is_some() && changed != seen;
                (changed, renewed.then(|| files.load()))
            });
            if let Ok((changed, loaded)) = looked.await {
                seen = changed.or(seen);
                match loaded {
                    Some(Ok(renewed)) => {
                        config.send_replace(renewed);
                        report("took the renewed TLS certificate");
                    }
                    Some(Err(error)) => report(&format!("keeps its TLS certificate: {error}")),
                    None => {}
                }
            }
            tokio::time::sleep(REFRESH).await;
        }
    }
}
