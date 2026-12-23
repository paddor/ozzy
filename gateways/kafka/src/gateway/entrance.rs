//! Whom a gateway lets in, and what it follows for that while it serves.

use crate::server::signin::{Door, SignIn};
use crate::tls::Files;
use crate::users::{self, Directory, Publisher};
use ozzy::{SecretKey, admin::Admin};
use std::{convert::Infallible, io, sync::Arc};
use tokio::sync::watch;
use tokio_rustls::rustls::ServerConfig;

/// The door every worker's connections come through.
#[derive(Debug)]
pub(super) struct Entrance {
    door: Door,
    following: Option<Following>,
}

/// What keeps the users and the certificate current.
#[derive(Debug)]
struct Following {
    files: Files,
    config: watch::Sender<Arc<ServerConfig>>,
    admin: Admin,
    publisher: Publisher,
    directory: Directory,
}

impl Entrance {
    /// Lets everybody in.
    pub(super) const fn trusted() -> Self {
        Self {
            door: Door::Open,
            following: None,
        }
    }

    /// Lets in users that sign in over TLS with `files`: those the broker
    /// behind `admin` lists. `key` is the gateway's.
    ///
    /// # Errors
    ///
    /// Fails when the files hold no certificate with its key.
    pub(super) fn users(files: Files, admin: Admin, key: &SecretKey) -> io::Result<Self> {
        let loaded = files.load().map_err(io::Error::other)?;
        let (config, current) = watch::channel(loaded);
        let (publisher, directory) = users::directory();
        let door = SignIn::new(current, directory.clone(), key);
        Ok(Self {
            door: Door::Users(Box::new(door)),
            following: Some(Following {
                files,
                config,
                admin,
                publisher,
                directory,
            }),
        })
    }

    /// A worker's door.
    pub(super) fn door(&self) -> Door {
        self.door.clone()
    }

    /// Where to look users up, if they sign in.
    pub(super) fn directory(&self) -> Option<Directory> {
        let following = self.following.as_ref()?;
        Some(following.directory.clone())
    }

    /// Keep the users and the certificate current until the future is
    /// dropped.
    pub(super) async fn follow(&self) -> Infallible {
        let report = |line: &str| eprintln!("ozzy-kafka: {line}");
        match &self.following {
            Some(following) => tokio::select! {
                never = following.publisher.follow(&following.admin, report) => never,
                never = following.files.clone().follow(&following.config, report) => never,
            },
            None => std::future::pending().await,
        }
    }
}
