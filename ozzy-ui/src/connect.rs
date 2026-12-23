//! Which brokers to administer, from the command line.

use crate::reading::Reader;
use ozzy::{
    SecretKey,
    admin::{Address, PublicKey},
    deployment::admin_address,
};
use ozzy_config::Deployment;
use std::path::PathBuf;

/// Which brokers to ask, and the key to prove to them.
#[derive(Clone, Debug, clap::Args)]
pub struct Connect {
    /// Admin endpoint of one broker, for example `ipc://@ozzy-admin`.
    #[arg(required_unless_present = "config", conflicts_with = "config")]
    endpoint: Option<String>,
    /// Deployment config to read every broker's admin endpoint from.
    #[arg(long)]
    config: Option<PathBuf>,
    /// Only this broker of `--config`.
    #[arg(long, requires = "config")]
    broker: Option<String>,
    /// Your secret key file, in a deployment with public keys.
    #[arg(long)]
    key: Option<PathBuf>,
    /// Public key the broker at ENDPOINT has to prove. `--config` names it.
    #[arg(long, requires = "key", conflicts_with = "config")]
    broker_key: Option<PublicKey>,
}

/// Where to reach the brokers.
#[derive(Clone, Debug)]
pub struct Endpoints {
    /// Each broker's name, where it answers, and the keys of both sides. An
    /// ENDPOINT is its own name.
    pub brokers: Vec<(String, Address)>,
    /// Reads records. Only a deployment config names the endpoints for it.
    pub reader: Option<Reader>,
}

impl Connect {
    /// Load the files, and find every endpoint.
    ///
    /// # Errors
    ///
    /// Says which file does not load, or what the deployment lacks.
    pub fn endpoints(&self) -> Result<Endpoints, String> {
        let key = self.key.as_deref().map(SecretKey::load).transpose();
        let key = key.map_err(|error| error.to_string())?;
        let Some(path) = &self.config else {
            let endpoint = self.endpoint.clone().ok_or("no endpoint")?;
            let keys = match (key, self.broker_key) {
                (Some(key), Some(broker)) => Some((key, broker)),
                (None, _) => None,
                (Some(_), None) => return Err("--key needs --broker-key or --config".into()),
            };
            return Ok(Endpoints {
                brokers: vec![(endpoint.clone(), Address { endpoint, keys })],
                reader: None,
            });
        };
        let wrong = |error: &dyn std::fmt::Display| format!("{}: {error}", path.display());
        let text = std::fs::read_to_string(path).map_err(|error| wrong(&error))?;
        let deployment = Deployment::parse(&text).map_err(|error| wrong(&error))?;
        let address = |name: &str| {
            let address = admin_address(&deployment, name, key.as_ref());
            address.map_err(|error| wrong(&error))
        };
        let mut brokers = Vec::with_capacity(deployment.brokers.len());
        if let Some(name) = &self.broker {
            let none = || wrong(&format!("broker {name} has no admin endpoint"));
            brokers.push((name.clone(), address(name)?.ok_or_else(none)?));
        } else {
            for name in deployment.brokers.keys() {
                brokers.extend(address(name)?.map(|address| (name.clone(), address)));
            }
        }
        if brokers.is_empty() {
            return Err(wrong(&"no broker has an admin endpoint"));
        }
        let reader = Reader::new(deployment, key);
        Ok(Endpoints {
            brokers,
            reader: Some(reader),
        })
    }
}
