//! Which broker to administer, from the command line.

use ozzy::{
    SecretKey,
    admin::{Address, PublicKey},
    deployment::admin_address,
};
use std::path::PathBuf;

/// The broker to ask, and the key to prove to it.
#[derive(Clone, Debug, clap::Args)]
pub struct Connect {
    /// Admin endpoint, for example `ipc://@ozzy-admin`.
    #[arg(required_unless_present = "config", conflicts_with = "config")]
    endpoint: Option<String>,
    /// Deployment config to read the admin endpoint from.
    #[arg(long, requires = "broker")]
    config: Option<PathBuf>,
    /// Broker name in `--config`.
    #[arg(long, requires = "config")]
    broker: Option<String>,
    /// Your secret key file, in a deployment with public keys.
    #[arg(long)]
    key: Option<PathBuf>,
    /// Public key the broker at ENDPOINT has to prove. `--config` names it.
    #[arg(long, requires = "key", conflicts_with = "config")]
    broker_key: Option<PublicKey>,
}

impl Connect {
    /// Where the broker answers, with the keys of both sides.
    ///
    /// # Errors
    ///
    /// Says which file does not load, or what the deployment lacks.
    pub fn address(&self) -> Result<Address, String> {
        let key = self.key.as_deref().map(SecretKey::load).transpose();
        let key = key.map_err(|error| error.to_string())?;
        let (Some(path), Some(name)) = (&self.config, &self.broker) else {
            let endpoint = self.endpoint.clone().ok_or("no endpoint")?;
            let keys = match (key, self.broker_key) {
                (Some(key), Some(broker)) => Some((key, broker)),
                (None, _) => None,
                (Some(_), None) => return Err("--key needs --broker-key or --config".into()),
            };
            return Ok(Address { endpoint, keys });
        };
        let wrong = |error: &dyn std::fmt::Display| format!("{}: {error}", path.display());
        let text = std::fs::read_to_string(path).map_err(|error| wrong(&error))?;
        let deployment = ozzy_config::Deployment::parse(&text).map_err(|error| wrong(&error))?;
        admin_address(&deployment, name, key.as_ref())
            .map_err(|error| wrong(&error))?
            .ok_or_else(|| wrong(&format!("broker {name} has no admin endpoint")))
    }
}
