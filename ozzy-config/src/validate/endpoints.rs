//! Endpoint checks: each endpoint is well formed and used once in the
//! deployment, and the transports of a deployment fit together.

use ozzy_proto::directory::{EndpointScheme, check_endpoint};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use super::require;
use crate::{Broker, ConfigError, invalid};

/// Every endpoint the deployment's brokers use.
#[derive(Debug, Default)]
pub(super) struct Used {
    used: BTreeSet<String>,
}

impl Used {
    /// Each broker receives every client and broker socket through one
    /// buffer profile, so a deployment compresses all of them or none. The
    /// plain admin and Kafka endpoints have their own. Kafka gateways run
    /// beside every broker or none.
    pub(super) fn transports(&self, brokers: &BTreeMap<String, Broker>) -> Result<(), ConfigError> {
        let compressed = (self.used.iter())
            .filter(|endpoint| {
                EndpointScheme::parse(endpoint).is_some_and(|(scheme, _)| scheme.compressed())
            })
            .count();
        let count =
            |set: fn(&Broker) -> bool| brokers.values().filter(|broker| set(broker)).count();
        let admins = count(|broker| broker.endpoints.admin.is_some());
        let gateways = count(|broker| broker.endpoints.kafka.is_some());
        require(
            compressed == 0 || compressed + admins + gateways == self.used.len(),
            "brokers",
            "compressed endpoints cannot mix with plain transports",
        )?;
        require(
            gateways == 0 || gateways == brokers.len(),
            "brokers",
            "every broker sets a kafka endpoint, or none does",
        )
    }

    /// Check and take every endpoint of `broker`.
    pub(super) fn broker(&mut self, broker: &Broker, path: &str) -> Result<(), ConfigError> {
        for endpoint in [
            Some(&broker.endpoints.peer),
            Some(&broker.endpoints.data_peer),
            Some(&broker.endpoints.reader_pub),
            broker.endpoints.broker_peer.as_ref(),
            broker.endpoints.follower_pub.as_ref(),
            broker.endpoints.admin.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            valid(endpoint, path)?;
            require(
                self.used.insert(endpoint.clone()),
                path,
                "endpoint reused within deployment",
            )?;
        }
        let admin = broker.endpoints.admin.as_deref();
        require(
            admin.is_none_or(|endpoint| match EndpointScheme::parse(endpoint) {
                Some((EndpointScheme::Ipc | EndpointScheme::Inproc, _)) => true,
                // Over a network an admin has to prove a key.
                Some((scheme, _)) => {
                    scheme.is_tcp() && !scheme.compressed() && broker.public_key.is_some()
                }
                None => false,
            }),
            path,
            "admin endpoint must use ipc:// or inproc://, or tcp:// on brokers with a public_key",
        )?;
        self.local(broker, path)?;
        self.kafka(broker, path)
    }

    /// Local endpoints share each socket with a main endpoint, so they take
    /// that socket's receive buffers: `ipc://` beside plain TCP or IPC, and
    /// `inproc://` beside inproc.
    fn local(&mut self, broker: &Broker, path: &str) -> Result<(), ConfigError> {
        let Some(local) = &broker.endpoints.local else {
            return Ok(());
        };
        let main = &broker.endpoints;
        for (endpoint, beside) in [
            (&local.peer, &main.peer),
            (&local.data_peer, &main.data_peer),
            (&local.reader_pub, &main.reader_pub),
        ] {
            valid(endpoint, path)?;
            require(
                self.used.insert(endpoint.clone()),
                path,
                "endpoint reused within deployment",
            )?;
            let scheme = |endpoint| EndpointScheme::parse(endpoint).map(|(scheme, _)| scheme);
            let fits = match (scheme(endpoint), scheme(beside)) {
                (Some(EndpointScheme::Inproc), Some(main)) => {
                    matches!(main, EndpointScheme::Inproc)
                }
                (Some(EndpointScheme::Ipc), Some(main)) => {
                    matches!(main, EndpointScheme::Ipc) || (main.is_tcp() && !main.compressed())
                }
                _ => false,
            };
            require(
                fits,
                path,
                "local endpoints must use ipc:// beside plain tcp:// or ipc:// endpoints, \
                 or inproc:// beside inproc://",
            )?;
        }
        Ok(())
    }

    /// The Kafka listener binds plain TCP. Clients reach it at the advertised
    /// address, which is the listener's own unless that is a wildcard.
    fn kafka(&mut self, broker: &Broker, path: &str) -> Result<(), ConfigError> {
        let plain = |endpoint: &str| {
            matches!(
                EndpointScheme::parse(endpoint),
                Some((scheme, _)) if scheme.is_tcp() && !scheme.compressed()
            )
        };
        let Some(listener) = broker.endpoints.kafka.as_deref() else {
            return require(
                broker.endpoints.kafka_advertised.is_none(),
                path,
                "kafka_advertised needs a kafka endpoint",
            );
        };
        let advertised = broker.endpoints.kafka_advertised.as_deref();
        require(
            plain(listener) && advertised.is_none_or(plain),
            path,
            "kafka endpoints must use tcp://",
        )?;
        match advertised {
            // The listener may bind a wildcard address; clients never see it.
            Some(advertised) => {
                let address = listener.strip_prefix("tcp://").unwrap_or(listener);
                let wildcard = address
                    .parse::<SocketAddr>()
                    .is_ok_and(|address| address.ip().is_unspecified() && address.port() > 0);
                if !wildcard {
                    valid(listener, path)?;
                }
                valid(advertised, path)?;
            }
            None => valid(listener, path)?,
        }
        let reached = advertised.unwrap_or(listener);
        require(
            self.used.insert(reached.to_owned()),
            path,
            "endpoint reused within deployment",
        )
    }
}

/// A client or broker can connect to the endpoint.
fn valid(endpoint: &str, path: &str) -> Result<(), ConfigError> {
    check_endpoint(endpoint).map_err(|message| invalid(path, message))
}
