//! What a client connects to, from the values a language passes.

use crate::Error;
use ozzy::{BrokerAddress, NodeId, SecretKey, client::Target};
use std::path::Path;

/// One broker as a language names it.
#[derive(Clone, Debug)]
pub struct Broker {
    /// The broker's ID.
    pub node: [u8; 16],
    /// Its control endpoint.
    pub peer: String,
    /// Its record and replay endpoint.
    pub data_peer: String,
    /// The public key it has to prove, in a deployment with keys.
    pub public_key: Option<String>,
}

/// Check `brokers` and load the client's secret key from `key_file`. Either
/// every broker has a public key and the client a key file, or neither has.
///
/// # Errors
///
/// [`Error::Invalid`]: a value does not parse, the file holds no usable key,
/// or keys are missing on one side.
pub fn target(
    brokers: impl IntoIterator<Item = Broker>,
    key_file: Option<&Path>,
) -> Result<Target, Error> {
    let invalid = |error: &dyn std::fmt::Display| Error::Invalid(error.to_string());
    let brokers: Vec<_> = (brokers.into_iter())
        .map(|broker| {
            let public_key = broker.public_key.as_deref().map(str::parse).transpose();
            Ok(BrokerAddress {
                node: NodeId::from_bytes(broker.node),
                endpoint: broker.peer.parse().map_err(|error| invalid(&error))?,
                data_endpoint: broker.data_peer.parse().map_err(|error| invalid(&error))?,
                reader_endpoint: None,
                public_key: public_key.map_err(|error| invalid(&error))?,
            })
        })
        .collect::<Result<_, Error>>()?;
    if (brokers.iter())
        .any(|broker: &BrokerAddress| broker.public_key.is_some() != key_file.is_some())
    {
        let rule = "a key file needs a public key for every broker, and the other way round";
        return Err(Error::Invalid(rule.into()));
    }
    let key = key_file.map(SecretKey::load).transpose();
    let key = key.map_err(|error| invalid(&error))?;
    Ok(Target { brokers, key })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    fn broker(public_key: Option<String>) -> Broker {
        Broker {
            node: [1; 16],
            peer: "tcp://127.0.0.1:1".into(),
            data_peer: "tcp://127.0.0.1:2".into(),
            public_key,
        }
    }

    #[test]
    fn brokers_and_client_have_keys_together_or_not_at_all() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("client.key");
        let key = SecretKey::generate();
        key.create(&file).unwrap();
        let public = Some(SecretKey::generate().public().to_string());

        let open = target([broker(None)], None).unwrap();
        assert!(open.key.is_none() && open.brokers[0].public_key.is_none());
        let keyed = target([broker(public.clone())], Some(&file)).unwrap();
        assert_eq!(keyed.key.unwrap().public(), key.public());
        assert_eq!(
            keyed.brokers[0].public_key.map(|key| key.to_string()),
            public
        );

        let missing = directory.path().join("missing.key");
        for (key, file) in [
            (public.clone(), None),
            (None, Some(file.as_path())),
            (public, Some(missing.as_path())),
            (Some("no key".into()), Some(file.as_path())),
        ] {
            let refused = target([broker(key)], file);
            assert!(matches!(refused, Err(Error::Invalid(_))));
        }
    }
}
