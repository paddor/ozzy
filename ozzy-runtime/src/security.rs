//! CURVE on every socket of a deployment with keys: who proves what to whom.
//! OMQ does the cryptography. It verifies a peer's key before it asks here.

use crate::{SecretKey, frontend::SharedPolicy, transport::decode_peer_identity};
use omq_tokio::{CurveKeypair, CurvePublicKey, CurveServerOptions, Endpoint, Options, Socket};
use ozzy_proto::{NodeId, access::PublicKey};
use refusals::Refusals;
use std::{collections::BTreeMap, sync::Arc, time::Duration};

mod refusals;

/// How long a socket waits before it dials a peer again that refused its key.
/// A starting broker knows no clients until it read the catalog, and an admin
/// can add a key at any time.
const REFUSED_WAIT: Duration = Duration::from_secs(1);

/// The key of one broker, and whom its sockets admit.
#[derive(Clone, Debug)]
pub struct BrokerSecurity {
    key: SecretKey,
    admission: Admission,
}

/// The one check of every broker socket.
#[derive(Clone, Debug)]
struct Admission {
    brokers: Arc<BTreeMap<NodeId, PublicKey>>,
    /// The clients. A socket for the other brokers has none.
    policy: Option<SharedPolicy>,
    refusals: Arc<Refusals>,
}

impl BrokerSecurity {
    /// `brokers` names every identity that belongs to one broker, with that
    /// broker's key: node IDs, and the labels of repair links. Any other
    /// identity belongs to the client whose key it names, as far as `policy`
    /// knows that key.
    pub fn new(key: SecretKey, brokers: BTreeMap<NodeId, PublicKey>, policy: SharedPolicy) -> Self {
        let brokers = Arc::new(brokers);
        Self {
            key,
            admission: Admission {
                brokers,
                policy: Some(policy),
                refusals: Arc::default(),
            },
        }
    }

    /// The same for sockets that only the other brokers may connect to, so that
    /// clients cannot take the places of brokers there.
    #[must_use]
    pub fn without_clients(mut self) -> Self {
        self.admission.policy = None;
        self
    }

    /// The broker's own key.
    pub const fn key(&self) -> &SecretKey {
        &self.key
    }

    /// The key of the broker that `node` belongs to.
    pub fn broker(&self, node: NodeId) -> Option<&PublicKey> {
        self.admission.brokers.get(&node)
    }

    /// Options of a socket that connects to broker `node` alone.
    ///
    /// # Errors
    ///
    /// Fails for a node that is no broker.
    pub fn client(&self, options: Options, node: NodeId) -> Result<Options, omq_tokio::Error> {
        let unknown = || omq_tokio::Error::Config(format!("no key for broker {node:?}"));
        let server = self.broker(node).ok_or_else(unknown)?;
        Ok(self.key.client(options, server))
    }

    /// Options of a socket that peers connect to. It admits a peer only
    /// under an identity its key may use.
    #[must_use]
    pub fn server(&self, options: Options) -> Options {
        let admission = self.admission.clone();
        // No user ID: OMQ compares it on a handover, and a dialed broker
        // has none.
        let curve = CurveServerOptions::new().authenticator(move |peer| {
            let Some(key) = PublicKey::from_bytes(peer.public_key) else {
                return false;
            };
            if admission.admits_identity(&key, peer.identity.as_deref()) {
                return true;
            }
            let (identity, address) = (peer.identity.as_deref(), peer.peer_address.as_deref());
            admission.tell_refusal(key, identity, address);
            false
        });
        options
            .curve_server_with_options(self.key.pair(), curve)
            .reconnect_after_refusal(REFUSED_WAIT)
    }
}

impl Admission {
    /// Whether the holder of `key` may use `identity`.
    fn admits_identity(&self, key: &PublicKey, identity: Option<&[u8]>) -> bool {
        let Some(node) = identity.and_then(decode_peer_identity) else {
            return false;
        };
        match self.brokers.get(&node) {
            Some(broker) => broker == key,
            None => (self.policy.as_ref()).is_some_and(|it| it.current().admits(key, node)),
        }
    }

    /// Let an operator know that the holder of `key` was refused under
    /// `identity`, and why.
    fn tell_refusal(&self, key: PublicKey, identity: Option<&[u8]>, address: Option<&str>) {
        if let Some(reason) = self.refusal(&key, identity) {
            self.refusals.tell(key, address, reason);
        }
    }

    /// Why the holder of `key` is refused under `identity`. `None` before the
    /// catalog was read, if it may be a principal's. It tries again.
    fn refusal(&self, key: &PublicKey, identity: Option<&[u8]>) -> Option<&'static str> {
        let node = identity.and_then(decode_peer_identity);
        if node.is_some_and(|node| self.brokers.contains_key(&node)) {
            return Some("it says it is a broker, but that has another `public_key` here");
        }
        let Some(policy) = &self.policy else {
            return Some("it is no broker, and only brokers may use this endpoint");
        };
        let policy = policy.current();
        if policy.holds(key) {
            Some("it uses the identity of another key")
        } else {
            let whose = "no broker, admin, or principal has that key";
            policy.complete().then_some(whose)
        }
    }
}

impl SecretKey {
    fn pair(&self) -> CurveKeypair {
        CurveKeypair {
            public: curve(&self.public()),
            secret: self.secret().clone(),
        }
    }

    /// Options of a socket that connects with this key to the holder of
    /// `server`, and to nobody else. [`connect`] names another server.
    #[must_use]
    pub fn client(&self, options: Options, server: &PublicKey) -> Options {
        options
            .curve_client(self.pair(), curve(server))
            .reconnect_after_refusal(REFUSED_WAIT)
    }
}

fn curve(key: &PublicKey) -> CurvePublicKey {
    CurvePublicKey::from_bytes(*key.as_bytes())
}

/// Connect `socket` to `endpoint`, which has to prove that it holds `server`.
/// Without `server` the socket's own options decide.
///
/// # Errors
///
/// Fails when OMQ cannot connect there, and for a `server` when `socket` has
/// no key or the transport does not encrypt.
pub async fn connect(
    socket: &Socket,
    endpoint: Endpoint,
    server: Option<&PublicKey>,
) -> Result<(), omq_tokio::Error> {
    match server {
        Some(server) => {
            let server = curve(server);
            socket.connect_with_curve_server_key(endpoint, server).await
        }
        None => socket.connect(endpoint).await,
    }
}

#[cfg(test)]
mod tests;
