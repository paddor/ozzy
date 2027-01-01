//! A client of a broker's admin endpoint: the broker's facts and
//! counters, its topics, groups, and principals, and the commands that
//! change them. Without keys in the deployment, whoever connects is an
//! admin.
//!
//! The requests of every task share one PEER socket. Whichever request
//! waits receives for all of them, so no task runs beside the requests.
//! An [`Admin`] stays on one thread: share it by reference or `Rc`.

use crate::SecretKey;
use bytes::Bytes;
use omq_tokio::{IdentitySocket, Message, Options, SocketType};
use ozzy_io::signal::StateSignal;
use ozzy_proto::admin::{decode_reply, encode_request};
use ozzy_proto::{EnvelopeError, VERSION};
use std::cell::{Cell, RefCell};
use std::{collections::BTreeMap, fmt, time::Duration};
use tokio::sync::Mutex;
use tokio::time::Instant;

mod calls;
pub use calls::Error;

pub use ozzy_proto::access::{
    AccessError, GroupPattern, Password, Principal, PublicKey, TopicPattern,
};
pub use ozzy_proto::admin::{
    Broker, CheckpointWait, ClientRow, Connections, Counters, DeviceRow, EventKind, GroupCursor,
    GroupStatus, LogEntry, LogLevel, NewTopic, PartitionLog, PartitionName, PartitionState,
    PartitionStatus, Partitions, PrincipalRow, Refusal, RefusalKind, Reply, Request, Space,
    TopicOrigin, TopicPolicy, TopicRow, TopicState, Topics,
};

/// Requests that wait for a reply at once.
const WAITING: usize = 64;

/// Largest reply taken: broker facts list every partition, and a topics
/// reply every topic.
const MAX_REPLY: usize = 16 << 20;

/// How often the client pings the broker. OMQ answers for it, also while the
/// broker works on a request.
const PING: Duration = Duration::from_secs(2);
/// Silence after a ping that ends the connection: a host that lost its power
/// never closes it.
const SILENCE: Duration = Duration::from_secs(5);

/// Why an admin request got no reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unanswered {
    /// The broker did not connect until the deadline, or takes no more requests
    /// now. The request was not sent, unless the client's own socket failed
    /// while it waited for the reply.
    Unreachable,
    /// As many requests wait as may, which is 64. This one was not sent.
    Busy,
    /// No reply came in time. The request may still take effect.
    TimedOut,
    /// The request does not encode: it is too large, for example. It was not
    /// sent.
    Invalid,
    /// The broker speaks this protocol version, and this client another one. The
    /// request was not sent.
    Version(u8),
}

impl fmt::Display for Unanswered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Version(version) => return EnvelopeError::Major(*version).fmt(f),
            Self::Unreachable => "the broker is not connected",
            Self::Busy => "too many admin requests wait",
            Self::TimedOut => "no reply in time; the request may still take effect",
            Self::Invalid => "the request does not fit the admin protocol",
        })
    }
}

impl std::error::Error for Unanswered {}

/// The admin endpoint's client.
///
/// The requests on topics and principals have methods that return just what
/// they ask for, such as [`Self::topics`]. [`Self::request`] sends any
/// [`Request`], and [`Self::ask`] also returns a refusal as a [`Reply`].
#[derive(Debug)]
pub struct Admin {
    socket: IdentitySocket,
    /// Keeps the socket's IO threads running: they stop with the last
    /// handle of the context.
    _context: crate::Context,
    /// The broker's routing identity and its connection, once its handshake
    /// finished.
    broker: RefCell<Option<(Bytes, u64)>>,
    /// The connection whose broker speaks this client's protocol version, and
    /// that broker's release if it told.
    checked: RefCell<Option<(u64, Option<String>)>>,
    next: Cell<u64>,
    /// Each waiting request's ID, with its reply once it arrived.
    waiting: RefCell<BTreeMap<u64, Option<Reply>>>,
    /// The turn to receive for every waiting request.
    receiving: Mutex<()>,
    /// Changes after a reply arrived, to wake the waiting requests.
    arrived: StateSignal,
}

/// Where a broker answers admin requests. A string converts into an address
/// without keys.
#[derive(Clone, Debug)]
pub struct Address {
    /// The broker's admin endpoint.
    pub endpoint: String,
    /// In a deployment with keys, the client's own key and the one the broker
    /// has to prove.
    pub keys: Option<(SecretKey, PublicKey)>,
}

impl From<&str> for Address {
    fn from(endpoint: &str) -> Self {
        Self {
            endpoint: endpoint.to_owned(),
            keys: None,
        }
    }
}

impl Admin {
    /// Connect to `address` on `context`, which the client keeps. OMQ
    /// reconnects in the background, so a broker that starts later is
    /// found by a later request. A broker of a deployment with keys answers
    /// as far as the rights of the client's key go.
    ///
    /// Returns without waiting for the broker, so success proves nothing about
    /// it: see [`Self::connected`].
    ///
    /// # Errors
    ///
    /// Fails when the endpoint is not one OMQ can connect to, or when it
    /// cannot encrypt and `address` has keys.
    pub async fn connect(
        context: &crate::Context,
        address: impl Into<Address>,
    ) -> crate::Result<Self> {
        let Address { endpoint, keys } = address.into();
        let options = match &keys {
            Some((key, broker)) => {
                let node = key.public().fresh_node_id();
                let identity = ozzy_runtime::transport::peer_identity(node);
                key.client(Options::default().identity(identity), broker)
            }
            None => Options::default(),
        };
        Self::connect_with(context, &endpoint, options).await
    }

    /// [`Self::connect`] under the node ID `node`, which names a public key
    /// ([`PublicKey::fresh_node_id`]). It proves nothing: only a simulated
    /// broker believes it.
    ///
    /// # Errors
    ///
    /// Fails when the endpoint is not one OMQ can connect to.
    pub async fn connect_as(
        context: &crate::Context,
        endpoint: &str,
        node: crate::NodeId,
    ) -> crate::Result<Self> {
        let options = Options::default().identity(ozzy_runtime::transport::peer_identity(node));
        Self::connect_with(context, endpoint, options).await
    }

    async fn connect_with(
        context: &crate::Context,
        endpoint: &str,
        options: Options,
    ) -> crate::Result<Self> {
        let options = options
            .max_message_size(MAX_REPLY)
            .router_mandatory(true)
            .heartbeat_interval(PING)
            .heartbeat_timeout(SILENCE)
            .linger(Duration::ZERO);
        let socket = context.socket(SocketType::Peer, options);
        socket.connect(endpoint).await?;
        Ok(Self {
            socket: socket.identity_routing()?,
            _context: context.clone(),
            broker: RefCell::new(None),
            checked: RefCell::new(None),
            next: Cell::new(0),
            waiting: RefCell::new(BTreeMap::new()),
            receiving: Mutex::new(()),
            arrived: StateSignal::default(),
        })
    }

    /// Whether the broker is connected now. Waits for nothing. One that hangs,
    /// or whose host is gone without a word, is not within about 8 s.
    pub async fn connected(&self) -> bool {
        let connections = self.socket.connections().await.unwrap_or_default();
        // An ended connection stays listed until its last replies are read.
        let ready = connections.into_iter().find_map(|connection| {
            let peer = connection.peer_info.filter(|_| !connection.ended)?;
            Some((connection.identity, peer.connection_id))
        });
        let connected = ready.is_some();
        self.broker.replace(ready);
        connected
    }

    /// The release of the broker that answered last, such as `1.2.3`. `None`
    /// before the first reply, and for a release up to 0.18.0.
    pub fn release(&self) -> Option<String> {
        let checked = self.checked.borrow();
        checked.as_ref().and_then(|(_, release)| release.clone())
    }

    /// Send `request` and wait for its reply until `deadline`, and for the
    /// broker to connect if it has not yet. Cancel safe: a dropped call
    /// leaves nothing behind in this client. A request that was sent may still
    /// take effect.
    ///
    /// # Errors
    ///
    /// [`Unanswered`] says why no reply came.
    pub async fn ask(&self, request: &Request, deadline: Instant) -> Result<Reply, Unanswered> {
        let (broker, connection) = self.broker(deadline).await?;
        self.check_version(&broker, connection, deadline).await?;
        self.exchange(&broker, request, deadline).await
    }

    /// Ask the broker on a new `connection` which protocol version it speaks. One
    /// of another version could misread any other request.
    async fn check_version(
        &self,
        broker: &Bytes,
        connection: u64,
        deadline: Instant,
    ) -> Result<(), Unanswered> {
        let checked = self.checked.borrow().as_ref().map(|checked| checked.0);
        if checked == Some(connection) {
            return Ok(());
        }
        let (protocol, release) = match self.exchange(broker, &Request::Version, deadline).await? {
            Reply::Version { protocol, release } => (protocol, Some(release)),
            // Brokers of the first version may not know the request.
            _ => (1, None),
        };
        if protocol != VERSION {
            return Err(Unanswered::Version(protocol));
        }
        self.checked.replace(Some((connection, release)));
        Ok(())
    }

    /// Send `request` to `broker` and wait for its reply.
    async fn exchange(
        &self,
        broker: &Bytes,
        request: &Request,
        deadline: Instant,
    ) -> Result<Reply, Unanswered> {
        // Counted only now, as others may have come while this one waited.
        if self.waiting.borrow().len() >= WAITING {
            return Err(Unanswered::Busy);
        }
        let id = self.next.get() + 1;
        self.next.set(id);
        let bytes = encode_request(id, request).map_err(|_| Unanswered::Invalid)?;
        let waiting = Waiting::new(self, id);
        if self
            .socket
            .try_send_to(broker, Message::from(bytes))
            .is_err()
        {
            // It may have restarted; the next request looks for it again.
            self.broker.replace(None);
            return Err(Unanswered::Unreachable);
        }
        waiting.reply(deadline).await
    }

    /// Close the socket without waiting for unsent requests.
    pub async fn close(self) {
        let _ = self.socket.into_inner().close().await;
    }

    /// The broker's routing identity and connection, once it is connected.
    async fn broker(&self, deadline: Instant) -> Result<(Bytes, u64), Unanswered> {
        loop {
            if let Some(broker) = self.broker.borrow().clone() {
                return Ok(broker);
            }
            let seen = self.socket.connections_generation();
            if self.connected().await {
                continue;
            }
            let changed = tokio::time::timeout_at(deadline, self.socket.connections_changed(seen));
            if !matches!(changed.await, Ok(Ok(_))) {
                return Err(Unanswered::Unreachable);
            }
        }
    }

    /// Keep a reply for the request that waits for it, and wake the
    /// waiting requests. A reply nobody waits for any more is dropped.
    fn deliver(&self, message: &Message) {
        let frame = message.iter().next().unwrap_or_default();
        if let Ok((id, reply)) = decode_reply(&frame)
            && let Some(slot) = self.waiting.borrow_mut().get_mut(&id)
        {
            *slot = Some(reply);
        }
        self.arrived.notify_changed();
    }

    fn taken(&self, id: u64) -> Option<Reply> {
        self.waiting
            .borrow_mut()
            .get_mut(&id)
            .and_then(Option::take)
    }
}

/// A sent request, until it has its reply or is given up.
struct Waiting<'a> {
    admin: &'a Admin,
    id: u64,
}

impl<'a> Waiting<'a> {
    fn new(admin: &'a Admin, id: u64) -> Self {
        admin.waiting.borrow_mut().insert(id, None);
        Self { admin, id }
    }

    /// The reply, received by this request or by another that had the
    /// turn to receive.
    async fn reply(&self, deadline: Instant) -> Result<Reply, Unanswered> {
        let admin = self.admin;
        loop {
            // Taken before looking, so no reply between the two is missed.
            let seen = admin.arrived.generation();
            if let Some(reply) = admin.taken(self.id) {
                return Ok(reply);
            }
            tokio::select! {
                _turn = admin.receiving.lock() => {
                    if let Some(reply) = admin.taken(self.id) {
                        return Ok(reply);
                    }
                    let received = admin.socket.recv_from();
                    match tokio::time::timeout_at(deadline, received).await {
                        Ok(Ok((_, message))) => admin.deliver(&message),
                        Ok(Err(_)) => return Err(Unanswered::Unreachable),
                        Err(_) => return Err(Unanswered::TimedOut),
                    }
                }
                () = admin.arrived.changed_after(seen) => {}
                () = tokio::time::sleep_until(deadline) => return Err(Unanswered::TimedOut),
            }
        }
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.admin.waiting.borrow_mut().remove(&self.id);
    }
}
