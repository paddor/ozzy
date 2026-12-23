//! Admin console owner. One thread serves the admin endpoint: counters come
//! from the telemetry registry, partition status from each shard over an
//! inproc lane, links from the frontend's published observations. It never
//! takes part in admission or confirmation, and a slow client or shard costs
//! only its own reply. Group deletion and the creation and deletion of topics
//! run beside the other requests.

use crate::{CheckedConfig, StartupError, signal::CloseSignal};
use omq_tokio::{Context, Endpoint, Identity, IdentitySocket, Message, SocketType};
use ozzy_proto::admin::{
    self, Broker, Connections, Counters, EventKind, PartitionName, Partitions, Reply, Request,
};
use ozzy_proto::{GroupId, NodeId};
use ozzy_runtime::{
    frontend::{ClockTrust, Kind, Links},
    profiling,
};
use std::{
    collections::BTreeSet,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

/// How long a partition request waits for the shards.
const SHARD_ANSWER: Duration = Duration::from_secs(1);
/// Queued messages per admin connection or shard lane.
const QUEUE: u32 = 16;
/// Largest request. A principal with many topic patterns is the longest.
const REQUEST_BYTES: usize = 16 * 1024;
/// The admin owner's identity on the shard lane.
const LANE_IDENTITY: &[u8] = b"admin";

mod groups;
mod principals;
pub(crate) mod status;
mod topics;

/// The bound admin sockets, waiting for their thread.
#[derive(Debug)]
pub(crate) struct Admin {
    public: IdentitySocket,
    shards: IdentitySocket,
    hooks: Hooks,
    broker: Broker,
    /// Local shard IDs, which can be sparse.
    shard_ids: Vec<u32>,
    started: Instant,
    deleter: groups::Deleter,
    /// Absent until the broker's runtime logs are set up.
    topics: Option<topics::TopicAdmin>,
    /// Absent as long as `topics` is.
    principals: Option<principals::PrincipalAdmin>,
}

impl Admin {
    /// Bind the configured admin endpoint and the shards' inproc lane.
    /// `None` when the broker has no admin endpoint. The endpoint's PEER
    /// announces the broker's peer identity, which clients address.
    pub(crate) fn bind(
        checked: &CheckedConfig,
        context: &Context,
        local: NodeId,
        max_clients: usize,
        clock: ozzy_runtime::replicated::SdkClock,
    ) -> Result<Option<Self>, StartupError> {
        let Some(endpoint) = &checked.local_broker()?.endpoints.admin else {
            return Ok(None);
        };
        // OMQ charges each frame's in-memory size, not just its bytes.
        let identity = ozzy_runtime::transport::peer_identity(local);
        let public = peer(context, &identity, REQUEST_BYTES);
        public.bind(endpoint).map_err(failure)?;
        // Inproc names are per OMQ context, which brokers in a harness share.
        let shards = peer(context, LANE_IDENTITY, 1 << 24);
        let lane = shards
            .bind(format!(
                "inproc://ozzy-admin-{}",
                ozzy_proto::RequestId::new()
            ))
            .map_err(failure)?;
        let public = public.into_async().identity_routing().map_err(failure)?;
        let replies = public.clone_shared().identity_routing().map_err(failure)?;
        Ok(Some(Self {
            hooks: Hooks {
                lane,
                links: Arc::default(),
            },
            public,
            shards: shards.into_async().identity_routing().map_err(failure)?,
            broker: broker(checked, local, max_clients)?,
            shard_ids: checked.plan.shards.iter().map(|shard| shard.id).collect(),
            started: Instant::now(),
            deleter: groups::Deleter::new(checked, context, clock, replies)?,
            topics: None,
            principals: None,
        }))
    }

    /// Serve what the catalog behind `runtime` orders: list the topics and
    /// the principals, create and delete runtime topics, and set and remove
    /// principals.
    pub(crate) fn serve_catalog(
        &mut self,
        checked: &CheckedConfig,
        runtime: crate::serving::LogRuntime,
    ) -> Result<(), StartupError> {
        let replies = || self.public.clone_shared().identity_routing();
        let principals = replies().map_err(failure)?;
        self.principals = Some(principals::PrincipalAdmin::new(runtime.clone(), principals));
        let topics = replies().map_err(failure)?;
        self.topics = Some(topics::TopicAdmin::new(checked, runtime, topics));
        Ok(())
    }

    /// What the shards and the frontend need to reach this owner.
    pub(crate) fn hooks(&self) -> Hooks {
        self.hooks.clone()
    }

    /// Serve on a new thread until `stop` closes.
    pub(crate) fn spawn(self, stop: CloseSignal) -> std::io::Result<std::thread::JoinHandle<()>> {
        std::thread::Builder::new()
            .name("ozzy/admin".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .build();
                match runtime {
                    Ok(runtime) => runtime.block_on(self.serve(stop)),
                    Err(error) => profiling::log(profiling::Level::Error, &error.to_string()),
                }
            })
    }

    async fn serve(mut self, stop: CloseSignal) {
        let mut next = 0;
        loop {
            let (peer, request) = tokio::select! {
                () = stop.closed() => break,
                received = self.public.recv_from() => match received {
                    Ok(received) => received,
                    Err(_) => break,
                },
            };
            // TODO(admin-auth): any client of the endpoint is an admin. Check
            // the peer's CURVE key here once admins authenticate.
            let request = request.iter().next().unwrap_or_default();
            next += 1;
            let reply = tokio::select! {
                () = stop.closed() => break,
                reply = self.answer(&peer, &request, next) => reply,
            };
            // A client that stopped reading loses its reply, not the broker.
            if let Some(reply) = reply {
                let _ = self.public.try_send_to(&peer, Message::from(reply));
            }
        }
        self.deleter.stop();
        let _ = self.public.into_inner().close().await;
        let _ = self.shards.into_inner().close().await;
    }

    /// The encoded reply, or `None` when a group deletion answers later.
    async fn answer(&mut self, peer: &Identity, request: &[u8], sequence: u64) -> Option<Vec<u8>> {
        let (id, reply) = match admin::decode_request(request) {
            Ok((id, Request::Broker)) => (id, Reply::Broker(self.facts())),
            Ok((id, Request::Counters)) => (id, Reply::Counters(self.counters())),
            Ok((id, Request::Partitions)) => (id, self.partitions(sequence).await),
            Ok((id, Request::Connections)) => (id, Reply::Connections(self.connections())),
            Ok((id, Request::Logs)) => (id, Reply::Logs(self.logs())),
            Ok((id, Request::DeleteGroup { topic, name })) => {
                match self.deleter.start(peer.clone(), id, topic, name) {
                    Ok(()) => return None,
                    Err(reply) => (id, reply),
                }
            }
            Ok((id, Request::Topics)) => match &self.topics {
                Some(topics) => (id, Reply::Topics(topics.topics())),
                None => (id, Reply::Error("topics are not served yet".into())),
            },
            Ok((id, Request::CreateTopic(topic))) => {
                self.topics.as_ref()?.create(peer.clone(), id, topic);
                return None;
            }
            Ok((id, Request::DeleteTopic(topic))) => {
                self.topics.as_ref()?.delete(peer.clone(), id, topic);
                return None;
            }
            Ok((id, Request::Principals)) => {
                self.principals.as_ref()?.list(peer.clone(), id);
                return None;
            }
            Ok((
                id,
                Request::SetPrincipal {
                    principal,
                    replaces,
                },
            )) => {
                let principals = self.principals.as_ref()?;
                principals.set(peer.clone(), id, principal, replaces);
                return None;
            }
            Ok((id, Request::RemovePrincipal { name, replaces })) => {
                let principals = self.principals.as_ref()?;
                principals.remove(peer.clone(), id, name, replaces);
                return None;
            }
            Err(_) => (
                admin::request_id(request).unwrap_or(0),
                Reply::Error("unknown request".into()),
            ),
        };
        Some(admin::encode_reply(id, &reply).unwrap_or_else(|error| {
            admin::encode_reply(id, &Reply::Error(error.to_string())).unwrap_or_default()
        }))
    }

    /// The broker facts now: the configured partitions and those of the
    /// runtime topics this broker holds.
    fn facts(&self) -> Broker {
        let mut broker = self.broker.clone();
        broker.uptime_ms = self.uptime_ms();
        if let Some(topics) = &self.topics {
            broker.partitions.extend(topics.partitions());
        }
        broker
    }

    fn uptime_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }

    fn counters(&self) -> Counters {
        let threads = profiling::threads();
        let mut events = Vec::new();
        let mut totals = Vec::new();
        for (name, kind, value) in threads.totals.rows() {
            let kind = match kind {
                profiling::Kind::Count => EventKind::Count,
                profiling::Kind::Peak => EventKind::Peak,
                profiling::Kind::Gauge => EventKind::Gauge,
            };
            events.push((name.to_owned(), kind));
            totals.push(value);
        }
        let values = |totals: &profiling::Totals| totals.rows().map(|(.., value)| value).collect();
        Counters {
            uptime_ms: self.uptime_ms(),
            events,
            totals,
            threads: threads
                .live
                .iter()
                .map(|(name, totals)| (name.clone(), values(totals)))
                .chain([("exited".to_owned(), values(&threads.exited))])
                .collect(),
        }
    }

    /// The process's recent diagnostics, timed by this broker's uptime.
    fn logs(&self) -> Vec<admin::LogEntry> {
        profiling::recent_logs()
            .into_iter()
            .map(|entry| admin::LogEntry {
                uptime_ms: entry.at.saturating_duration_since(self.started).as_millis() as u64,
                level: match entry.level {
                    profiling::Level::Info => admin::LogLevel::Info,
                    profiling::Level::Warn => admin::LogLevel::Warn,
                    profiling::Level::Error => admin::LogLevel::Error,
                },
                thread: entry.thread,
                message: entry.message,
            })
            .collect()
    }

    /// Links to the other brokers and the number of connected clients. Empty
    /// until the frontend has bound.
    fn connections(&self) -> Connections {
        let Some((links, clock)) = self.hooks.links.get() else {
            return Connections {
                brokers: Vec::new(),
                clients: 0,
                clock_paused: false,
                clock_offsets: Vec::new(),
            };
        };
        let clock = clock.status();
        Connections {
            brokers: self
                .broker
                .brokers
                .iter()
                .filter(|(_, id)| *id != self.broker.id)
                .map(|(_, id)| (*id, links.get(*id).is_some()))
                .collect(),
            clients: u32::try_from(links.established(Kind::Client)).unwrap_or(u32::MAX),
            clock_paused: clock.paused,
            clock_offsets: clock
                .offsets
                .into_iter()
                .filter_map(|(peer, offset)| Some((peer, offset?)))
                .collect(),
        }
    }

    /// Ask every shard for its partitions. Shards that do not answer within
    /// [`SHARD_ANSWER`] are counted as missing; a late answer is dropped by
    /// the next request, which has a new sequence number.
    async fn partitions(&mut self, sequence: u64) -> Reply {
        let uptime_ms = self.uptime_ms();
        let mut waiting = BTreeSet::new();
        for &shard in &self.shard_ids {
            let query = Message::from(sequence.to_be_bytes().to_vec());
            if self
                .shards
                .try_send_to(shard_identity(shard), query)
                .is_ok()
            {
                waiting.insert(shard);
            }
        }
        let missing = self.shard_ids.len() - waiting.len();
        let mut rows = Vec::new();
        let deadline = tokio::time::sleep(SHARD_ANSWER);
        tokio::pin!(deadline);
        while !waiting.is_empty() {
            let (shard, answer) = tokio::select! {
                () = &mut deadline => break,
                received = self.shards.recv_from() => match received {
                    Ok(received) => received,
                    Err(_) => break,
                },
            };
            let shard = self
                .shard_ids
                .iter()
                .copied()
                .find(|&id| shard_identity(id) == shard.as_ref());
            let answer = answer
                .iter()
                .next()
                .map(|bytes| admin::decode_reply(&bytes));
            if let (Some(shard), Some(Ok((id, Reply::Partitions(answer))))) = (shard, answer)
                && id == sequence
                && waiting.remove(&shard)
            {
                rows.extend(answer.rows);
            }
        }
        Reply::Partitions(Partitions {
            uptime_ms,
            missing_shards: (missing + waiting.len()) as u32,
            topics: self.topics.as_ref().map_or(0, topics::TopicAdmin::revision),
            rows,
        })
    }
}

/// What the serving owners give the admin owner: the shards' lane, and the
/// frontend's link observations once it binds.
#[derive(Clone, Debug)]
pub(crate) struct Hooks {
    lane: Endpoint,
    links: Arc<OnceLock<(Links, ClockTrust)>>,
}

impl Hooks {
    /// Hand over the frontend's links and the broker's clock status. Only the
    /// first call counts.
    pub(crate) fn publish_links(&self, links: Links, clock: ClockTrust) {
        let _ = self.links.set((links, clock));
    }
}

/// A shard's end of the admin lane: it answers partition status queries.
#[derive(Debug)]
pub(crate) struct ShardLane(IdentitySocket);

impl ShardLane {
    /// Connect shard `id` to the admin owner's lane.
    pub(crate) fn connect(context: &Context, hooks: &Hooks, id: u32) -> Result<Self, StartupError> {
        let socket = peer(context, &shard_identity(id), 1 << 10);
        socket.connect(hooks.lane.clone()).map_err(failure)?;
        Ok(Self(
            socket.into_async().identity_routing().map_err(failure)?,
        ))
    }

    /// The next query's sequence number; `None` for a malformed query.
    /// Fails once the admin owner has gone.
    pub(crate) fn query(
        &self,
    ) -> impl Future<Output = Result<Option<u64>, omq_tokio::Error>> + use<> {
        let socket = self.0.clone_shared();
        async move {
            let (_, query) = socket.recv_with_receipt(None).await?;
            Ok(query
                .iter()
                .next()
                .and_then(|bytes| <[u8; 8]>::try_from(bytes.as_ref()).ok())
                .map(u64::from_be_bytes))
        }
    }

    /// Answer query `sequence`. A full lane drops the answer; the admin owner
    /// then reports this shard as missing.
    pub(crate) fn answer(&self, sequence: u64, rows: Vec<admin::PartitionStatus>) {
        let reply = Reply::Partitions(Partitions {
            uptime_ms: 0,
            missing_shards: 0,
            topics: 0,
            rows,
        });
        if let Ok(bytes) = admin::encode_reply(sequence, &reply) {
            let _ = self.0.try_send_to(LANE_IDENTITY, Message::from(bytes));
        }
    }
}

fn broker(
    checked: &CheckedConfig,
    local: NodeId,
    max_clients: usize,
) -> Result<Broker, StartupError> {
    let partitions = checked
        .plan
        .partitions
        .iter()
        .map(|placement| {
            let partition = checked
                .identity
                .partition(&placement.topic, placement.partition)?;
            Ok(PartitionName {
                group: GroupId::from_bytes(*partition.group.as_bytes()),
                topic: placement.topic.clone(),
                partition: placement.partition,
                shard: placement.shard,
            })
        })
        .collect::<Result<_, StartupError>>()?;
    Ok(Broker {
        name: checked.plan.name.clone(),
        id: local,
        pid: std::process::id(),
        uptime_ms: 0,
        max_clients: max_clients as u32,
        shards: checked.plan.shards.len() as u32,
        brokers: checked
            .identity
            .brokers
            .iter()
            .map(|(name, id)| (name.clone(), NodeId::from_bytes(*id.as_bytes())))
            .collect(),
        partitions,
    })
}

/// Routing identity of shard `id` on the admin lane.
fn shard_identity(id: u32) -> [u8; 5] {
    let [a, b, c, d] = id.to_be_bytes();
    [b's', a, b, c, d]
}

/// A PEER named `identity` that accepts messages up to `bytes` long.
fn peer(context: &Context, identity: &[u8], bytes: usize) -> omq_tokio::blocking::Socket {
    context.blocking_socket(
        SocketType::Peer,
        ozzy_runtime::transport::socket_options()
            .identity(identity.to_vec())
            .max_message_size(bytes)
            .router_mandatory(true)
            .send_hwm(QUEUE)
            .recv_hwm(QUEUE)
            .linger(Duration::ZERO),
    )
}

fn failure(error: impl std::fmt::Display) -> StartupError {
    StartupError::Frontend(format!("admin endpoint: {error}"))
}
