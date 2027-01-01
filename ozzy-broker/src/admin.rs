//! Admin console owner. One thread serves the admin endpoint: counters come
//! from the telemetry registry, partition status from each shard over an
//! inproc lane, links from the frontend's published observations. It never
//! takes part in admission or confirmation, and a slow client or shard costs
//! only its own reply. Changes of groups and topics run beside the other
//! requests.

use crate::{
    CheckedConfig, StartupError, frontend::Arrivals, replacement::Replacement, serving::Clients,
    signal::CloseSignal,
};
use access::{Asker, Caller};
use groups::{Change, Changer, Group};
use omq_tokio::{Context, Endpoint, Identity, IdentitySocket, Message, SocketType};
use ozzy_proto::admin::{
    self, Broker, Connections, Counters, EventKind, PartitionName, Partitions, RefusalKind, Reply,
    Request,
};
use ozzy_proto::{GroupId, NodeId};
use ozzy_runtime::{
    frontend::{ClockTrust, Kind, Links, SharedPolicy},
    profiling,
};
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

/// Queued messages per admin connection or shard lane.
const QUEUE: u32 = 16;
/// Largest request. A principal with many topic patterns is the longest.
const REQUEST_BYTES: usize = 16 * 1024;

mod access;
mod clients;
mod devices;
mod groups;
mod principals;
mod shards;
pub(crate) mod status;
mod topics;

pub(crate) use shards::ShardLane;

/// The bound admin sockets, waiting for their thread.
#[derive(Debug)]
pub(crate) struct Admin {
    public: IdentitySocket,
    shards: shards::Shards,
    hooks: Hooks,
    /// The facts of the configuration. Replies add the uptime and the runtime
    /// topics to a copy.
    broker: Broker,
    started: Instant,
    devices: devices::Devices,
    /// Who may ask for what. Absent when the network is trusted.
    policy: Option<SharedPolicy>,
    groups: Changer,
    /// Absent until the broker's runtime logs are set up.
    topics: Option<topics::TopicAdmin>,
    /// Absent as long as `topics` is.
    principals: Option<principals::PrincipalAdmin>,
    replacement: Replacement,
}

impl Admin {
    /// Bind the configured admin endpoint and the shards' inproc lane.
    /// `None` when the broker has no admin endpoint. The endpoint's PEER
    /// announces the broker's peer identity, which clients address.
    pub(crate) fn bind(
        checked: &CheckedConfig,
        context: &Context,
        local: NodeId,
        clients: &Clients,
        clock: ozzy_runtime::replicated::SdkClock,
    ) -> Result<Option<Self>, StartupError> {
        let Some(endpoint) = &checked.local_broker()?.endpoints.admin else {
            return Ok(None);
        };
        // OMQ charges each frame's in-memory size, not just its bytes.
        let identity = ozzy_runtime::transport::peer_identity(local);
        let options = peer_options(&identity, REQUEST_BYTES);
        let options = match &clients.security {
            Some(security) => security.server(options),
            None => options,
        };
        let public = context.blocking_socket(SocketType::Peer, options);
        public.bind(endpoint).map_err(failure)?;
        let shards = checked.plan.shards.iter().map(|shard| shard.id);
        let (shards, lane) = shards::Shards::bind(context, shards.collect())?;
        let public = public.into_async().identity_routing().map_err(failure)?;
        let replies = public.clone_shared().identity_routing().map_err(failure)?;
        Ok(Some(Self {
            hooks: Hooks {
                lane,
                clients: Arc::default(),
                brokers: Arc::default(),
                arrivals: Arrivals::default(),
            },
            public,
            shards,
            broker: broker(checked, local, clients)?,
            started: Instant::now(),
            devices: devices::Devices::new(checked)?,
            policy: clients.policy.clone(),
            groups: Changer::new(checked, context, clock, clients.key(), replies)?,
            topics: None,
            principals: None,
            replacement: Replacement::default(),
        }))
    }

    /// Tell whether this broker replaces a lost one, as `replacement` says.
    pub(crate) fn replaces(&mut self, replacement: Replacement) {
        self.replacement = replacement;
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
                    Ok(runtime) => {
                        runtime.block_on(self.serve(stop));
                        // A file system that hangs does not hold this up.
                        runtime.shutdown_background();
                    }
                    Err(error) => profiling::log(profiling::Level::Error, &error.to_string()),
                }
            })
    }

    async fn serve(mut self, stop: CloseSignal) {
        loop {
            let (peer, request) = tokio::select! {
                () = stop.closed() => break,
                received = self.public.recv_from() => match received {
                    Ok(received) => received,
                    Err(_) => break,
                },
            };
            let request = request.iter().next().unwrap_or_default();
            tokio::select! {
                () = stop.closed() => break,
                () = self.receive(peer, &request) => {}
            }
        }
        self.groups.stop();
        let _ = self.public.into_inner().close().await;
        self.shards.close().await;
    }

    /// Answer the request in `bytes` from `peer`, if it may ask.
    async fn receive(&mut self, peer: Identity, bytes: &[u8]) {
        let (id, request) = match admin::decode_request(bytes) {
            Ok((id, request)) => (id, Some(request)),
            Err(_) => (admin::request_id(bytes).unwrap_or(0), None),
        };
        let caller = Caller::new(self.policy.as_ref(), peer.as_ref());
        let asker = Asker { peer, id, caller };
        let reply = match request {
            Some(request) if asker.caller.may(&request, || self.topic(&request)) => {
                self.answer(&asker, request).await
            }
            Some(_) => Some(Reply::refused(RefusalKind::NotAllowed, "not allowed")),
            None => Some(Reply::refused(RefusalKind::Invalid, "unknown request")),
        };
        if let Some(reply) = reply {
            send(&self.public, &asker, &reply);
        }
    }

    /// The reply, or `None` when a job that runs beside the other requests sends
    /// it.
    async fn answer(&mut self, asker: &Asker, request: Request) -> Option<Reply> {
        let asker = || asker.clone();
        Some(match request {
            Request::Version => Reply::version(),
            Request::Broker => Reply::Broker(self.facts()),
            Request::Counters => Reply::Counters(self.counters()),
            Request::Partitions => self.partitions().await,
            Request::MoveLeader { group, .. } => self.move_leader(asker(), group, &request).await,
            Request::Connections => Reply::Connections(self.connections()),
            Request::Clients => Reply::Clients(self.clients()),
            Request::Devices => Reply::Devices(self.devices.rows().await),
            Request::Logs => Reply::Logs(self.logs()),
            Request::DeleteGroup { topic, name } => {
                let group = Group { topic, name };
                return self.groups.start(asker(), group, Change::Delete).err();
            }
            Request::ResetGroup {
                topic,
                name,
                partition,
                to,
            } => {
                let (group, reset) = (Group { topic, name }, Change::Reset { partition, to });
                return self.groups.start(asker(), group, reset).err();
            }
            Request::Topics => match &self.topics {
                Some(topics) => Reply::Topics(topics.topics()),
                None => Reply::refused(RefusalKind::Busy, "topics are not served yet"),
            },
            // A gateway signs users in from this list: it must not trust
            // one that nothing can have changed since the broker was cut off.
            Request::Principals if self.isolated() => {
                let why = "this broker reaches no other, so its list may be old";
                Reply::refused(RefusalKind::Busy, why)
            }
            Request::Principals => {
                self.principals.as_ref()?.list(asker());
                return None;
            }
            Request::SetPrincipal {
                principal,
                replaces,
            } => {
                let principals = self.principals.as_ref()?;
                principals.set(asker(), principal, replaces);
                return None;
            }
            Request::RemovePrincipal { name, replaces } => {
                self.principals.as_ref()?.remove(asker(), name, replaces);
                return None;
            }
            Request::ResetPrincipals => {
                self.principals.as_ref()?.reset(asker());
                return None;
            }
            change => {
                self.topics.as_ref()?.change(asker(), change);
                return None;
            }
        })
    }

    /// The name of the topic that `request` names by an ID, if this broker
    /// holds it.
    fn topic(&self, request: &Request) -> Option<String> {
        match request {
            Request::DeleteTopic(topic)
            | Request::SetRetention { topic, .. }
            | Request::AddPartitions { topic, .. } => self.topics.as_ref()?.name(*topic),
            Request::MoveLeader { group, .. } => Some(self.partition(*group)?.topic),
            _ => None,
        }
    }

    /// The partition of `group`, if this broker holds it.
    fn partition(&self, group: GroupId) -> Option<PartitionName> {
        let configured = self.broker.partitions.iter();
        let mut configured = configured.filter(|partition| partition.group == group);
        let created = || {
            let mut created = self.topics.as_ref()?.partitions().into_iter();
            created.find(|partition| partition.group == group)
        };
        configured.next().cloned().or_else(created)
    }

    /// Have the shard of `group` hand it over, as `request` says.
    async fn move_leader(&mut self, asker: Asker, group: GroupId, request: &Request) -> Reply {
        let Some(partition) = self.partition(group) else {
            let why = "this broker holds no such partition";
            return Reply::refused(RefusalKind::Unknown, why);
        };
        let reply = self.shards.one(request, partition.shard).await;
        let reply = reply
            .unwrap_or_else(|| Reply::refused(RefusalKind::Failed, "the shard did not answer"));
        if reply == Reply::LeaderMoving {
            let PartitionName {
                topic, partition, ..
            } = partition;
            let done = format!("{} moves the leader of {topic}/{partition}", asker.caller);
            profiling::log(profiling::Level::Info, &done);
        }
        reply
    }

    async fn partitions(&mut self) -> Reply {
        let uptime_ms = self.uptime_ms();
        let (rows, missing_shards) = self.shards.partitions().await;
        Reply::Partitions(Partitions {
            uptime_ms,
            missing_shards,
            topics: self.topics.as_ref().map_or(0, topics::TopicAdmin::revision),
            replacing: self.replacement.on(),
            rows,
        })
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
        let brokers = self.hooks.brokers.get().map(|links| {
            let others = self.broker.brokers.iter().map(|(_, id)| *id);
            let others = others.filter(|id| *id != self.broker.id);
            others.map(|id| (id, links.get(id).is_some())).collect()
        });
        let brokers = brokers.unwrap_or_default();
        let Some((links, clock)) = self.hooks.clients.get() else {
            return Connections {
                brokers,
                clients: 0,
                clock_paused: false,
                clock_offsets: Vec::new(),
            };
        };
        let clock = clock.status();
        Connections {
            brokers,
            clients: u32::try_from(links.established(Kind::Client)).unwrap_or(u32::MAX),
            clock_paused: clock.paused,
            clock_offsets: clock
                .offsets
                .into_iter()
                .filter_map(|(peer, offset)| Some((peer, offset?)))
                .collect(),
        }
    }

    /// Empty until the frontend has bound.
    fn clients(&self) -> Vec<admin::ClientRow> {
        let links = self.hooks.clients.get();
        let rows = links
            .map(|(links, _)| clients::rows(links, &self.hooks.arrivals, self.policy.as_ref()));
        rows.unwrap_or_default()
    }

    /// Whether this broker has peers and is connected to none of them.
    fn isolated(&self) -> bool {
        let brokers = self.connections().brokers;
        !brokers.is_empty() && !brokers.iter().any(|(_, up)| *up)
    }
}

/// What the serving owners give the admin owner: the shards' lane, and the
/// dispatchers' link and connection observations once they bind.
#[derive(Clone, Debug)]
pub(crate) struct Hooks {
    lane: Endpoint,
    clients: Arc<OnceLock<(Links, ClockTrust)>>,
    /// Never set without other brokers.
    brokers: Arc<OnceLock<Links>>,
    arrivals: Arrivals,
}

impl Hooks {
    /// Hand over the clients' links and the broker's clock status. Only the
    /// first call counts.
    pub(crate) fn observe_clients(&self, links: Links, clock: ClockTrust) {
        let _ = self.clients.set((links, clock));
    }

    /// Hand over the links to the other brokers. Only the first call counts.
    pub(crate) fn observe_brokers(&self, links: Links) {
        let _ = self.brokers.set(links);
    }

    /// Where the frontend records its peers' connections.
    pub(crate) fn arrivals(&self) -> Arrivals {
        self.arrivals.clone()
    }
}

fn broker(
    checked: &CheckedConfig,
    local: NodeId,
    clients: &Clients,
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
        max_clients: clients.maximum as u32,
        shards: checked.plan.shards.len() as u32,
        keys: clients.security.is_some(),
        brokers: checked
            .identity
            .brokers
            .iter()
            .map(|(name, id)| (name.clone(), NodeId::from_bytes(*id.as_bytes())))
            .collect(),
        partitions,
    })
}

/// Send `reply` to `asker`. A client that stopped reading loses it.
fn send(replies: &IdentitySocket, asker: &Asker, reply: &Reply) {
    let bytes = admin::encode_reply(asker.id, reply).or_else(|error| {
        let refused = Reply::refused(RefusalKind::Failed, error);
        admin::encode_reply(asker.id, &refused)
    });
    if let Ok(bytes) = bytes {
        let _ = replies.try_send_to(&asker.peer, Message::from(bytes));
    }
}

/// A PEER named `identity` that accepts messages up to `bytes` long.
fn peer(context: &Context, identity: &[u8], bytes: usize) -> omq_tokio::blocking::Socket {
    context.blocking_socket(SocketType::Peer, peer_options(identity, bytes))
}

fn peer_options(identity: &[u8], bytes: usize) -> omq_tokio::Options {
    ozzy_runtime::transport::socket_options()
        .identity(identity.to_vec())
        .max_message_size(bytes)
        .router_mandatory(true)
        .send_hwm(QUEUE)
        .recv_hwm(QUEUE)
        .linger(Duration::ZERO)
}

fn failure(error: impl std::fmt::Display) -> StartupError {
    StartupError::Frontend(format!("admin endpoint: {error}"))
}
