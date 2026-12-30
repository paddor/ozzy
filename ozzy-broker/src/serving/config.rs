mod directory;
mod logs;
mod routes;
pub(super) use directory::Directory;
pub(super) use logs::LogConfig;

use super::{Binding, Registration, failure, outbound};
use crate::{CheckedConfig, StartupError, TransportLimits};
use ozzy_proto::{NodeId, data::DataLimits, directory::EndpointScheme, handshake};
use ozzy_runtime::{
    SecretKey,
    dispatch::{Budget, Budgets, Class},
    frontend::{
        self, Access, DataLaneLimits, DataSender, Kind, ReceiveBuffers, ReceiveStorage, Service,
    },
    replica_transport::QueueLimits,
    security::BrokerSecurity,
};
use routes::{broker_keys, follower_routes, peer_endpoints, require_follower_pub_endpoints};
use std::{collections::BTreeMap, time::Duration};

pub(super) const WRITERS: usize = 32;
/// APPENDs one writer may have in flight on one partition. The partition
/// actor owns these request slots; OMQ and the shard queue backpressure intake.
pub(super) const WRITER_WINDOW: usize = 3;
/// Coordinator plan proposals one partition may have in flight.
pub(super) const COORDINATOR_PLANS: usize = 2;
/// Groups one coordinator tracks at once, as many as its journal commits.
pub(super) const COORDINATOR_GROUPS: usize = 65_536;
/// Owner appends one partition's log may have in flight.
pub(super) const LOG_APPENDS: usize = 4;
/// Proposal arenas of one partition's services: per writer, one open slot
/// and its APPEND slots, client rejection and consumer control slots, the
/// coordinator's plan arenas, and the log's append and read arenas.
pub(crate) const fn native_arenas(clients: usize) -> usize {
    WRITERS * (WRITER_WINDOW + 1) + 2 * clients + COORDINATOR_PLANS + LOG_APPENDS + 1
}

/// Bounds of a partition's log, from its journal's append bound.
pub(super) fn log_limits(append_bytes: usize) -> ozzy_runtime::log::LogLimits {
    ozzy_runtime::log::LogLimits {
        queued: 64,
        queued_bytes: append_bytes.saturating_mul(2),
        appends: LOG_APPENDS,
        append_bytes,
        read_records: 1024,
        read_bytes: append_bytes.min(1 << 20),
    }
}
type Handoffs = Vec<(u32, tokio::sync::oneshot::Sender<super::Binding>)>;

/// Who may connect as a client.
#[derive(Clone)]
pub(crate) struct Clients {
    /// SDK link owners admitted at once (`limits.max_clients`).
    pub maximum: usize,
    /// Who may do what. Absent when the deployment trusts its network.
    pub policy: Option<frontend::SharedPolicy>,
    /// How peers prove who they are. With a policy and without this, a
    /// simulated broker believes them.
    pub security: Option<BrokerSecurity>,
}

impl Clients {
    fn new(
        checked: &CheckedConfig,
        key: Option<SecretKey>,
        followers: &crate::FollowerRoutes,
    ) -> Result<Self, StartupError> {
        let deployment = checked.deployment.deployment();
        let policy = deployment.configured_policy()?;
        let policy = policy.map(frontend::SharedPolicy::new);
        let security = match (key, &policy) {
            (Some(key), Some(policy)) => {
                let brokers = broker_keys(checked, followers)?;
                Some(BrokerSecurity::new(key, brokers, policy.clone()))
            }
            _ => None,
        };
        Ok(Self {
            maximum: deployment.limits.max_clients,
            policy,
            security,
        })
    }

    /// The key of the SDK clients this broker runs itself.
    pub(crate) fn key(&self) -> Option<&SecretKey> {
        self.security.as_ref().map(BrokerSecurity::key)
    }
}

pub(super) struct Config {
    pub clocks: super::clocks::Clocks,
    pub omq: omq_tokio::Context,
    pub local: NodeId,
    pub clients: Clients,
    pub limits: DataLimits,
    pub envelope: ozzy_proto::EnvelopeLimits,
    pub buffers: ReceiveBuffers,
    pub transport: TransportLimits,
    pub remote: crate::RemoteBrokers,
    /// Live reader topics the reader PUB admits, one snapshot per shard.
    pub reader_grants: ozzy_runtime::frontend::ReaderGrants,
    pub peers: usize,
    pub budgets: BTreeMap<u32, Budgets>,
    /// The configured topics' metadata and the directory's bounds.
    pub directory: Directory,
    /// The admin owner's lane and links, when the broker serves an admin
    /// endpoint.
    pub admin: Option<crate::admin::Hooks>,
    /// Beats between this broker and its peers, which let idle replicated
    /// groups rest. A single broker has none.
    pub beats: Option<frontend::Beats>,
    /// The record of the stores behind each broker peer, when one is kept.
    pub origins: Option<crate::origins::PeerOrigins>,
    /// What the broker handle and the shards share of runtime logs.
    pub logs: LogConfig,
    /// Whether the shards hand over what they lead, before the broker stops.
    pub leaving: super::leaving::Leaving,
    /// Broker peers whose traffic this simulated broker drops.
    #[cfg(feature = "simulation")]
    pub cut: super::context::CutPeers,
}

impl Config {
    /// Admission budgets of one local shard.
    pub(super) fn budget(&self, shard: u32) -> Result<Budgets, StartupError> {
        self.budgets
            .get(&shard)
            .copied()
            .ok_or_else(|| failure("unknown shard budget"))
    }

    /// Bound writer and follower queues separately from canonical actor arenas.
    /// Each queue reserves one further frame while its actor is busy.
    pub(super) fn data_lane(&self, shard: u32, kind: Kind) -> Result<DataLaneLimits, StartupError> {
        let maximum = self.buffers.maximum_retained_bytes();
        let minimum = maximum
            .checked_mul(4)
            .ok_or_else(|| failure("data frame budget overflow"))?;
        let budget = self
            .budget(shard)?
            .data
            .bytes
            .min(128 * 1024 * 1024)
            .max(minimum)
            / 2;
        // Lossy publication needs room for storage-completion bursts. The
        // weighted byte bound still includes the separately reserved pending frame.
        let maximum_slots = if kind == Kind::Broker { 128 } else { 16 };
        let available = self.budget(shard)?.data.queue_slots.min(maximum_slots);
        if available == 0 {
            return Err(failure("data shard has no queue capacity"));
        }
        Ok(DataLaneLimits {
            slots: available,
            maximum_retained_bytes: maximum,
            retained_budget_bytes: budget,
        })
    }

    pub(super) fn new(
        checked: &CheckedConfig,
        context: super::ServingContext,
    ) -> Result<Self, StartupError> {
        #[cfg(feature = "simulation")]
        let cut = context.cut.clone();
        let origins = context.origins.clone();
        let replacement = context.replacement.clone();
        let super::ServingContext { omq, time, key, .. } = context;
        crate::frontend::configure_network(&omq, &checked.plan)?;
        let deployment = checked.deployment.deployment();
        let local = NodeId::from_bytes(*checked.identity.broker_id(&checked.plan.name)?.as_bytes());
        let clients = deployment.limits.max_clients;
        let limits = native_limits(checked)?;
        let body = deployment.max_append_bytes() as usize;
        let envelope = ozzy_proto::EnvelopeLimits {
            max_metadata_bytes: 64 * 1024,
            max_payload_bytes: body,
        };
        require_follower_pub_endpoints(checked)?;
        let brokers = peer_endpoints(checked, local)?;
        let logs = LogConfig::new(checked, replacement);
        let followers = follower_routes(checked, local, &brokers, &logs.routes)?;
        // SDK links, broker links, and the repair lanes of each broker,
        // each with room for a replaced connection that still drains.
        let senders = clients + brokers.len() + followers.incoming.len();
        let transport = transport_limits(body, 2 * senders)?;
        let storage = receive_storage(checked, body, transport.message_bytes)?;
        let buffers = ReceiveBuffers::new(envelope, storage).map_err(failure)?;
        let tolerance = deployment.cluster.max_clock_offset_millis;
        let clocks = super::clocks::Clocks::new(time, brokers.keys().copied(), tolerance);
        Ok(Self {
            beats: super::beats::beats(checked, &brokers, clocks.time.timestamp(), &clocks.timer),
            origins,
            clocks,
            omq,
            local,
            clients: Clients::new(checked, key, &followers)?,
            limits,
            envelope,
            buffers,
            transport,
            peers: clients + brokers.len(),
            reader_grants: ozzy_runtime::frontend::ReaderGrants::new(
                checked.plan.shards.iter().map(|shard| shard.id),
            ),
            remote: crate::RemoteBrokers {
                control: brokers,
                followers,
            },
            budgets: shard_budgets(checked),
            directory: Directory::new(checked)?,
            admin: None,
            logs,
            leaving: super::leaving::Leaving::new(),
            #[cfg(feature = "simulation")]
            cut,
        })
    }

    pub(super) fn handoff(
        &self,
        service: &mut Service,
        handoffs: Handoffs,
    ) -> Result<(), StartupError> {
        if let Some(admin) = &self.admin {
            admin.publish_links(service.links(), self.clocks.trust.clone());
        }
        for (id, handoff) in handoffs {
            let budgets = self.budget(id)?;
            // Two of the largest, or many small ones: a busy shard sends each
            // batch on its own way, and subscribers release them late.
            let messages = (budgets.data.queue_slots / 4).clamp(2, 64);
            let publications = ozzy_runtime::dispatch::Budget {
                queue_slots: messages,
                retained_messages: messages,
                bytes: (self.transport.message_bytes + 4096) * 2,
            };
            let port = service
                .port_with_publications(&self.omq, id, budgets, publications)
                .map_err(failure)?;
            handoff
                .send(Binding {
                    links: service.links(),
                    port,
                })
                .map_err(|_| failure("shard handoff observer disappeared"))?;
        }
        Ok(())
    }

    pub(super) fn service(
        &self,
        shards: Vec<Registration>,
    ) -> Result<(Service, Handoffs), StartupError> {
        let routes = self.routing_table(&shards)?;
        let states = shards
            .iter()
            .flat_map(|shard| shard.routes.clone())
            .collect::<Vec<_>>();
        let (dispatcher, handoffs) = self.dispatcher(routes, shards)?;
        let access = self
            .remote
            .control
            .keys()
            .map(|&peer| Access {
                peer,
                kind: Kind::Broker,
            })
            .collect::<Vec<_>>();
        let mut service = Service::new_with_broker_limits(
            dispatcher,
            self.handshake_parameters()?,
            DataLimits {
                envelope: self.envelope,
                ..self.limits
            },
            &access,
            frontend::LinkIds::random(),
        )
        .map_err(failure)?
        .with_clients(self.clients.maximum, self.clients.policy.as_ref())
        .map_err(failure)?;
        let loading = self.logs.loading.clone();
        self.directory
            .install(&mut service, self.clients.maximum, states, loading)?;
        Ok((service, handoffs))
    }

    /// Route every registered partition to its shard.
    fn routing_table(
        &self,
        shards: &[Registration],
    ) -> Result<frontend::RoutingTable, StartupError> {
        let placements = shards
            .iter()
            .flat_map(|shard| {
                shard.routes.iter().map(move |route| frontend::Placement {
                    group: route.group,
                    partition: route.partition,
                    shard: shard.id,
                })
            })
            .collect::<Vec<_>>();
        let ids = shards.iter().map(|shard| shard.id).collect::<Vec<_>>();
        frontend::RoutingTable::new(
            &ids,
            &placements,
            self.directory.max_partitions,
            self.envelope,
        )
        .map(|table| table.with_runtime(self.logs.routes.clone()))
        .map_err(failure)
    }

    /// The dispatcher with each shard's command and data lanes installed,
    /// plus the handoff that later delivers each shard its binding.
    fn dispatcher(
        &self,
        routes: frontend::RoutingTable,
        shards: Vec<Registration>,
    ) -> Result<(frontend::Dispatcher, Handoffs), StartupError> {
        let mut handoffs = Vec::with_capacity(shards.len());
        let mut data_lanes = Vec::with_capacity(shards.len());
        let lanes = shards
            .into_iter()
            .map(|shard| {
                handoffs.push((shard.id, shard.handoff));
                data_lanes.push((shard.id, shard.data));
                data_lanes.push((shard.id, shard.replica));
                data_lanes.push((shard.id, shard.broker_control));
                (shard.id, shard.sender)
            })
            .collect();
        let mut dispatcher = frontend::Dispatcher::new(
            self.local,
            routes,
            lanes,
            frontend::DispatcherLimits {
                peers: self.peers,
                replies: self.reply_limits(),
            },
        )
        .map_err(failure)?;
        install_data_lanes(&mut dispatcher, data_lanes)?;
        Ok((dispatcher, handoffs))
    }

    /// Queue bounds of replies in the dispatcher, by destination and class.
    /// Control has room for what every shard hands over at once, and for some
    /// of the dispatcher's own: a refused vote or commit waits before its
    /// shard offers it again and holds up those of other partitions.
    fn reply_limits(&self) -> frontend::ReplyLimits {
        let handed_over = outbound::most(Class::Control).saturating_mul(self.budgets.len());
        let control = QueueLimits {
            messages: handed_over.saturating_add(8),
            bytes: 1024 * 1024,
            message_bytes: 128 * 1024,
        };
        let data = QueueLimits {
            messages: outbound::most(Class::Data),
            bytes: self.transport.message_bytes * 4,
            message_bytes: self.transport.message_bytes,
        };
        frontend::ReplyLimits { data, control }
    }

    fn handshake_parameters(&self) -> Result<handshake::Parameters, StartupError> {
        let mut parameters =
            handshake::Parameters::streaming(self.limits, handshake::OWNER | (1 << 3))
                .map_err(failure)?;
        parameters.capabilities |= handshake::OWNER_ROUTING
            | handshake::OWNER_READ
            | handshake::OWNER_PROGRESS
            | handshake::OWNER_GROUPS;
        // Readers and writers share this endpoint and negotiate independent
        // command families. SDK profiles require their own capabilities.
        parameters.required_capabilities = 0;
        Ok(parameters)
    }
}

/// Bounds of the broker transport around the largest topic append body.
fn transport_limits(body: usize, peers: usize) -> Result<TransportLimits, StartupError> {
    let message_bytes = body
        .checked_add(64 * 1024 + 4096)
        .ok_or_else(|| failure("transport size overflow"))?;
    Ok(TransportLimits {
        send_messages: 1024,
        receive_messages: 1024,
        peers,
        publication_messages: 64,
        message_bytes,
        close_linger: Duration::from_millis(100),
    })
}

/// Receive backing for the local PEER endpoint scheme.
fn receive_storage(
    checked: &CheckedConfig,
    body: usize,
    message_bytes: usize,
) -> Result<ReceiveStorage, StartupError> {
    let endpoints = &checked.local_broker()?.endpoints;
    match EndpointScheme::parse(&endpoints.peer) {
        Some((EndpointScheme::Inproc, _)) => Ok(ReceiveStorage::Inproc {
            payload_backing_bytes: body,
        }),
        Some((scheme, _)) if scheme.compressed() => compressed_storage(message_bytes),
        _ => Ok(ReceiveStorage::Stream { message_bytes }),
    }
}

/// Data and control admission budgets of each local shard.
fn shard_budgets(checked: &CheckedConfig) -> BTreeMap<u32, Budgets> {
    checked
        .plan
        .shards
        .iter()
        .map(|shard| {
            let budget = Budgets {
                data: Budget {
                    queue_slots: shard.budget.append_slots,
                    retained_messages: shard.budget.append_slots,
                    bytes: shard.budget.resident_bytes as usize,
                },
                control: Budget {
                    queue_slots: shard.budget.control_slots,
                    retained_messages: shard.budget.control_slots,
                    bytes: shard.budget.control_bytes as usize,
                },
            };
            (shard.id, budget)
        })
        .collect()
}

fn install_data_lanes(
    dispatcher: &mut frontend::Dispatcher,
    lanes: Vec<(u32, DataSender)>,
) -> Result<(), StartupError> {
    for (shard, lane) in lanes {
        dispatcher.install_data_lane(shard, lane).map_err(failure)?;
    }
    Ok(())
}

/// The append body, header bytes, bytes per record, and record count of
/// one topic profile.
type Profile = (usize, usize, usize, usize);

/// The profile of a topic with appends of `body` bytes. A scheduled APPEND
/// adds `due` bytes per record and a first schedule sequence.
fn profile(body: u64, resolved: bool, due: usize, entries: usize) -> Result<Profile, StartupError> {
    let bound = |records: usize| {
        ozzy_journal::operation::append_metadata_bound(1, records, resolved)
            .and_then(|bytes| bytes.checked_add(due * (records + 1)))
            .ok_or_else(|| failure("append metadata bound overflows"))
    };
    let header = bound(0)?;
    Ok((body as usize, header, bound(1)? - header, entries))
}

/// Records one APPEND may carry on any topic of this broker.
const MAX_APPEND_RECORDS: usize = 2048;

/// The data limits every SDK link negotiates. They cover the configured
/// topics and whatever topic the runtime class admits later. Of the smallest
/// APPEND, at least half is for payload, so small APPENDs carry fewer records
/// and not only tiny ones.
pub(crate) fn native_limits(checked: &CheckedConfig) -> Result<DataLimits, StartupError> {
    let deployment = checked.deployment.deployment();
    let configured = deployment.topics.values().map(|topic| {
        let due = if topic.delay.is_some() { 8 } else { 0 };
        // A batch above a partition's dedup or held-record limit never
        // fits, so the SDK must not form one.
        let entries = topic
            .deduplication
            .map(|policy| policy.max_entries)
            .or(topic.delay.map(|delay| delay.max_entries))
            .map_or(MAX_APPEND_RECORDS, |entries| {
                entries.min(MAX_APPEND_RECORDS as u64) as usize
            });
        profile(
            topic.max_append_bytes,
            topic.deduplication.is_some(),
            due,
            entries,
        )
    });
    // A topic of the class may deduplicate or delay. Its creation refuses
    // entry limits below the record bound, so the bound fits the class's
    // own deduplication, which the Kafka gateway gives its topics.
    let class = deployment.runtime_topics.map(|class| {
        let entries = class.deduplication.map_or(MAX_APPEND_RECORDS, |policy| {
            policy.max_entries.min(MAX_APPEND_RECORDS as u64) as usize
        });
        profile(class.max_append_bytes, true, 8, entries)
    });
    let profiles = configured
        .chain(class)
        .collect::<Result<Vec<_>, StartupError>>()?;
    let records = profiles
        .iter()
        .map(|&(body, header, row, count)| count.min(body.saturating_sub(header) / 2 / row))
        .min()
        .ok_or_else(|| failure("no topics"))?
        .max(1);
    let payload = profiles
        .iter()
        .try_fold(usize::MAX, |minimum, &(body, header, row, _)| {
            body.checked_sub(header + row * records)
                .filter(|bytes| *bytes > 0)
                .map(|bytes| minimum.min(bytes))
                .ok_or_else(|| failure("native request bound too small"))
        })?;
    Ok(DataLimits {
        envelope: ozzy_proto::EnvelopeLimits {
            max_metadata_bytes: 64 * 1024,
            max_payload_bytes: payload,
        },
        max_records: records,
        max_parts: records,
        max_record_bytes: payload,
    })
}

#[cfg(any(feature = "lz4-transport", feature = "zstd-transport"))]
#[expect(clippy::unnecessary_wraps, reason = "matches the featureless refusal")]
fn compressed_storage(message_bytes: usize) -> Result<ReceiveStorage, StartupError> {
    Ok(ReceiveStorage::Compressed { message_bytes })
}

#[cfg(not(any(feature = "lz4-transport", feature = "zstd-transport")))]
fn compressed_storage(_: usize) -> Result<ReceiveStorage, StartupError> {
    Err(failure(
        "compressed endpoints need the lz4-transport or zstd-transport feature",
    ))
}
